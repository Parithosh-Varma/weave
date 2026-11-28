package node

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"sort"
	"sync"
	"time"

	"github.com/parithosh-varma/weave/internal/model"
	"github.com/parithosh-varma/weave/internal/sched"
	"github.com/parithosh-varma/weave/internal/state"
)

// LlamaPin is written into cluster info so nodes can verify they match.
var LlamaPin = "a386950136a817a6e0368446922a48431920103c"

type deployment struct {
	spec     state.ServeSpec
	status   state.ModelStatus
	forwards []*model.Forwarder
	rr       int
}

type ServeController struct {
	a          *Agent
	mu         sync.Mutex
	deploys    map[string]*deployment
	holders    map[string][]string // blob hash -> node IDs
	statusByID map[string]string   // internal proc id -> deployment
	epForwards map[string]*epFwd
}

func NewServeController(a *Agent) *ServeController {
	return &ServeController{a: a, deploys: map[string]*deployment{}, holders: map[string][]string{}, statusByID: map[string]string{}}
}

// ---- model endpoint resolution ----

// EndpointFor returns a local URL serving the OpenAI API for a deployment,
// creating tunnel forwards for remote replicas as needed. Ready replicas
// are rotated round-robin so throughput scales with replica count.
func (c *ServeController) EndpointFor(name string) (string, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	d, ok := c.deploys[name]
	if !ok {
		return "", fmt.Errorf("no such model: %s", name)
	}
	if d.status.Endpoint != "" {
		return d.status.Endpoint, nil
	}
	// Replica mode: collect every ready replica (creating forwards), then
	// rotate round-robin so throughput scales with replica count.
	var eps []string
	for _, mn := range d.status.Nodes {
		if mn.State != "ready" {
			continue
		}
		if mn.NodeID == c.a.cfg.NodeID {
			eps = append(eps, fmt.Sprintf("http://127.0.0.1:%d", mn.Port))
			continue
		}
		key := name + "@" + mn.NodeID
		if fw, ok := c.epForwards[key]; ok {
			eps = append(eps, fmt.Sprintf("http://127.0.0.1:%d", fw.port))
			continue
		}
		peerID, rpcPort := mn.NodeID, mn.Port
		fw, fport, err := model.ForwardLog(func() (net.Conn, error) {
			p, err := c.a.pm.Ensure(c.a.ctx, peerID)
			if err != nil {
				return nil, err
			}
			return p.Tunnel(fmt.Sprintf("127.0.0.1:%d", rpcPort))
		}, c.a.Logf)
		if err != nil {
			continue
		}
		if c.epForwards == nil {
			c.epForwards = map[string]*epFwd{}
		}
		c.epForwards[key] = &epFwd{fw: fw, port: fport}
		eps = append(eps, fmt.Sprintf("http://127.0.0.1:%d", fport))
	}
	if len(eps) == 0 {
		return "", fmt.Errorf("model %s has no ready endpoint (%s)", name, d.status.State)
	}
	d.rr = (d.rr + 1) % len(eps)
	return eps[d.rr], nil
}

type epFwd struct {
	fw   *model.Forwarder
	port int
}

func (c *ServeController) NoteHolder(hash, node string) {
	if hash == "" || node == "" {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, h := range c.holders[hash] {
		if h == node {
			return
		}
	}
	c.holders[hash] = append(c.holders[hash], node)
}

func (c *ServeController) holdersOf(hash string) []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string{}, c.holders[hash]...)
}

// candidates builds planner input from the pool view + self.
// Paused nodes opted out of work (serving is work) and stale nodes
// (no heartbeat for 30s) are excluded: planning replicas onto them
// only produces failed deployments.
func (c *ServeController) candidates() []model.Candidate {
	a := c.a
	var out []model.Candidate
	seen := map[string]bool{}
	if a.sched != nil {
		for _, n := range a.sched.Nodes() {
			seen[n.ID] = true
			if n.Paused {
				continue
			}
			if time.Since(n.LastSeen) > 30*time.Second {
				continue
			}
			out = append(out, candidateOf(n, a.cfg.NodeID, a.linksSnapshot()))
		}
	}
	if !seen[a.cfg.NodeID] {
		n := a.runtimeNode()
		out = append(out, candidateOf(&n, a.cfg.NodeID, nil))
	}
	return out
}

func candidateOf(n *state.RuntimeNode, selfID string, selfLinks map[string]state.LinkQuality) model.Candidate {
	c := model.Candidate{NodeID: n.ID, NodeName: n.Name, MemBytes: n.EffectiveMem(),
		Backend: "cpu", IsHead: n.ID == selfID, Mbps: 1e18}
	for _, ac := range n.HW.Accels {
		switch ac.Kind {
		case state.AccelMetal:
			c.Backend = "metal"
		case state.AccelCUDA:
			c.Backend = "cuda"
		case state.AccelROCm:
			c.Backend = "rocm"
		}
	}
	if lq, ok := n.Links[selfID]; ok && lq.Known() {
		c.RTTMs, c.Mbps = lq.RTTMs, lq.Mbps
	} else if lq, ok := selfLinks[n.ID]; ok && lq.Known() {
		c.RTTMs, c.Mbps = lq.RTTMs, lq.Mbps
	}
	if c.IsHead {
		c.RTTMs, c.Mbps = 0, 1e18
	}
	return c
}

type DeployRequest struct {
	Name       string `json:"name"`
	GGUF       string `json:"gguf"`
	GGUFName   string `json:"gguf_name"`
	SizeBytes  uint64 `json:"size_bytes"`
	Replicas   int    `json:"replicas"`
	ContextLen int    `json:"context_len"`
	Force      bool   `json:"force"`
}

// Deploy plans and starts a model. Without Force, warnings abort with the
// plan so the caller can show it and ask for confirmation.
func (c *ServeController) Deploy(req DeployRequest) (*state.ModelStatus, error) {
	a := c.a
	if !a.isLeader() {
		return nil, fmt.Errorf("not the leader")
	}
	if req.ContextLen <= 0 {
		req.ContextLen = 4096
	}
	cands := c.candidates()
	plan, err := model.PlanPlacement(req.Name, req.SizeBytes, cands, req.Replicas)
	if err != nil {
		return nil, err
	}
	if len(plan.Warnings) > 0 && !req.Force {
		return nil, &PlanWarning{Plan: planExplain(plan), Warnings: plan.Warnings, EstTPS: plan.EstTPS}
	}
	spec := state.ServeSpec{Model: req.Name, GGUF: req.GGUF, GGUFName: req.GGUFName,
		SizeBytes: req.SizeBytes, Mode: plan.Mode, ContextLen: req.ContextLen,
		Plan: planExplain(plan), Warnings: plan.Warnings, EstTokensPerSec: plan.EstTPS}
	st := &state.ModelStatus{Name: req.Name, Mode: plan.Mode, State: "starting",
		Plan: spec.Plan, Warnings: spec.Warnings, EstTPS: spec.EstTokensPerSec, StartedAt: time.Now().UTC(),
		Progress: &state.ModelProgress{Stage: "planning", Detail: planExplain(plan), Done: 0, Total: 1, UpdatedAt: time.Now().UTC()}}
	d := &deployment{spec: spec, status: *st}
	c.mu.Lock()
	c.deploys[req.Name] = d
	c.mu.Unlock()

	if err := c.startDeployment(d, plan); err != nil {
		d.status.State, d.status.Error = "failed", err.Error()
		d.status.Progress = &state.ModelProgress{Stage: "failed", Detail: err.Error(), Done: 0, Total: 1, UpdatedAt: time.Now().UTC()}
		c.saveStatus(d)
		return &d.status, err
	}
	d.status.State = "ready"
	d.status.Progress = &state.ModelProgress{Stage: "ready", Done: 1, Total: 1, UpdatedAt: time.Now().UTC()}
	c.saveStatus(d)
	return &d.status, nil
}

type PlanWarning struct {
	Plan     string
	Warnings []string
	EstTPS   float64
}

func (e *PlanWarning) Error() string {
	return "planner warns: " + e.Warnings[0]
}

func planExplain(p *model.Plan) string { return p.Explain }

func (c *ServeController) startDeployment(d *deployment, plan *model.Plan) error {
	a := c.a
	setStage := func(stage, detail string, done, total int) {
		d.status.Progress = &state.ModelProgress{Stage: stage, Detail: detail,
			Done: done, Total: total, UpdatedAt: time.Now().UTC()}
		c.saveStatus(d)
	}
	n := len(plan.Nodes)
	switch plan.Mode {
	case "single", "replicas":
		for i, pn := range plan.Nodes {
			setStage("fetching", fmt.Sprintf("weights → %s", pn.NodeName), i, n)
			port, err := c.startRemote(pn.NodeID, pn.NodeName, "replica", d.spec)
			if err != nil {
				statusNote(&d.status, fmt.Sprintf("replica on %s failed: %v", pn.NodeName, err))
				continue
			}
			setStage("starting", fmt.Sprintf("llama-server on %s", pn.NodeName), i+1, n)
			d.status.Nodes = append(d.status.Nodes, state.ModelNode{
				NodeID: pn.NodeID, NodeName: pn.NodeName, Role: "replica", State: "ready", Port: port})
		}
		if len(d.status.Nodes) == 0 {
			return fmt.Errorf("no replica could start")
		}
		if len(d.status.Nodes) < len(plan.Nodes) {
			d.status.State = "degraded"
		}
	case "sharded":
		// Start an rpc-server on every shard node, then the main server here.
		var backends []string
		var splits []string
		for i, pn := range plan.Nodes {
			if pn.NodeID == a.cfg.NodeID {
				setStage("starting", fmt.Sprintf("local rpc-server (shard %d/%d)", i+1, n), i, n)
				port := freePort()
				unreg := a.allowTunnelPort(port)
				_ = unreg
				proc, err := a.models.StartRPC(a.ctx, "rpc_"+d.spec.Model, port, 4)
				if err != nil {
					return fmt.Errorf("local rpc-server: %w", err)
				}
				_ = proc
				fw, fport, err := model.ForwardLog(func() (net.Conn, error) {
					return net.Dial("tcp", fmt.Sprintf("127.0.0.1:%d", port))
				}, a.Logf)
				if err != nil {
					return err
				}
				d.forwards = append(d.forwards, fw)
				backends = append(backends, fmt.Sprintf("127.0.0.1:%d", fport))
				d.status.Nodes = append(d.status.Nodes, state.ModelNode{
					NodeID: pn.NodeID, NodeName: pn.NodeName, Role: "main+shard", State: "ready", Port: port})
			} else {
				setStage("fetching", fmt.Sprintf("weights → %s (shard %d/%d)", pn.NodeName, i+1, n), i, n)
				port, err := c.startRemote(pn.NodeID, pn.NodeName, "rpc", d.spec)
				if err != nil {
					return fmt.Errorf("rpc on %s: %w", pn.NodeName, err)
				}
				peerID, rpcPort := pn.NodeID, port
				fw, fport, err := model.ForwardLog(func() (net.Conn, error) {
					p, err := a.pm.Ensure(a.ctx, peerID)
					if err != nil {
						return nil, err
					}
					return p.Tunnel(fmt.Sprintf("127.0.0.1:%d", rpcPort))
				}, a.Logf)
				if err != nil {
					return err
				}
				d.forwards = append(d.forwards, fw)
				backends = append(backends, fmt.Sprintf("127.0.0.1:%d", fport))
				d.status.Nodes = append(d.status.Nodes, state.ModelNode{
					NodeID: pn.NodeID, NodeName: pn.NodeName, Role: "shard", State: "ready", Port: port})
			}
			splits = append(splits, fmt.Sprintf("%.2f", pn.Layers))
		}
		// Fetch weights locally for the main server.
		setStage("fetching", "weights → head (main server)", n, n+1)
		if err := a.fetchBlobFromAny(d.spec.GGUF); err != nil {
			return fmt.Errorf("fetch weights: %w", err)
		}
		setStage("loading", "llama-server loading weights", n+1, n+1)
		mainPort := 18080
		proc, err := a.models.StartServer(a.ctx, "main_"+d.spec.Model, a.cas.Path(d.spec.GGUF),
			mainPort, d.spec.ContextLen, backends, joinStr(splits, ","), 4)
		if err != nil {
			return fmt.Errorf("main server: %w", err)
		}
		_ = proc
		d.status.Endpoint = fmt.Sprintf("http://127.0.0.1:%d", mainPort)
	}
	return nil
}

func joinStr(s []string, sep string) string {
	out := ""
	for i, v := range s {
		if i > 0 {
			out += sep
		}
		out += v
	}
	return out
}

// startRemote starts a replica or rpc-server on a peer via the internal API.
func (c *ServeController) startRemote(nodeID, nodeName, kind string, spec state.ServeSpec) (int, error) {
	a := c.a
	if nodeID == a.cfg.NodeID {
		return c.startLocal(kind, spec)
	}
	var resp struct {
		OK    bool   `json:"ok"`
		Port  int    `json:"port"`
		Error string `json:"error"`
	}
	err := a.callPeerLong(a.ctx, nodeID, "/internal/model/start", map[string]any{
		"id": spec.Model, "kind": kind, "gguf": spec.GGUF,
		"sources": c.holdersOf(spec.GGUF), "ctx_len": spec.ContextLen,
	}, &resp)
	if err != nil {
		return 0, err
	}
	if !resp.OK {
		return 0, fmt.Errorf("%s", resp.Error)
	}
	return resp.Port, nil
}

func (c *ServeController) startLocal(kind string, spec state.ServeSpec) (int, error) {
	a := c.a
	if err := a.fetchBlobFromAny(spec.GGUF); err != nil {
		return 0, err
	}
	port := freePort()
	if kind == "rpc" {
		unreg := a.allowTunnelPort(port)
		_ = unreg
		_, err := a.models.StartRPC(a.ctx, "rpc_"+spec.Model, port, 4)
		return port, err
	}
	_, err := a.models.StartServer(a.ctx, "replica_"+spec.Model, a.cas.Path(spec.GGUF),
		port, spec.ContextLen, nil, "", 4)
	return port, err
}

func (c *ServeController) saveStatus(d *deployment) {
	b, _ := json.Marshal(d.status)
	if c.a.store != nil {
		_ = c.a.store.Put("model/"+d.spec.Model, b)
	}
}

// Models returns live deployment statuses.
func (c *ServeController) Models() []state.ModelStatus {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := []state.ModelStatus{}
	for _, d := range c.deploys {
		out = append(out, d.status)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

func (c *ServeController) Get(name string) *state.ModelStatus {
	c.mu.Lock()
	defer c.mu.Unlock()
	if d, ok := c.deploys[name]; ok {
		st := d.status
		return &st
	}
	return nil
}

// StopDeployment stops a model everywhere.
func (c *ServeController) StopDeployment(name string) error {
	c.mu.Lock()
	d, ok := c.deploys[name]
	c.mu.Unlock()
	if !ok {
		return fmt.Errorf("no such model: %s", name)
	}
	a := c.a
	for _, n := range d.status.Nodes {
		if n.NodeID == a.cfg.NodeID {
			a.models.Stop("replica_" + name)
			a.models.Stop("main_" + name)
			a.models.Stop("rpc_" + name)
		} else {
			_ = a.callPeer(a.ctx, n.NodeID, "/internal/model/stop", map[string]any{"id": name}, nil)
		}
	}
	for _, f := range d.forwards {
		f.Close()
	}
	d.status.State = "stopped"
	c.saveStatus(d)
	c.mu.Lock()
	delete(c.deploys, name)
	c.mu.Unlock()
	return nil
}

// HealthCheck probes deployments; called every 10s on the leader.
func (c *ServeController) HealthCheck() {
	c.mu.Lock()
	names := make([]string, 0, len(c.deploys))
	for n := range c.deploys {
		names = append(names, n)
	}
	c.mu.Unlock()
	for _, name := range names {
		c.checkOne(name)
	}
}

func (c *ServeController) checkOne(name string) {
	c.mu.Lock()
	d, ok := c.deploys[name]
	c.mu.Unlock()
	if !ok {
		return
	}
	a := c.a
	alive := map[string]bool{}
	for _, n := range a.sched.Nodes() {
		alive[n.ID] = true
	}
	alive[a.cfg.NodeID] = true
	changed := false
	for i, mn := range d.status.Nodes {
		if !alive[mn.NodeID] && mn.State == "ready" {
			d.status.Nodes[i].State = "lost"
			d.status.LastError = fmt.Sprintf("%s left the cluster", mn.NodeName)
			changed = true
			continue
		}
		if alive[mn.NodeID] && mn.State == "ready" && !a.procAlive(mn.NodeID, name) {
			d.status.Nodes[i].State = "down"
			d.status.LastError = fmt.Sprintf("serving process on %s is gone (crashed or reaped)", mn.NodeName)
			changed = true
		}
	}
	nReady := 0
	for _, mn := range d.status.Nodes {
		if mn.State == "ready" {
			nReady++
		}
	}
	want := len(d.status.Nodes)
	prev := d.status.State
	switch {
	case nReady == 0:
		d.status.State = "failed"
	case nReady < want:
		d.status.State = "degraded"
	default:
		if prev == "degraded" || prev == "starting" {
			d.status.State = "ready"
		}
	}
	if d.status.State != prev {
		changed = true
	}
	if changed {
		c.saveStatus(d)
	}
}

// procAlive checks whether the serving process for a deployment is actually
// running on the given node (locally or via the internal API).
func (a *Agent) procAlive(nodeID, model string) bool {
	if nodeID == a.cfg.NodeID {
		for _, id := range []string{"replica_" + model, "main_" + model, "rpc_" + model} {
			if p := a.models.Get(id); p != nil && p.Alive() {
				return true
			}
		}
		return false
	}
	var st []struct {
		ID    string `json:"id"`
		Alive bool   `json:"alive"`
	}
	if err := a.callPeer(a.ctx, nodeID, "/internal/model/status", nil, &st); err != nil {
		return false
	}
	for _, it := range st {
		if it.ID == model && it.Alive {
			return true
		}
	}
	return false
}

// ---- internal model RPC handlers (run on every node) ----

func (a *Agent) handleModelStart(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	var req struct {
		ID      string   `json:"id"`
		Kind    string   `json:"kind"`
		GGUF    string   `json:"gguf"`
		Sources []string `json:"sources"`
		CtxLen  int      `json:"ctx_len"`
	}
	if json.Unmarshal(body, &req) != nil || req.GGUF == "" {
		http.Error(w, "bad model start", 400)
		return
	}
	if !a.cas.Has(req.GGUF) {
		var ferr error
		for _, h := range append(req.Sources, a.leaderID()) {
			if h == "" || h == a.cfg.NodeID {
				continue
			}
			if ferr = a.fetchBlobFrom(r.Context(), h, req.GGUF); ferr == nil {
				break
			}
		}
		if !a.cas.Has(req.GGUF) {
			writeJSON(w, map[string]any{"ok": false, "error": fmt.Sprintf("weights unavailable: %v", ferr)})
			return
		}
	}
	port := freePort()
	// Detach from the HTTP request lifecycle: r.Context() is canceled when
	// this handler returns, which would murder the server seconds later.
	ctx := context.WithoutCancel(r.Context())
	// Allowlists the serving port for head-to-worker tunnels (OpenAI proxy
	// and sharded --rpc backends). Must cover EVERY kind: replicas were
	// missing it, so every proxied request died with "target not allowed".
	unreg := a.allowTunnelPort(port)
	_ = unreg
	if req.Kind == "rpc" {
		if _, err := a.models.StartRPC(ctx, "rpc_"+req.ID, port, 4); err != nil {
			writeJSON(w, map[string]any{"ok": false, "error": err.Error()})
			return
		}
	} else {
		if _, err := a.models.StartServer(ctx, "replica_"+req.ID, a.cas.Path(req.GGUF),
			port, ifZero(req.CtxLen, 4096), nil, "", 4); err != nil {
			writeJSON(w, map[string]any{"ok": false, "error": err.Error()})
			return
		}
	}
	a.serve.statusByID[req.ID] = req.Kind
	writeJSON(w, map[string]any{"ok": true, "port": port})
}

func (a *Agent) handleModelStop(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	var req struct {
		ID string `json:"id"`
	}
	_ = json.Unmarshal(body, &req)
	a.models.Stop("replica_" + req.ID)
	a.models.Stop("rpc_" + req.ID)
	a.models.Stop("main_" + req.ID)
	writeJSON(w, map[string]any{"ok": true})
}

func (a *Agent) handleModelStatus(w http.ResponseWriter, r *http.Request) {
	type item struct {
		ID    string   `json:"id"`
		Kind  string   `json:"kind"`
		Alive bool     `json:"alive"`
		Log   []string `json:"log"`
	}
	var out []item
	for id, kind := range a.serve.statusByID {
		p := a.models.Get("replica_" + id)
		if kind == "rpc" {
			p = a.models.Get("rpc_" + id)
		}
		it := item{ID: id, Kind: kind}
		if p != nil && p.Alive() {
			it.Alive = true
			it.Log = p.Tail(5)
		}
		out = append(out, it)
	}
	writeJSON(w, out)
}

func (a *Agent) handleModelLogs(w http.ResponseWriter, r *http.Request) {
	id := r.URL.Query().Get("id")
	p := a.models.Get("replica_" + id)
	if p == nil {
		p = a.models.Get("main_" + id)
	}
	if p == nil {
		p = a.models.Get("rpc_" + id)
	}
	if p == nil {
		http.Error(w, "no such process", 404)
		return
	}
	writeJSON(w, map[string]any{"log": p.Tail(100)})
}

func (a *Agent) handleModelUp(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, map[string]any{"ok": true})
}

func ifZero(v, d int) int {
	if v <= 0 {
		return d
	}
	return v
}

func freePort() int {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 18080
	}
	defer ln.Close()
	return ln.Addr().(*net.TCPAddr).Port
}

// statusNote appends a note to the status record.
func statusNote(s *state.ModelStatus, msg string) {
	if s.LastError == "" {
		s.LastError = msg
	} else {
		s.LastError += "; " + msg
	}
}

var _ = sched.HeartbeatResp{}
