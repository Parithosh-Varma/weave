package node

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/parithosh-varma/weave/internal/sched"
	"github.com/parithosh-varma/weave/internal/state"
)

func (a *Agent) buildMux() {
	m := http.NewServeMux()
	m.Handle("/internal/blob/", a.cas.Handler())
	m.HandleFunc("/internal/health", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, map[string]any{"ok": true, "node": a.cfg.NodeID, "leader": a.IsLeader() && a.store.IsLeader()})
	})
	m.HandleFunc("/internal/hb", a.handleHB)
	m.HandleFunc("/internal/result", a.handleResult)
	m.HandleFunc("/internal/raft/join", a.handleRaftJoin)
	m.HandleFunc("/internal/model/up", a.handleModelUp)
	m.HandleFunc("/internal/model/start", a.handleModelStart)
	m.HandleFunc("/internal/model/stop", a.handleModelStop)
	m.HandleFunc("/internal/model/status", a.handleModelStatus)
	m.HandleFunc("/internal/model/logs", a.handleModelLogs)
	a.mux = m
}

type hbReq struct {
	Node    state.RuntimeNode            `json:"node"`
	Running []string                     `json:"running"`
	Links   map[string]state.LinkQuality `json:"links"`
	Voter   bool                         `json:"voter"`
}

func (a *Agent) handleHB(w http.ResponseWriter, r *http.Request) {
	if !a.isLeader() {
		http.Error(w, "not the leader", http.StatusMisdirectedRequest)
		return
	}
	body, _ := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	var req hbReq
	if err := json.Unmarshal(body, &req); err != nil {
		http.Error(w, "bad heartbeat", 400)
		return
	}
	// Fill in the path the leader actually reaches this node on.
	if p := a.pm.Get(req.Node.ID); p != nil {
		req.Node.Path = p.Path()
	}
	if len(req.Node.Addrs) > 0 {
		a.pm.SetAddrs(req.Node.ID, req.Node.Addrs)
	}
	// A newly approved head-candidate asks the leader to seat it as a voter
	// explicitly, only after its own raft is running. The leader never adds
	// voters on heartbeat: a node that isn't actually running raft would
	// destroy quorum (we learned this the hard way).
	if req.Voter && req.Node.Class == state.ClassPersistent {
		a.Logf("head-candidate %s reported in; it must call /internal/raft/join itself", req.Node.ID)
	}
	for peer, lq := range req.Links {
		_ = peer
		_ = lq
	}
	resp := a.sched.Heartbeat(&req.Node, req.Running)
	// Stash the reported link matrix on the stored node (the view above
	// holds copies, so this needs its own write path).
	a.sched.SetLinks(req.Node.ID, req.Links)
	writeJSON(w, resp)
}

func (a *Agent) handleResult(w http.ResponseWriter, r *http.Request) {
	if !a.isLeader() {
		http.Error(w, "not the leader", http.StatusMisdirectedRequest)
		return
	}
	body, _ := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	var res sched.TaskResult
	if err := json.Unmarshal(body, &res); err != nil {
		http.Error(w, "bad result", 400)
		return
	}
	a.sched.Result(res)
	// Track blob holders for reduce locality.
	if res.Error == "" && res.OutputHash != "" {
		a.serve.NoteHolder(res.OutputHash, res.Holder)
	}
	writeJSON(w, map[string]any{"ok": true})
}

// handleRaftJoin seats an approved head-candidate as a raft voter. It is
// called by the candidate itself once its raft is running.
func (a *Agent) handleRaftJoin(w http.ResponseWriter, r *http.Request) {
	if !a.isLeader() {
		http.Error(w, "not the leader", http.StatusMisdirectedRequest)
		return
	}
	body, _ := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	var req struct {
		NodeID string `json:"node_id"`
	}
	if json.Unmarshal(body, &req) != nil || req.NodeID == "" {
		http.Error(w, "bad request", 400)
		return
	}
	rec := a.nodeRecord(req.NodeID)
	if rec == nil || !rec.Approved || rec.Revoked {
		http.Error(w, "node is not an approved member", http.StatusForbidden)
		return
	}
	if rec.Class == state.ClassEphemeral {
		http.Error(w, "ephemeral nodes never vote", http.StatusForbidden)
		return
	}
	if err := a.store.AddVoter(req.NodeID); err != nil {
		http.Error(w, "raft: "+err.Error(), 500)
		return
	}
	a.Logf("seated raft voter %s", req.NodeID)
	writeJSON(w, map[string]any{"ok": true})
}

func (a *Agent) isLeader() bool {
	return a.store != nil && a.store.IsLeader()
}

// peerHTTP returns an HTTP client multiplexed to a peer's internal API.
func (a *Agent) peerHTTP(nodeID string) (*http.Client, error) {
	if nodeID == a.cfg.NodeID {
		return &http.Client{Timeout: 60 * time.Second}, nil
	}
	p, err := a.pm.Ensure(a.ctx, nodeID)
	if err != nil {
		return nil, fmt.Errorf("node %s unreachable: %w", nodeID, err)
	}
	return p.HTTPClient(), nil
}

// localURL rewrites weave-internal URLs for self calls.
func (a *Agent) callPeer(ctx context.Context, nodeID, path string, body any, out any) error {
	cl, err := a.peerHTTP(nodeID)
	if err != nil {
		return err
	}
	return a.doCall(ctx, cl, nodeID, path, body, out)
}

// callPeerLong is callPeer with a bulk timeout, for RPCs whose remote work
// takes minutes (model start = weight fetch + load, up to ~15 min over relay).
func (a *Agent) callPeerLong(ctx context.Context, nodeID, path string, body any, out any) error {
	var cl *http.Client
	if nodeID == a.cfg.NodeID {
		cl = &http.Client{Timeout: 30 * time.Minute}
	} else {
		p, err := a.pm.Ensure(ctx, nodeID)
		if err != nil {
			return err
		}
		cl = p.BlobClient()
	}
	return a.doCall(ctx, cl, nodeID, path, body, out)
}

func (a *Agent) doCall(ctx context.Context, cl *http.Client, nodeID, path string, body any, out any) error {
	var rdr io.Reader
	if body != nil {
		b, _ := json.Marshal(body)
		rdr = bytesReader(b)
	}
	url := "http://weave.internal" + path
	var resp *http.Response
	var req *http.Request
	var err error
	if body != nil {
		req, err = http.NewRequestWithContext(ctx, "POST", url, rdr)
		if err != nil {
			return err
		}
		req.Header.Set("content-type", "application/json")
	} else {
		req, err = http.NewRequestWithContext(ctx, "GET", url, nil)
		if err != nil {
			return err
		}
	}
	resp, err = cl.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if resp.StatusCode >= 300 {
		return fmt.Errorf("node %s: HTTP %d: %s", nodeID, resp.StatusCode, trunc(string(b), 300))
	}
	if out != nil {
		return json.Unmarshal(b, out)
	}
	return nil
}

func trunc(s string, n int) string {
	if len(s) > n {
		return s[:n] + "…"
	}
	return s
}
