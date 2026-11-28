package node

import (
	"context"
	"net/http"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/parithosh-varma/weave/internal/discovery"
	"github.com/parithosh-varma/weave/internal/engine"
	"github.com/parithosh-varma/weave/internal/hw"
	"github.com/parithosh-varma/weave/internal/sched"
	"github.com/parithosh-varma/weave/internal/state"
)

// heartbeatLoop reports load and pulls work from the leader.
func (a *Agent) heartbeatLoop() {
	t := time.NewTicker(3 * time.Second)
	defer t.Stop()
	for {
		select {
		case <-a.ctx.Done():
			return
		case <-t.C:
			func() {
				defer func() {
					if r := recover(); r != nil {
						a.Logf("heartbeat recovered from panic: %v", r)
					}
				}()
				a.heartbeatOnce()
			}()
		}
	}
}

func (a *Agent) leaderAddr() (string, bool) {
	if a.isLeader() {
		return "", true
	}
	if a.store != nil {
		if id := a.store.LeaderID(); id != "" {
			return id, false
		}
	}
	// workers without raft: the head they joined
	for _, s := range a.cfg.Seeds {
		return s, false
	}
	return "", false
}

func (a *Agent) heartbeatOnce() {
	leader, self := a.leaderAddr()
	if self {
		// The leader heartbeats to itself directly.
		n := a.runtimeNode()
		n.Path = "local"
		running := a.runningTasks()
		resp := a.sched.Heartbeat(&n, running)
		a.applyAssigns(resp.Assigns, resp.Revoke)
		return
	}
	if leader == "" {
		return
	}
	// Head-candidates seat themselves as raft voters once they can reach
	// the leader (exactly once; AddVoter is the leader's call to make and
	// this node verifies approval there).
	if a.store != nil && !a.voterJoined() && a.cfg.Class != "ephemeral" {
		var out map[string]any
		if err := a.callPeer(a.ctx, leader, "/internal/raft/join", map[string]any{"node_id": a.cfg.NodeID}, &out); err == nil {
			a.setVoterJoined()
			a.Logf("seated as raft voter")
		}
	}
	n := a.runtimeNode()
	req := hbReq{Node: n, Running: a.runningTasks(), Links: a.linksSnapshot(), Voter: a.IsHead()}
	var resp sched.HeartbeatResp
	hctx, cancel := context.WithTimeout(a.ctx, 30*time.Second)
	defer cancel()
	if err := a.callPeer(hctx, leader, "/internal/hb", req, &resp); err != nil {
		return
	}
	a.applyAssigns(resp.Assigns, resp.Revoke)
}

func (a *Agent) runtimeNode() state.RuntimeNode {
	hi := a.hw
	load := hi.Sample()
	load.TasksRunning = len(a.runningTasks())
	n := state.RuntimeNode{
		ID: a.cfg.NodeID, Name: a.cfg.NodeName, Class: state.NodeClass(a.cfg.Class),
		HW: hi.HW, Fingerprint: a.id.Fingerprint(), Caps: state.Caps{
			MaxCPUPercent: a.cfg.MaxCPUPercent, MaxMemBytes: a.cfg.MaxMemBytes,
			OnlyWhenIdle: a.cfg.OnlyWhenIdle, Schedule: a.cfg.Schedule,
		},
		Load: load, Version: Version,
		Addrs: append(discovery.LocalAddrs(a.cfg.PeerPort), a.advertisedExtra()...),
	}
	if a.cfg.Role == "worker" {
		n.Paused = a.pausedByOwner()
	}
	return n
}

func (a *Agent) voterJoined() bool {
	a.exMu.Lock()
	defer a.exMu.Unlock()
	return a.voterIn
}

func (a *Agent) setVoterJoined() {
	a.exMu.Lock()
	defer a.exMu.Unlock()
	a.voterIn = true
}

func (a *Agent) linksSnapshot() map[string]state.LinkQuality {
	a.exMu.Lock()
	defer a.exMu.Unlock()
	out := make(map[string]state.LinkQuality, len(a.links))
	for k, v := range a.links {
		out[k] = v
	}
	return out
}

func (a *Agent) runningTasks() []string {
	a.exMu.Lock()
	defer a.exMu.Unlock()
	out := make([]string, 0, len(a.running))
	for id := range a.running {
		out = append(out, id)
	}
	return out
}

// applyAssigns starts new tasks and kills revoked ones.
func (a *Agent) applyAssigns(assigns []sched.Assign, revoke []string) {
	for _, id := range revoke {
		a.exMu.Lock()
		cancel := a.running[id]
		delete(a.running, id)
		a.exMu.Unlock()
		if cancel != nil {
			cancel()
		}
	}
	for _, as := range assigns {
		a.exMu.Lock()
		_, dup := a.running[as.TaskID]
		if !dup {
			ctx, cancel := context.WithCancel(a.ctx)
			a.running[as.TaskID] = cancel
			go a.execute(ctx, as)
		}
		a.exMu.Unlock()
	}
}

func (a *Agent) finishTask(id string) {
	a.exMu.Lock()
	delete(a.running, id)
	a.exMu.Unlock()
}

// execute runs one assigned task and posts the result.
func (a *Agent) execute(ctx context.Context, as sched.Assign) {
	defer a.finishTask(as.TaskID)
	defer func() {
		if r := recover(); r != nil {
			a.Logf("task %s panicked: %v (requeued by lease expiry)", as.TaskID, r)
		}
	}()
	start := time.Now()
	res := sched.TaskResult{JobID: as.JobID, TaskID: as.TaskID, Holder: a.cfg.NodeID}
	a.executeData(ctx, as, &res)
	res.DurationMs = time.Since(start).Milliseconds()
	leader, self := a.leaderAddr()
	if self {
		a.sched.Result(res)
		return
	}
	if leader == "" {
		return
	}
	_ = a.callPeer(a.ctx, leader, "/internal/result", res, nil)
}

// executeData runs a map or reduce phase with DuckDB.
func (a *Agent) executeData(ctx context.Context, as sched.Assign, res *sched.TaskResult) {
	if !a.checkEligible() {
		res.Error = "node became busy (owner is using it); task will be retried elsewhere"
		return
	}
	if d, err := time.ParseDuration(as.Timeout); err == nil && d > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, d)
		defer cancel()
	}
	workDir, err := a.hw.Workspace("task_" + as.TaskID)
	if err != nil {
		res.Error = err.Error()
		return
	}
	defer os.RemoveAll(workDir)
	eng := &engine.Runner{Bin: a.eng.Bin, WorkDir: workDir}

	// Gather input files, fetching missing blobs from holders.
	var files []string
	for _, b := range as.Blobs {
		if !a.cas.Has(b.Hash) {
			holders := append(append([]string{}, as.Sources[b.Hash]...), a.leaderID())
			var ferr error
			for _, h := range holders {
				if h == "" || h == a.cfg.NodeID {
					continue
				}
				if ferr = a.fetchBlobFrom(ctx, h, b.Hash); ferr == nil {
					break
				}
			}
			if ferr != nil && !a.cas.Has(b.Hash) {
				res.Error = fmt.Sprintf("fetch input %s (%s): %v", b.Name, b.Hash[:12], ferr)
				return
			}
		}
		local := filepath.Join(workDir, "in_"+b.Hash[:12]+"_"+sanitizeName(b.Name))
		if err := a.casLink(b.Hash, local); err != nil {
			res.Error = err.Error()
			return
		}
		files = append(files, local)
	}

	outPath := filepath.Join(workDir, as.OutName)
	var sql string
	if as.Kind == "reduce" {
		sql = engine.ReduceSQL(as.ReduceSQL, files, outPath)
	} else {
		sql = engine.InputView(files) + "\n" + engine.MapSQL(as.MapSQL, outPath)
	}
	if _, err := eng.Run(ctx, sql, as.MemMB, as.Threads); err != nil {
		res.Error = cleanDuckError(err.Error())
		return
	}
	rows, _ := eng.CountRows(ctx, outPath)
	refs, err := a.cas.RegisterLocal([]string{outPath})
	if err != nil || len(refs) == 0 {
		res.Error = fmt.Sprintf("store output: %v", err)
		return
	}
	fi, _ := os.Stat(outPath)
	res.OutputHash, res.OutputRows = refs[0].Hash, rows
	if fi != nil {
		res.BytesOut = fi.Size()
	}
}

// sanitizeName keeps blob file names filesystem-safe.
func sanitizeName(s string) string {
	out := make([]byte, 0, len(s))
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '.' || c == '-' || c == '_' {
			out = append(out, c)
		} else {
			out = append(out, '_')
		}
	}
	if len(out) == 0 {
		return "input"
	}
	return string(out)
}

func (a *Agent) checkEligible() bool {
	if a.cfg.OnlyWhenIdle && hw.IdleSeconds() >= 0 && hw.IdleSeconds() < 300 {
		return false
	}
	return true
}

func (a *Agent) pausedByOwner() bool { return false }

// fetchBlobFrom pulls a blob from one holder into the local CAS.
// Bulk transfers get a long-timeout client: a 500MB GGUF over a 10 Mbps
// relay link takes minutes, and the 30s RPC timeout used to kill it (B1).
func (a *Agent) fetchBlobFrom(ctx context.Context, holder, hash string) error {
	var cl *http.Client
	if holder == a.cfg.NodeID {
		cl = &http.Client{Timeout: 30 * time.Minute}
	} else {
		p, err := a.pm.Ensure(ctx, holder)
		if err != nil {
			return err
		}
		cl = p.BlobClient()
	}
	req, _ := httpNewRequest(ctx, "GET", "http://weave.internal/internal/blob/"+hash)
	resp, err := cl.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		return fmt.Errorf("holder %s: HTTP %d", holder, resp.StatusCode)
	}
	_, err = a.cas.StreamPut(hash, resp.Body)
	return err
}

// fetchBlobFromAny tries the leader, used when the head needs weights.
func (a *Agent) fetchBlobFromAny(hash string) error {
	if a.cas.Has(hash) {
		return nil
	}
	return a.fetchBlobFrom(a.ctx, a.leaderID(), hash)
}

func (a *Agent) leaderID() string {
	if a.store != nil {
		if id := a.store.LeaderID(); id != "" {
			return id
		}
	}
	if len(a.cfg.Seeds) > 0 {
		return a.cfg.Seeds[0]
	}
	return a.cfg.NodeID
}

// cleanDuckError trims DuckDB's verbose errors to the actionable part.
func cleanDuckError(msg string) string {
	lines := strings.Split(msg, "\n")
	// Keep the first line (error type) and any line mentioning our files.
	var keep []string
	for i, l := range lines {
		l = strings.TrimSpace(l)
		if l == "" {
			continue
		}
		if i == 0 || strings.Contains(l, "in_") || strings.Contains(l, "input") || strings.Contains(l, "line") {
			keep = append(keep, l)
		}
		if len(keep) >= 4 {
			break
		}
	}
	if len(keep) == 0 {
		return msg
	}
	out := strings.Join(keep, " | ")
	if len(out) > 600 {
		return out[:600] + "…"
	}
	return out
}

// casLink links a CAS blob into a task directory.
func (a *Agent) casLink(hash, dst string) error {
	src := a.cas.Path(hash)
	return os.Link(src, dst)
}

// probeLoop measures RTT and bandwidth to every connected peer.
func (a *Agent) probeLoop() {
	t := time.NewTicker(30 * time.Second)
	defer t.Stop()
	for {
		select {
		case <-a.ctx.Done():
			return
		case <-t.C:
			a.probeOnce()
		}
	}
}

func (a *Agent) probeOnce() {
	// RTT (yamux ping) every round; bandwidth (2 MB discard probe) when
	// unknown or older than 5 minutes. Results ride on heartbeats into
	// the scheduler's link matrix (placement + slowness warnings).
	for _, id := range a.pm.Peers() {
		p := a.pm.Get(id)
		if p == nil {
			continue
		}
		rtt, err := p.Ping()
		if err != nil {
			continue
		}
		lq := state.LinkQuality{RTTMs: float64(rtt.Microseconds()) / 1000, Path: p.Path(), UpdatedAt: time.Now()}
		a.exMu.Lock()
		old := a.links[id]
		a.links[id] = lq
		needBW := old.Mbps == 0 || time.Since(old.UpdatedAt) > 5*time.Minute
		a.exMu.Unlock()
		if needBW {
			if bw, err := p.MeasureBW(2 << 20); err == nil && bw > 0 {
				a.exMu.Lock()
				if cur, ok := a.links[id]; ok {
					cur.Mbps = bw
					cur.UpdatedAt = time.Now()
					a.links[id] = cur
				}
				a.exMu.Unlock()
			}
		}
	}
}
