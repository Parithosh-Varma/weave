// Package api is the head's public HTTP API: dashboard data, job submission,
// model management, enrollment, and the OpenAI-compatible endpoint.
package api

import (
	"embed"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/parithosh-varma/weave/internal/node"
	"github.com/parithosh-varma/weave/internal/state"
)

//go:embed dashboard.html
var dashboardHTML string

var _ = embed.FS{}

type Server struct {
	agent *node.Agent
	mux   *http.ServeMux
}

func New(agent *node.Agent) *Server {
	s := &Server{agent: agent, mux: http.NewServeMux()}
	s.routes()
	// allow leader-forwarding from non-leader heads
	agent.SetPublicHandler(s.mux)
	return s
}

func (s *Server) Handler() http.Handler { return s.mux }

func (s *Server) routes() {
	m := s.mux
	m.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, map[string]any{"ok": true, "node": s.agent.SelfID(), "leader": s.agent.IsLeader()})
	})
	// enrollment (join-secret auth, not admin token)
	m.HandleFunc("/api/v1/enroll", s.handleEnroll)
	m.HandleFunc("/api/v1/enroll/status", s.handleEnrollStatus)
	// everything else: admin token (bypassed for leader-forwarded calls)
	m.Handle("/api/v1/state", s.auth(http.HandlerFunc(s.handleState)))
	m.Handle("/api/v1/pending", s.auth(http.HandlerFunc(s.handlePending)))
	m.Handle("/api/v1/nodes/", s.auth(http.HandlerFunc(s.handleNodes)))
	m.Handle("/api/v1/blobs/", s.auth(http.HandlerFunc(s.handleBlobs)))
	m.Handle("/api/v1/jobs", s.auth(http.HandlerFunc(s.handleJobs)))
	m.Handle("/api/v1/jobs/", s.auth(http.HandlerFunc(s.handleJobOne)))
	m.Handle("/api/v1/models", s.auth(http.HandlerFunc(s.handleModels)))
	m.Handle("/api/v1/models/", s.auth(http.HandlerFunc(s.handleModelOne)))
	m.Handle("/v1/models", s.auth(http.HandlerFunc(s.handleOAIModels)))
	m.Handle("/v1/chat/completions", s.auth(http.HandlerFunc(s.handleOAIProxy)))
	m.Handle("/v1/completions", s.auth(http.HandlerFunc(s.handleOAIProxy)))
	m.Handle("/", http.HandlerFunc(s.handleDash))
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("content-type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}

func writeErr(w http.ResponseWriter, code int, msg string) {
	w.WriteHeader(code)
	writeJSON(w, map[string]string{"error": msg})
}

// auth checks the admin bearer token, except for requests arriving via the
// leader-forward path (they already passed peer mTLS).
func (s *Server) auth(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Weave-Forwarded") == "1" {
			next.ServeHTTP(w, r)
			return
		}
		got := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
		if got == "" {
			got = r.URL.Query().Get("token")
		}
		if got != s.agent.AdminToken() {
			writeErr(w, 401, "bad or missing admin token; run `weave token` on the head and retry")
			return
		}
		next.ServeHTTP(w, r)
	})
}

// requireLeader forwards mutating calls to the leader when this head is a follower.
func (s *Server) requireLeader(w http.ResponseWriter, r *http.Request) bool {
	if s.agent.IsLeader() {
		return true
	}
	leader := s.agent.LeaderID()
	if leader == "" || s.agent.Sched() == nil {
		writeErr(w, 503, "no leader elected yet; retry in a few seconds")
		return false
	}
	// Forward over the peer transport.
	body, _ := io.ReadAll(io.LimitReader(r.Body, 64<<20))
	req, err := http.NewRequestWithContext(r.Context(), r.Method, "http://weave.internal/internal/fwd"+r.URL.RequestURI(), strings.NewReader(string(body)))
	if err != nil {
		writeErr(w, 502, err.Error())
		return false
	}
	for k, v := range r.Header {
		if strings.HasPrefix(strings.ToLower(k), "content-") {
			req.Header[k] = v
		}
	}
	req.Header.Set("X-Weave-Forwarded", "1")
	cl, err := s.agent.PeerHTTP(leader)
	if err != nil {
		writeErr(w, 502, "leader unreachable: "+err.Error())
		return false
	}
	resp, err := cl.Do(req)
	if err != nil {
		writeErr(w, 502, "leader unreachable: "+err.Error())
		return false
	}
	defer resp.Body.Close()
	for k, v := range resp.Header {
		w.Header()[k] = v
	}
	w.WriteHeader(resp.StatusCode)
	_, _ = io.Copy(w, io.LimitReader(resp.Body, 64<<20))
	return false // response already written
}

type stateResp struct {
	Cluster  state.ClusterInfo    `json:"cluster"`
	Self     string               `json:"self"`
	Leader   string               `json:"leader"`
	IsLeader bool                 `json:"is_leader"`
	Nodes    []*state.RuntimeNode `json:"nodes"`
	Jobs     []*state.Job         `json:"jobs"`
	Models   []state.ModelStatus  `json:"models"`
	Pending  int                  `json:"pending"`
	Now      int64                `json:"now"`
}

func (s *Server) handleState(w http.ResponseWriter, r *http.Request) {
	a := s.agent
	resp := stateResp{
		Cluster: a.ClusterInfo(), Self: a.SelfID(),
		Leader: a.LeaderID(), IsLeader: a.IsLeader(),
		Now: time.Now().Unix(),
	}
	if a.Sched() != nil {
		resp.Nodes = a.Sched().Nodes()
		resp.Jobs = a.Sched().Jobs()
		resp.Pending = len(a.PendingNodes())
	}
	resp.Models = a.ServeCtrl().Models()
	writeJSON(w, resp)
}

// ---- enrollment ----

func (s *Server) handleEnroll(w http.ResponseWriter, r *http.Request) {
	if r.Method != "POST" {
		writeErr(w, 405, "POST only")
		return
	}
	if !s.requireLeader(w, r) {
		return
	}
	secret := r.Header.Get("X-Weave-Join-Secret")
	body, _ := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	var req node.EnrollRequest
	if err := json.Unmarshal(body, &req); err != nil {
		writeErr(w, 400, "bad join request")
		return
	}
	writeJSON(w, s.agent.Enroll(req, secret))
}

func (s *Server) handleEnrollStatus(w http.ResponseWriter, r *http.Request) {
	if !s.requireLeader(w, r) {
		return
	}
	secret := r.Header.Get("X-Weave-Join-Secret")
	id := r.URL.Query().Get("node")
	if rec := s.agent.NodeRecord(id); rec != nil && rec.Approved {
		writeJSON(w, map[string]any{"status": "approved"})
		return
	}
	_ = secret
	writeJSON(w, map[string]any{"status": "pending"})
}

// ---- nodes ----

func (s *Server) handlePending(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, s.agent.PendingNodes())
}

func (s *Server) handleNodes(w http.ResponseWriter, r *http.Request) {
	rest := strings.TrimPrefix(r.URL.Path, "/api/v1/nodes/")
	parts := strings.SplitN(rest, "/", 2)
	id, action := parts[0], ""
	if len(parts) > 1 {
		action = parts[1]
	}
	switch r.Method {
	case "POST":
		if !s.requireLeader(w, r) {
			return
		}
		switch action {
		case "approve":
			cert, _, err := s.agent.Approve(id)
			if err != nil {
				writeErr(w, 404, err.Error())
				return
			}
			_ = cert
			writeJSON(w, map[string]any{"ok": true})
		case "throttle":
			// POST /api/v1/nodes/<id>/throttle {"mbps": N}
			// Caps this head's peer link to the node at N Mbit/s (0 clears).
			// Used by owners on metered networks and by `weave bench` to
			// simulate a bad link. The cap only affects newly established
			// streams on some paths, so re-dial after setting it.
			body, _ := io.ReadAll(io.LimitReader(r.Body, 1<<20))
			var req struct {
				Mbps float64 `json:"mbps"`
			}
			if err := json.Unmarshal(body, &req); err != nil || req.Mbps < 0 {
				writeErr(w, 400, "body must be {mbps: N} with N >= 0 (0 clears)")
				return
			}
			s.agent.SetBandwidthCap(id, req.Mbps)
			writeJSON(w, map[string]any{"ok": true, "mbps": req.Mbps})
		case "pause":
			s.agent.Sched().SetPaused(id, true)
			writeJSON(w, map[string]any{"ok": true})
		case "resume":
			s.agent.Sched().SetPaused(id, false)
			writeJSON(w, map[string]any{"ok": true})
		default:
			writeErr(w, 404, "unknown node action")
		}
	case "DELETE":
		if !s.requireLeader(w, r) {
			return
		}
		if err := s.agent.RevokeNode(id); err != nil {
			writeErr(w, 400, err.Error())
			return
		}
		writeJSON(w, map[string]any{"ok": true})
	default:
		writeErr(w, 405, "method not allowed")
	}
}

// ---- blobs ----

func (s *Server) handleBlobs(w http.ResponseWriter, r *http.Request) {
	hash := strings.TrimPrefix(r.URL.Path, "/api/v1/blobs/")
	if len(hash) != 64 {
		writeErr(w, 400, "bad blob hash")
		return
	}
	switch r.Method {
	case "PUT":
		if !s.requireLeader(w, r) {
			return
		}
		n, err := s.agent.CAS().StreamPut(hash, io.LimitReader(r.Body, 20<<30))
		if err != nil {
			writeErr(w, 400, fmt.Sprintf("rejected upload: %v. The file may be corrupted in transit; retry.", err))
			return
		}
		s.agent.ServeCtrl().NoteHolder(hash, s.agent.SelfID())
		writeJSON(w, map[string]any{"ok": true, "bytes": n})
	case "GET":
		http.ServeFile(w, r, s.agent.CAS().Path(hash))
	case "HEAD":
		if s.agent.CAS().Has(hash) {
			w.WriteHeader(200)
		} else {
			w.WriteHeader(404)
		}
	default:
		writeErr(w, 405, "method not allowed")
	}
}

// ---- jobs ----

type submitReq struct {
	Name     string          `json:"name"`
	Priority int             `json:"priority"`
	Data     *state.DataSpec `json:"data"`
}

func (s *Server) handleJobs(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case "GET":
		writeJSON(w, s.agent.Sched().Jobs())
	case "POST":
		if !s.requireLeader(w, r) {
			return
		}
		body, _ := io.ReadAll(io.LimitReader(r.Body, 4<<20))
		var req submitReq
		if err := json.Unmarshal(body, &req); err != nil || req.Data == nil {
			writeErr(w, 400, "body must be {name, data:{inputs, map_sql, ...}}")
			return
		}
		if req.Name == "" {
			req.Name = "job " + time.Now().Format("15:04:05")
		}
		// Verify inputs exist locally; if not, the submitting node must upload first.
		for _, in := range req.Data.Inputs {
			if !s.agent.CAS().Has(in.Hash) {
				writeErr(w, 400, fmt.Sprintf("input %s (%s) is not on the head; upload it first with `weave put`",
					in.Name, in.Hash[:12]))
				return
			}
		}
		j, err := s.agent.Sched().SubmitData(req.Name, req.Data, req.Priority)
		if err != nil {
			writeErr(w, 400, err.Error())
			return
		}
		w.WriteHeader(201)
		writeJSON(w, j)
	default:
		writeErr(w, 405, "method not allowed")
	}
}

func (s *Server) handleJobOne(w http.ResponseWriter, r *http.Request) {
	rest := strings.TrimPrefix(r.URL.Path, "/api/v1/jobs/")
	parts := strings.SplitN(rest, "/", 2)
	id, action := parts[0], ""
	if len(parts) > 1 {
		action = parts[1]
	}
	switch {
	case r.Method == "GET" && action == "":
		j := s.agent.Sched().Job(id)
		if j == nil {
			writeErr(w, 404, "no such job")
			return
		}
		writeJSON(w, map[string]any{"job": j, "tasks": s.agent.Sched().TasksOf(id)})
	case r.Method == "POST" && action == "cancel":
		if !s.requireLeader(w, r) {
			return
		}
		if err := s.agent.Sched().Cancel(id); err != nil {
			writeErr(w, 400, err.Error())
			return
		}
		writeJSON(w, map[string]any{"ok": true})
	case r.Method == "GET" && action == "output":
		j := s.agent.Sched().Job(id)
		if j == nil || j.State != state.JobDone {
			writeErr(w, 404, "job has no output yet")
			return
		}
		// Find the reduce task output (or single map output).
		var hash string
		for _, t := range s.agent.Sched().TasksOf(id) {
			if t.State == state.TaskDone && t.OutputHash != "" {
				hash = t.OutputHash // last one wins = reduce output
			}
		}
		if hash == "" || !s.agent.CAS().Has(hash) {
			writeErr(w, 404, "output not on this node")
			return
		}
		http.ServeFile(w, r, s.agent.CAS().Path(hash))
	default:
		writeErr(w, 405, "method not allowed")
	}
}
