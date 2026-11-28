package api

import (
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"net/http/httputil"
	"strings"

	"github.com/parithosh-varma/weave/internal/node"
	"github.com/parithosh-varma/weave/web"
)

// distFS is the committed dashboard bundle (web/dist) rooted for serving.
// It is nil only if the bundle was never built; the handler reports that
// with the fix instead of a bare 404.
var distFS = func() fs.FS {
	sub, err := fs.Sub(web.Dist, "dist")
	if err != nil {
		return nil
	}
	return sub
}()

// ---- models ----

type deployReq struct {
	Name       string `json:"name"`
	GGUF       string `json:"gguf"`
	GGUFName   string `json:"gguf_name"`
	SizeBytes  uint64 `json:"size_bytes"`
	Replicas   int    `json:"replicas"`
	ContextLen int    `json:"context_len"`
	Force      bool   `json:"force"`
}

func (s *Server) handleModels(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case "GET":
		writeJSON(w, s.agent.ServeCtrl().Models())
	case "POST":
		if !s.requireLeader(w, r) {
			return
		}
		body, _ := io.ReadAll(io.LimitReader(r.Body, 1<<20))
		var req deployReq
		if err := json.Unmarshal(body, &req); err != nil || req.Name == "" || req.GGUF == "" {
			writeErr(w, 400, "body must be {name, gguf, ...}")
			return
		}
		if !s.agent.CAS().Has(req.GGUF) {
			writeErr(w, 400, fmt.Sprintf("weights %s are not on the head; upload the GGUF first", req.GGUF[:12]))
			return
		}
		st, err := s.agent.ServeCtrl().Deploy(node.DeployRequest{
			Name: req.Name, GGUF: req.GGUF, GGUFName: req.GGUFName,
			SizeBytes: req.SizeBytes, Replicas: req.Replicas,
			ContextLen: req.ContextLen, Force: req.Force,
		})
		if err != nil {
			if pw, ok := err.(*node.PlanWarning); ok {
				w.WriteHeader(409)
				writeJSON(w, map[string]any{
					"error":    "planner warns this setup will be slow",
					"plan":     pw.Plan,
					"warnings": pw.Warnings,
					"est_tps":  pw.EstTPS,
					"hint":     "retry with force=true if you want it anyway (`weave serve-model --force`)",
				})
				return
			}
			writeErr(w, 400, err.Error())
			return
		}
		w.WriteHeader(201)
		writeJSON(w, st)
	default:
		writeErr(w, 405, "method not allowed")
	}
}

func (s *Server) handleModelOne(w http.ResponseWriter, r *http.Request) {
	rest := strings.TrimPrefix(r.URL.Path, "/api/v1/models/")
	parts := strings.SplitN(rest, "/", 2)
	name, action := parts[0], ""
	if len(parts) > 1 {
		action = parts[1]
	}
	switch {
	case r.Method == "GET" && action == "":
		st := s.agent.ServeCtrl().Get(name)
		if st == nil {
			writeErr(w, 404, "no such model")
			return
		}
		writeJSON(w, st)
	case r.Method == "DELETE":
		if !s.requireLeader(w, r) {
			return
		}
		if err := s.agent.ServeCtrl().StopDeployment(name); err != nil {
			writeErr(w, 404, err.Error())
			return
		}
		writeJSON(w, map[string]any{"ok": true})
	default:
		writeErr(w, 405, "method not allowed")
	}
}

// ---- OpenAI-compatible endpoints ----

func (s *Server) handleOAIModels(w http.ResponseWriter, r *http.Request) {
	type m struct {
		ID      string `json:"id"`
		Object  string `json:"object"`
		OwnedBy string `json:"owned_by"`
	}
	var list []m
	for _, st := range s.agent.ServeCtrl().Models() {
		if st.State == "ready" || st.State == "degraded" {
			list = append(list, m{ID: st.Name, Object: "model", OwnedBy: "weave"})
		}
	}
	writeJSON(w, map[string]any{"object": "list", "data": list})
}

func (s *Server) handleOAIProxy(w http.ResponseWriter, r *http.Request) {
	var name string
	if r.Method == "POST" {
		body, _ := io.ReadAll(io.LimitReader(r.Body, 8<<20))
		var req struct {
			Model string `json:"model"`
		}
		_ = json.Unmarshal(body, &req)
		name = req.Model
		// re-attach body for the proxy
		r.Body = io.NopCloser(strings.NewReader(string(body)))
		r.ContentLength = int64(len(body))
	}
	if name == "" {
		name = r.URL.Query().Get("model")
	}
	if name == "" {
		// default: the only deployed model
		models := s.agent.ServeCtrl().Models()
		ready := []string{}
		for _, m := range models {
			if m.State == "ready" || m.State == "degraded" {
				ready = append(ready, m.Name)
			}
		}
		if len(ready) == 1 {
			name = ready[0]
		}
	}
	if name == "" {
		writeErr(w, 400, "specify \"model\"; see GET /v1/models")
		return
	}
	target, err := s.agent.ServeCtrl().EndpointFor(name)
	if err != nil {
		writeErr(w, 503, err.Error())
		return
	}
	// NOTE: target must be bare (no path): SingleHostReverseProxy joins
	// the target path with the incoming request path itself.
	rp, err := oaiProxy(target)
	if err != nil {
		writeErr(w, 500, err.Error())
		return
	}
	rp.ServeHTTP(w, r)
}

func oaiProxy(target string) (*httputil.ReverseProxy, error) {
	u, err := parseURL(target)
	if err != nil {
		return nil, err
	}
	rp := httputil.NewSingleHostReverseProxy(u)
	rp.FlushInterval = -1
	rp.ErrorHandler = func(w http.ResponseWriter, r *http.Request, err error) {
		http.Error(w, "model backend is unreachable: "+err.Error()+". The serving node may have left; check `weave models`.", http.StatusBadGateway)
	}
	return rp, nil
}

func (s *Server) handleDash(w http.ResponseWriter, r *http.Request) {
	// Only the SPA entrypoint and its bundled assets are served here. The
	// mux routes /api/* and /v1/* first, so those stay byte-identical;
	// anything else under `/` is a 404, same as before.
	p := strings.TrimPrefix(r.URL.Path, "/")
	if p == "" {
		p = "index.html"
	}
	if p != "index.html" && !strings.HasPrefix(p, "assets/") {
		http.NotFound(w, r)
		return
	}
	if distFS == nil {
		writeErr(w, 500, "dashboard bundle missing; run `cd web && npm run build` and rebuild the binary")
		return
	}
	data, err := fs.ReadFile(distFS, p)
	if err != nil {
		http.NotFound(w, r)
		return
	}
	ct := "application/octet-stream"
	switch {
	case strings.HasSuffix(p, ".html"):
		ct = "text/html; charset=utf-8"
	case strings.HasSuffix(p, ".js"):
		ct = "text/javascript; charset=utf-8"
	case strings.HasSuffix(p, ".css"):
		ct = "text/css; charset=utf-8"
	case strings.HasSuffix(p, ".svg"):
		ct = "image/svg+xml"
	}
	w.Header().Set("content-type", ct)
	w.Header().Set("cache-control", "no-store")
	_, _ = w.Write(data)
}
