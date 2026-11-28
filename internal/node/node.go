// Package node is the Weave agent: one binary that can be a head, a worker,
// or both. It wires identity, transport, raft, discovery, the scheduler, the
// task executor and the public API together.
package node

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"time"

	"github.com/parithosh-varma/weave/internal/cas"
	"github.com/parithosh-varma/weave/internal/config"
	"github.com/parithosh-varma/weave/internal/discovery"
	"github.com/parithosh-varma/weave/internal/engine"
	"github.com/parithosh-varma/weave/internal/hw"
	"github.com/parithosh-varma/weave/internal/identity"
	"github.com/parithosh-varma/weave/internal/model"
	"github.com/parithosh-varma/weave/internal/peer"
	"github.com/parithosh-varma/weave/internal/raftx"
	"github.com/parithosh-varma/weave/internal/relay"
	"github.com/parithosh-varma/weave/internal/sched"
	"github.com/parithosh-varma/weave/internal/state"
)

type Agent struct {
	cfg    *config.Config
	id     *identity.Identity
	hw     hw.Info
	pm     *peer.Manager
	cas    *cas.Store
	eng    *engine.Runner
	models *model.Manager

	store *raftx.Store // nil unless head-candidate
	sched *sched.Scheduler
	serve *ServeController

	mux     *http.ServeMux
	httpSrv *http.Server

	disc *discovery.Listener

	// worker execution state
	exMu    sync.Mutex
	running map[string]context.CancelFunc
	links   map[string]state.LinkQuality
	voterIn bool

	tunnelMu sync.Mutex
	tunnels  map[string]bool // allowed 127.0.0.1:port tunnel targets

	ctx    context.Context
	cancel context.CancelFunc
	logf   func(string, ...any)
}

func (a *Agent) Logf(f string, args ...any) {
	if a.logf != nil {
		a.logf(f, args...)
	}
}

func New(cfg *config.Config, logf func(string, ...any)) (*Agent, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	id, err := identity.Load(cfg.DataDir)
	if err != nil {
		return nil, fmt.Errorf("no identity: run `weave init` or `weave join` first (%w)", err)
	}
	if id.NodeID != cfg.NodeID {
		return nil, fmt.Errorf("identity in %s belongs to node %s, config says %s",
			cfg.DataDir, id.NodeID, cfg.NodeID)
	}
	casStore, err := cas.New(cfg.BlobDir)
	if err != nil {
		return nil, err
	}
	a := &Agent{
		cfg: cfg, id: id, hw: hw.Detect(cfg.DataDir), cas: casStore,
		eng:     &engine.Runner{WorkDir: filepath.Join(cfg.DataDir, "work")},
		models:  model.NewManager(cfg.LlamaDir, filepath.Join(cfg.DataDir, "models")),
		running: map[string]context.CancelFunc{}, links: map[string]state.LinkQuality{},
		tunnels: map[string]bool{},
		logf:    logf,
	}
	a.ctx, a.cancel = context.WithCancel(context.Background())
	duck := cfg.DuckDB
	if duck == "" {
		duck = findDuckDB(cfg.DataDir)
	}
	if _, err := os.Stat(duck); err == nil {
		a.eng.Bin = duck
	}
	a.serve = NewServeController(a)
	return a, nil
}

func (a *Agent) SelfID() string              { return a.cfg.NodeID }
func (a *Agent) Config() *config.Config      { return a.cfg }
func (a *Agent) CAS() *cas.Store             { return a.cas }
func (a *Agent) Sched() *sched.Scheduler     { return a.sched }
func (a *Agent) ServeCtrl() *ServeController { return a.serve }
func (a *Agent) IsHead() bool                { return a.cfg.Role != "worker" }
func (a *Agent) IsLeader() bool              { return a.store != nil && a.store.IsLeader() }
func (a *Agent) LeaderID() string {
	if a.store == nil {
		return ""
	}
	return a.store.LeaderID()
}
func (a *Agent) AdminToken() string { return a.adminToken() }

// ClusterInfo returns the durable cluster record.
func (a *Agent) ClusterInfo() state.ClusterInfo {
	var ci state.ClusterInfo
	if b, ok := a.storeGet(clusterKey("info")); ok {
		_ = json.Unmarshal(b, &ci)
	}
	if ci.ID == "" {
		ci.ID, ci.Name = a.cfg.ClusterID, a.cfg.ClusterName
	}
	return ci
}

// SetPublicHandler installs the public API mux so non-leader heads can
// forward writes to the leader over the peer transport.
func (a *Agent) SetPublicHandler(h http.Handler) {
	a.mux.Handle("/internal/fwd/", http.StripPrefix("/internal/fwd", h))
}

// NodeRecord returns the durable record for a node, or nil.
func (a *Agent) NodeRecord(id string) *state.NodeRecord { return a.nodeRecord(id) }

// PeerHTTP returns an HTTP client multiplexed to a peer's internal API.
func (a *Agent) PeerHTTP(nodeID string) (*http.Client, error) { return a.peerHTTP(nodeID) }

// Start brings up transport, discovery, state and loops.
func (a *Agent) Start() error {
	a.buildMux()
	a.pm = peer.New(peer.Config{
		SelfID: a.cfg.NodeID, Ident: a.id, CAPEM: a.caPEM(),
		Listen:   fmt.Sprintf(":%d", a.cfg.PeerPort),
		RelayURL: a.cfg.RelayURL, ClusterID: a.cfg.ClusterID, RelayAuth: relayAuth(a.cfg),
		Internal:    a.mux,
		AllowTunnel: a.allowTunnel,
		Revoked:     a.isRevoked,
		Logf:        a.Logf,
	})
	if err := a.pm.Start(a.ctx); err != nil {
		return err
	}
	if a.IsHead() {
		bootstrap := false
		if _, err := os.Stat(filepath.Join(a.cfg.DataDir, "raft", "raft-log.db")); err != nil {
			// first head start bootstraps a single-node cluster
			bootstrap = a.cfg.HeadURL == "" || a.cfg.HeadURL == a.localPublicURL()
		}
		st, err := raftx.Open(raftx.Options{
			Dir: filepath.Join(a.cfg.DataDir, "raft"), SelfID: a.cfg.NodeID,
			PM: a.pm, AcceptLn: a.pm.RaftListener(), Bootstrap: bootstrap, Log: a,
		})
		if err != nil {
			return fmt.Errorf("raft: %w", err)
		}
		a.store = st
		a.ensureClusterRecords()
		a.sched = sched.New(st, a.cfg.NodeID, a.Logf)
		go a.leaderLoop()
	}
	if a.cfg.Discovery && a.cfg.ClusterID != "" {
		a.startDiscovery()
	}
	// seeds: also try direct dials in the background
	for _, s := range a.cfg.Seeds {
		go a.pm.Ensure(a.ctx, s)
	}
	for id, addrs := range a.cfg.StaticPeers {
		a.pm.SetAddrs(id, addrs)
		go a.pm.Ensure(a.ctx, id)
	}
	go a.heartbeatLoop()
	go a.probeLoop()
	go a.tickLoop()
	return nil
}

// findDuckDB locates the staged DuckDB CLI: <datadir>/duckdb/current/duckdb
// first (what the installer lays down), then the per-OS/arch staging dir.
func findDuckDB(dataDir string) string {
	cands := []string{filepath.Join(dataDir, "duckdb", "current", "duckdb")}
	var asset string
	switch runtime.GOOS + "/" + runtime.GOARCH {
	case "darwin/arm64":
		asset = "osx-arm64"
	case "darwin/amd64":
		asset = "osx-amd64"
	case "linux/arm64":
		asset = "linux-arm64"
	case "linux/amd64":
		asset = "linux-amd64"
	case "windows/amd64":
		asset = "windows-amd64"
	}
	if asset != "" {
		cands = append(cands, filepath.Join(dataDir, "duckdb", asset, "duckdb"))
	}
	for _, c := range cands {
		if st, err := os.Stat(c); err == nil && !st.IsDir() {
			return c
		}
	}
	return ""
}

// RunRelayProxy connects to the relay as the cluster's HTTP proxy so that
// remote nodes (and owners) can reach this head's public API through the
// relay's /c/<cluster>/... path. Only useful on the head.
func (a *Agent) RunRelayProxy(local http.Handler) {
	if a.cfg.RelayURL == "" || a.cfg.ClusterID == "" {
		return
	}
	pc := &relay.ProxyClient{
		Cfg: relay.DialConfig{
			RelayURL: a.cfg.RelayURL, ClusterID: a.cfg.ClusterID,
			// The proxy connection is separate from this node's pairing
			// connection; it must not steal the node's relay slot.
			NodeID: a.cfg.NodeID + "/proxy", Auth: relayAuth(a.cfg),
		},
		Local: local,
		Logf:  a.Logf,
	}
	go pc.Run(a.ctx)
}

func (a *Agent) localPublicURL() string {
	return fmt.Sprintf("http://127.0.0.1:%d", a.cfg.PublicPort)
}

func (a *Agent) allowTunnel(addr string) bool {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return false
	}
	if host != "127.0.0.1" && host != "localhost" {
		return false
	}
	a.tunnelMu.Lock()
	defer a.tunnelMu.Unlock()
	return a.tunnels[port]
}

func (a *Agent) allowTunnelPort(port int) func() {
	a.tunnelMu.Lock()
	a.tunnels[fmt.Sprint(port)] = true
	a.tunnelMu.Unlock()
	return func() {
		a.tunnelMu.Lock()
		delete(a.tunnels, fmt.Sprint(port))
		a.tunnelMu.Unlock()
	}
}

func relayAuth(cfg *config.Config) string {
	return identity.SecretHash(cfg.Secret)
}

func (a *Agent) Printf(f string, v ...any) { a.Logf(f, v...) }

func (a *Agent) Stop() {
	a.cancel()
	if a.store != nil {
		_ = a.store.Close()
	}
	if a.disc != nil {
		a.disc.Close()
	}
	if a.pm != nil {
		a.pm.Close()
	}
	if a.httpSrv != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		_ = a.httpSrv.Shutdown(ctx)
		cancel()
	}
}

// leaderLoop runs leader-only background work: scheduler tick + serve health.
func (a *Agent) leaderLoop() {
	t := time.NewTicker(2 * time.Second)
	defer t.Stop()
	ensured := false
	ensure := func() {
		if !ensured {
			ensured = true
			a.ensureClusterRecords()
		}
	}
	for {
		select {
		case <-a.ctx.Done():
			return
		case isLeader := <-a.store.LeaderCh():
			a.Logf("raft leadership: leader=%v", isLeader)
			if isLeader {
				ensure()
			}
		case <-t.C:
			if a.store.IsLeader() && a.sched != nil {
				ensure()
				a.sched.Tick()
			}
		}
	}
}

func (a *Agent) tickLoop() {
	t := time.NewTicker(10 * time.Second)
	defer t.Stop()
	for {
		select {
		case <-a.ctx.Done():
			return
		case <-t.C:
			if a.IsLeader() && a.store.IsLeader() {
				a.serve.HealthCheck()
			}
		}
	}
}

func (a *Agent) startDiscovery() {
	host, _, _ := net.SplitHostPort(fmt.Sprintf(":%d", a.cfg.PeerPort))
	_ = host
	b := discovery.Beacon{
		ClusterID: a.cfg.ClusterID, NodeID: a.cfg.NodeID, Name: a.cfg.NodeName,
		Class: a.cfg.Class, PublicPort: a.cfg.PublicPort, PeerPort: a.cfg.PeerPort,
		Addrs:   append(discovery.LocalAddrs(a.cfg.PeerPort), a.advertisedExtra()...),
		HeadURL: a.headAdvertiseURL(), RelayURL: a.cfg.RelayURL,
	}
	a.disc = discovery.New(a.cfg.ClusterID, b, discovery.Handler{
		OnBeacon: func(rb discovery.Beacon) {
			if len(rb.Addrs) > 0 {
				a.pm.SetAddrs(rb.NodeID, rb.Addrs)
			}
			// opportunistic dial: discovery means LAN, dial now
			go a.pm.Ensure(a.ctx, rb.NodeID)
		},
	})
	if err := a.disc.Start(a.ctx); err != nil {
		a.Logf("discovery unavailable: %v", err)
	}
}

// advertisedExtra includes user-configured seeds' host parts? No: LocalAddrs
// covers LAN. Containers need explicit advertise via WEAVE_ADVERTISE.
func (a *Agent) advertisedExtra() []string {
	if v := os.Getenv("WEAVE_ADVERTISE"); v != "" {
		return []string{v}
	}
	return nil
}

func (a *Agent) headAdvertiseURL() string {
	if a.cfg.HeadURL != "" {
		return a.cfg.HeadURL
	}
	if a.IsHead() {
		return a.localPublicURL()
	}
	return ""
}

// writeJSON is a small helper for internal handlers.
func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("content-type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}
