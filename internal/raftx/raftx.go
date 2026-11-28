// Package raftx provides the replicated cluster state. Every durable fact
// (node enrollment, approvals, job records, model deployments) is a key/value
// entry in a raft log. Raft traffic travels over the same multiplexed,
// mTLS transport as the rest of Weave, so failover works over any path.
package raftx

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/hashicorp/go-hclog"
	"github.com/hashicorp/raft"
	raftboltdb "github.com/hashicorp/raft-boltdb/v2"

	"github.com/parithosh-varma/weave/internal/peer"
)

type Cmd struct {
	Op    string `json:"op"`
	Key   string `json:"key"`
	Value []byte `json:"value,omitempty"`
}

// FSM is the replicated key/value state machine.
type FSM struct {
	mu sync.RWMutex
	kv map[string][]byte
}

func (f *FSM) Apply(l *raft.Log) any {
	var c Cmd
	if err := json.Unmarshal(l.Data, &c); err != nil {
		return err
	}
	f.mu.Lock()
	switch c.Op {
	case "put":
		f.kv[c.Key] = c.Value
	case "del":
		delete(f.kv, c.Key)
	}
	f.mu.Unlock()
	return nil
}

func (f *FSM) Snapshot() (raft.FSMSnapshot, error) {
	f.mu.RLock()
	m := make(map[string][]byte, len(f.kv))
	for k, v := range f.kv {
		m[k] = v
	}
	f.mu.RUnlock()
	return &snap{data: m}, nil
}

func (f *FSM) Restore(rc io.ReadCloser) error {
	defer rc.Close()
	var m map[string][]byte
	if err := json.NewDecoder(rc).Decode(&m); err != nil {
		return err
	}
	f.mu.Lock()
	f.kv = m
	f.mu.Unlock()
	return nil
}

type snap struct{ data map[string][]byte }

func (s *snap) Persist(sink raft.SnapshotSink) error {
	b, _ := json.Marshal(s.data)
	if _, err := sink.Write(b); err != nil {
		_ = sink.Cancel()
		return err
	}
	return sink.Close()
}
func (s *snap) Release() {}

// raftStream dials peers through the peer manager; addresses are node IDs.
type raftStream struct {
	pm     *peer.Manager
	selfID string
	accept net.Listener
}

type weaveAddr string

func (a weaveAddr) Network() string { return "weave" }
func (a weaveAddr) String() string  { return string(a) }

func (s *raftStream) Dial(addr raft.ServerAddress, timeout time.Duration) (net.Conn, error) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	p, err := s.pm.Ensure(ctx, string(addr))
	if err != nil {
		return nil, err
	}
	return p.OpenKind('R')
}

func (s *raftStream) Accept() (net.Conn, error) { return s.accept.Accept() }
func (s *raftStream) Close() error              { return s.accept.Close() }
func (s *raftStream) Addr() net.Addr            { return weaveAddr(s.selfID) }

// Store wraps the raft node and exposes a small KV API.
type Store struct {
	fsm   *FSM
	raft  *raft.Raft
	trans *raft.NetworkTransport
	dir   string
	mu    sync.Mutex
	lead  chan struct{}
}

type Logger interface {
	Printf(format string, v ...any)
}

type Options struct {
	Dir       string
	SelfID    string
	PM        *peer.Manager
	AcceptLn  net.Listener
	Bootstrap bool
	Log       Logger
}

func Open(o Options) (*Store, error) {
	if err := os.MkdirAll(o.Dir, 0o700); err != nil {
		return nil, err
	}
	logStore, err := raftboltdb.NewBoltStore(filepath.Join(o.Dir, "raft-log.db"))
	if err != nil {
		return nil, err
	}
	stable, err := raftboltdb.NewBoltStore(filepath.Join(o.Dir, "raft-stable.db"))
	if err != nil {
		return nil, err
	}
	snaps, err := raft.NewFileSnapshotStore(o.Dir, 2, os.Stderr)
	if err != nil {
		return nil, err
	}
	stream := &raftStream{pm: o.PM, selfID: o.SelfID, accept: o.AcceptLn}
	cfg := raft.DefaultConfig()
	cfg.LocalID = raft.ServerID(o.SelfID)
	cfg.HeartbeatTimeout = 1500 * time.Millisecond
	cfg.ElectionTimeout = 1500 * time.Millisecond
	cfg.LeaderLeaseTimeout = 700 * time.Millisecond
	cfg.CommitTimeout = 50 * time.Millisecond
	cfg.SnapshotInterval = 60 * time.Second
	cfg.SnapshotThreshold = 128
	cfg.TrailingLogs = 4096
	if o.Log != nil {
		cfg.Logger = hclog.New(&hclog.LoggerOptions{Name: "raft", Output: &logWriter{o.Log}})
	}
	trans := raft.NewNetworkTransportWithConfig(&raft.NetworkTransportConfig{
		Stream:  stream,
		MaxPool: 4,
		Timeout: 5 * time.Second,
	})
	s := &Store{fsm: &FSM{kv: map[string][]byte{}}, trans: trans, dir: o.Dir, lead: make(chan struct{})}
	logCache, err := raft.NewLogCache(512, logStore)
	if err != nil {
		return nil, err
	}
	r, err := raft.NewRaft(cfg, s.fsm, logCache, stable, snaps, trans)
	if err != nil {
		return nil, err
	}
	s.raft = r
	if o.Bootstrap {
		has, err := raft.HasExistingState(logStore, stable, snaps)
		if err != nil {
			return nil, err
		}
		if !has {
			fut := r.BootstrapCluster(raft.Configuration{Servers: []raft.Server{{
				Suffrage: raft.Voter, ID: raft.ServerID(o.SelfID), Address: raft.ServerAddress(o.SelfID),
			}}})
			if err := fut.Error(); err != nil && !errors.Is(err, raft.ErrCantBootstrap) {
				return nil, err
			}
		}
	}
	return s, nil
}

type stdLogger struct{ l Logger }

func (s *stdLogger) Printf(f string, v ...any) { s.l.Printf(f, v...) }
func (s *stdLogger) Print(v ...any)            { s.l.Printf("%s", fmt.Sprint(v...)) }
func (s *stdLogger) Println(v ...any)          { s.l.Printf("%s", fmt.Sprintln(v...)) }

type logWriter struct{ l Logger }

func (w *logWriter) Write(p []byte) (int, error) {
	w.l.Printf("%s", string(p))
	return len(p), nil
}

func (s *Store) Close() error {
	if err := s.raft.Shutdown().Error(); err != nil {
		return err
	}
	return s.trans.Close()
}

func (s *Store) IsLeader() bool { return s.raft.State() == raft.Leader }

func (s *Store) LeaderID() string { return string(s.raft.Leader()) }

// LeaderCh fires with true/false whenever this node becomes/stops being leader.
func (s *Store) LeaderCh() <-chan bool { return s.raft.LeaderCh() }

func (s *Store) WaitForLeader(ctx context.Context) (string, error) {
	t := time.NewTicker(300 * time.Millisecond)
	defer t.Stop()
	for {
		if id := s.LeaderID(); id != "" && id != "" {
			return id, nil
		}
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case <-t.C:
		}
	}
}

func (s *Store) AddVoter(id string) error {
	f := s.raft.AddVoter(raft.ServerID(id), raft.ServerAddress(id), 0, 10*time.Second)
	return f.Error()
}

func (s *Store) RemoveVoter(id string) error {
	f := s.raft.RemoveServer(raft.ServerID(id), 0, 10*time.Second)
	return f.Error()
}

func (s *Store) Voters() []string {
	cfg := s.raft.GetConfiguration()
	if err := cfg.Error(); err != nil {
		return nil
	}
	var out []string
	for _, srv := range cfg.Configuration().Servers {
		out = append(out, string(srv.ID))
	}
	return out
}

func (s *Store) Put(key string, val []byte) error {
	b, _ := json.Marshal(Cmd{Op: "put", Key: key, Value: val})
	f := s.raft.Apply(b, 10*time.Second)
	return f.Error()
}

func (s *Store) Delete(key string) error {
	b, _ := json.Marshal(Cmd{Op: "del", Key: key})
	f := s.raft.Apply(b, 10*time.Second)
	return f.Error()
}

func (s *Store) Get(key string) ([]byte, bool) {
	s.fsm.mu.RLock()
	defer s.fsm.mu.RUnlock()
	v, ok := s.fsm.kv[key]
	return v, ok
}

func (s *Store) GetPrefix(prefix string) map[string][]byte {
	s.fsm.mu.RLock()
	defer s.fsm.mu.RUnlock()
	out := map[string][]byte{}
	for k, v := range s.fsm.kv {
		if len(k) >= len(prefix) && k[:len(prefix)] == prefix {
			out[k] = v
		}
	}
	return out
}

// TryPut runs fn against the current value and writes the result, all
// replicated. fn may return an error to abort.
func (s *Store) TryPut(key string, fn func(cur []byte) ([]byte, error)) error {
	cur, _ := s.Get(key)
	next, err := fn(cur)
	if err != nil {
		return err
	}
	return s.Put(key, next)
}

// Recover forces the raft configuration back to a single voter (this node).
// Last resort for when a bad voter set destroyed quorum; run on the node
// holding the most up-to-date state, then restart the agent.
func Recover(dir, selfID string) error {
	logStore, err := raftboltdb.NewBoltStore(filepath.Join(dir, "raft-log.db"))
	if err != nil {
		return err
	}
	defer logStore.Close()
	stable, err := raftboltdb.NewBoltStore(filepath.Join(dir, "raft-stable.db"))
	if err != nil {
		return err
	}
	defer stable.Close()
	snaps, err := raft.NewFileSnapshotStore(dir, 2, os.Stderr)
	if err != nil {
		return err
	}
	conf := raft.Configuration{Servers: []raft.Server{{
		Suffrage: raft.Voter, ID: raft.ServerID(selfID), Address: raft.ServerAddress(selfID),
	}}}
	rcfg := raft.DefaultConfig()
	rcfg.LocalID = raft.ServerID(selfID)
	// RecoverCluster only uses the transport for legacy peer encoding; a
	// dummy that can never dial is enough.
	trans := raft.NewNetworkTransportWithConfig(&raft.NetworkTransportConfig{
		Stream: dummyStream{self: selfID}, MaxPool: 1, Timeout: time.Second,
	})
	defer trans.Close()
	return raft.RecoverCluster(rcfg,
		&FSM{kv: map[string][]byte{}}, logStore, stable, snaps, trans, conf)
}

// dummyStream is a raft stream layer that can never carry traffic. It exists
// only so offline tools (like Recover) can build a transport handle.
type dummyStream struct{ self string }

func (d dummyStream) Accept() (net.Conn, error) { return nil, net.ErrClosed }
func (d dummyStream) Close() error              { return nil }
func (d dummyStream) Addr() net.Addr            { return weaveAddr(d.self) }
func (d dummyStream) Dial(addr raft.ServerAddress, timeout time.Duration) (net.Conn, error) {
	return nil, fmt.Errorf("offline transport")
}
