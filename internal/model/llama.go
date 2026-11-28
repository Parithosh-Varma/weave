package model

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"syscall"
	"time"
)

// Manager runs llama.cpp processes on this node.
type Manager struct {
	LlamaDir string // .../llama/current with llama-server + ggml-rpc-server
	WorkDir  string

	mu    sync.Mutex
	procs map[string]*Proc
}

type Proc struct {
	ID     string
	Kind   string // rpc|main|replica
	Cmd    *exec.Cmd
	Port   int
	Cancel context.CancelFunc
	logMu  sync.Mutex
	log    []string
}

func NewManager(llamaDir, workDir string) *Manager {
	_ = os.MkdirAll(workDir, 0o700)
	return &Manager{LlamaDir: llamaDir, WorkDir: workDir, procs: map[string]*Proc{}}
}

func (m *Manager) Bin(name string) string { return filepath.Join(m.LlamaDir, name) }

// BuildPin returns the llama.cpp commit this node runs with.
func (m *Manager) BuildPin() string {
	b, err := os.ReadFile(filepath.Join(m.LlamaDir, "COMMIT"))
	if err != nil {
		// fall back to asking the binary
		out, err := exec.Command(m.Bin("llama-server"), "--version").Output()
		if err != nil {
			return "unknown"
		}
		return strings.TrimSpace(strings.Split(string(out), "\n")[0])
	}
	return strings.TrimSpace(string(b))
}

func (m *Manager) StartRPC(ctx context.Context, id string, port int, threads int) (*Proc, error) {
	args := []string{"--host", "127.0.0.1", "--port", fmt.Sprint(port), "--device", "CPU", "-t", fmt.Sprint(max(threads, 1))}
	return m.start(ctx, id, "rpc", m.Bin("ggml-rpc-server"), args)
}

// StartServer runs llama-server for a full model. rpcBackends lists
// host:port endpoints (usually 127.0.0.1 loopback forwards).
func (m *Manager) StartServer(ctx context.Context, id, gguf string, port, ctxLen int, rpcBackends []string, tensorSplit string, threads int) (*Proc, error) {
	args := []string{"-m", gguf, "--host", "127.0.0.1", "--port", fmt.Sprint(port),
		"-c", fmt.Sprint(ctxLen), "-t", fmt.Sprint(max(threads, 1))}
	for _, b := range rpcBackends {
		args = append(args, "--rpc", b)
	}
	if tensorSplit != "" {
		args = append(args, "--tensor-split", tensorSplit)
	}
	return m.start(ctx, id, "main", m.Bin("llama-server"), args)
}

func (m *Manager) start(ctx context.Context, id, kind, bin string, args []string) (*Proc, error) {
	m.mu.Lock()
	if old, ok := m.procs[id]; ok {
		m.mu.Unlock()
		old.Stop()
		m.mu.Lock()
	}
	// Reap orphans from a previous agent incarnation (same machine, dead
	// agent): the pidfile survives restarts, the in-memory map does not.
	m.killPidfile(id)
	ctx, cancel := context.WithCancel(ctx)
	cmd := exec.CommandContext(ctx, bin, args...)
	cmd.Dir = m.WorkDir
	stdout, _ := cmd.StdoutPipe()
	stderr, _ := cmd.StderrPipe()
	if err := cmd.Start(); err != nil {
		cancel()
		m.mu.Unlock()
		return nil, fmt.Errorf("start %s: %w", bin, err)
	}
	p := &Proc{ID: id, Kind: kind, Cmd: cmd, Cancel: cancel}
	m.procs[id] = p
	m.mu.Unlock()
	_ = os.WriteFile(m.pidfile(id), []byte(fmt.Sprint(cmd.Process.Pid)), 0o600)
	go p.drain(stdout)
	go p.drain(stderr)
	go func() {
		_ = cmd.Wait()
	}()
	// Wait for the port to answer.
	if kind != "rpc" {
		if err := WaitReady("http://127.0.0.1:"+portOf(args)+"/health", 90*time.Second); err != nil {
			logs := strings.Join(p.Tail(20), "\n")
			p.Stop()
			return nil, fmt.Errorf("llama-server did not become ready: %w\nlog tail:\n%s", err, logs)
		}
	} else {
		time.Sleep(1500 * time.Millisecond)
		if cmd.ProcessState != nil && cmd.ProcessState.Exited() {
			return nil, fmt.Errorf("ggml-rpc-server exited immediately:\n%s", strings.Join(p.Tail(20), "\n"))
		}
	}
	return p, nil
}

func portOf(args []string) string {
	for i, a := range args {
		if a == "--port" && i+1 < len(args) {
			return args[i+1]
		}
	}
	return "8080"
}

func (p *Proc) drain(r io.Reader) {
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 64*1024), 1024*1024)
	for sc.Scan() {
		p.logMu.Lock()
		p.log = append(p.log, sc.Text())
		if len(p.log) > 500 {
			p.log = p.log[len(p.log)-500:]
		}
		p.logMu.Unlock()
	}
}

func (p *Proc) Tail(n int) []string {
	p.logMu.Lock()
	defer p.logMu.Unlock()
	if len(p.log) <= n {
		return append([]string(nil), p.log...)
	}
	return append([]string(nil), p.log[len(p.log)-n:]...)
}

func (p *Proc) Stop() {
	p.Cancel()
	done := make(chan struct{})
	go func() { _ = p.Cmd.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(8 * time.Second):
		_ = p.Cmd.Process.Kill()
	}
}

func (m *Manager) pidfile(id string) string {
	return filepath.Join(m.WorkDir, "proc_"+sanitize(id)+".pid")
}

// killPidfile reaps a same-machine orphan from a previous agent incarnation.
func (m *Manager) killPidfile(id string) {
	b, err := os.ReadFile(m.pidfile(id))
	if err != nil {
		return
	}
	var pid int
	if _, err := fmt.Sscanf(strings.TrimSpace(string(b)), "%d", &pid); err != nil || pid <= 0 {
		return
	}
	if proc, err := os.FindProcess(pid); err == nil {
		_ = proc.Kill()
	}
	_ = os.Remove(m.pidfile(id))
	time.Sleep(500 * time.Millisecond)
}

func sanitize(s string) string {
	var b strings.Builder
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' {
			b.WriteRune(r)
		} else {
			b.WriteByte('_')
		}
	}
	return b.String()
}

func (m *Manager) Stop(id string) {
	m.mu.Lock()
	p := m.procs[id]
	delete(m.procs, id)
	m.mu.Unlock()
	if p != nil {
		p.Stop()
	}
	// Also reap same-machine orphans the in-memory map forgot (agent restart).
	m.killPidfile(id)
}

func (m *Manager) Get(id string) *Proc {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.procs[id]
}

// Alive reports whether the process is still running. A crashed process
// stays in the map until reaped, so presence alone is not enough.
func (p *Proc) Alive() bool {
	if p == nil || p.Cmd == nil || p.Cmd.Process == nil {
		return false
	}
	if p.Cmd.ProcessState != nil && p.Cmd.ProcessState.Exited() {
		return false
	}
	if runtime.GOOS == "windows" {
		return true // no signal-0 probe there; reaped exits caught above
	}
	// Signal 0: succeeds iff the process exists and we may signal it.
	return p.Cmd.Process.Signal(syscall.Signal(0)) == nil
}

// WaitReady polls url until 200 or timeout.
func WaitReady(url string, timeout time.Duration) error {
	dead := time.Now().Add(timeout)
	var last error
	for time.Now().Before(dead) {
		resp, err := http.Get(url)
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode == 200 {
				return nil
			}
			last = fmt.Errorf("HTTP %d", resp.StatusCode)
		} else {
			last = err
		}
		time.Sleep(500 * time.Millisecond)
	}
	return last
}

// Proxy returns a reverse proxy to target that streams SSE correctly.
func Proxy(target string) (*httputil.ReverseProxy, error) {
	u, err := url.Parse(target)
	if err != nil {
		return nil, err
	}
	rp := httputil.NewSingleHostReverseProxy(u)
	rp.FlushInterval = -1 // stream immediately
	orig := rp.ErrorHandler
	rp.ErrorHandler = func(w http.ResponseWriter, r *http.Request, err error) {
		if orig != nil {
			// default writes 502; keep it human-readable
		}
		http.Error(w, "model backend is unreachable: "+err.Error()+". The serving node may have left; check `weave models`.", http.StatusBadGateway)
	}
	return rp, nil
}

// Forwarder exposes a remote TCP endpoint (reachable only via a peer tunnel)
// as a local 127.0.0.1 port. Used by the head to give llama-server plain
// --rpc host:port endpoints regardless of path (direct or relay).
type Forwarder struct {
	ln   net.Listener
	done chan struct{}
	Logf func(string, ...any)
}

// Forward dials open() for every inbound connection and splices the streams.
func Forward(open func() (net.Conn, error)) (*Forwarder, int, error) {
	return ForwardLog(open, nil)
}

func ForwardLog(open func() (net.Conn, error), logf func(string, ...any)) (*Forwarder, int, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, 0, err
	}
	f := &Forwarder{ln: ln, done: make(chan struct{}), Logf: logf}
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func(down net.Conn) {
				up, err := open()
				if err != nil {
					if f.Logf != nil {
						f.Logf("tunnel open failed: %v", err)
					}
					down.Close()
					return
				}
				go func() { _, _ = io.Copy(up, down); up.Close() }()
				_, _ = io.Copy(down, up)
				down.Close()
			}(c)
		}
	}()
	return f, ln.Addr().(*net.TCPAddr).Port, nil
}

func (f *Forwarder) Close() {
	select {
	case <-f.done:
	default:
		close(f.done)
	}
	_ = f.ln.Close()
}

func max(a, b int) int {
	if a > b {
		return a
	}
	return b
}
