// Package peer owns node-to-node transport: path selection (LAN/direct/relay),
// mutual TLS, and stream multiplexing.
//
// Every peer connection is: underlying conn (TCP or relay WebSocket) -> TLS
// with the cluster CA -> yamux session. Each yamux stream starts with one byte
// selecting either the internal HTTP API ('H') or a raw TCP tunnel ('T').
// Tunnels are allowlisted so a cluster member cannot reach arbitrary local
// services, only the ones Weave itself exposes (internal API, llama.cpp RPC).
package peer

import (
	"bufio"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/hashicorp/yamux"

	"github.com/parithosh-varma/weave/internal/identity"
	"github.com/parithosh-varma/weave/internal/relay"
)

type Config struct {
	SelfID      string
	Ident       *identity.Identity
	CAPEM       []byte
	Listen      string // direct peer TCP listen address, e.g. ":8790"
	RelayURL    string
	ClusterID   string
	RelayAuth   string
	Internal    http.Handler
	AllowTunnel func(addr string) bool
	Revoked     func(id string) bool
	Logf        func(string, ...any)
	OnPeer      func(id string, connected bool)
}

type Manager struct {
	cfg     Config
	mu      sync.Mutex
	peers   map[string]*Peer
	addrs   map[string][]string
	sf      map[string]*sync.WaitGroup
	bw      map[string]float64
	ln      net.Listener
	httpLn  *chanListener
	raftLn  *chanListener
	closed  chan struct{}
	closeOn sync.Once
}

type Peer struct {
	ID    string
	mgr   *Manager
	mu    sync.Mutex
	sess  *yamux.Session
	base  net.Conn
	path  string
	inits bool
	since time.Time
}

func New(cfg Config) *Manager {
	if cfg.Logf == nil {
		cfg.Logf = func(string, ...any) {}
	}
	return &Manager{
		cfg:    cfg,
		peers:  map[string]*Peer{},
		addrs:  map[string][]string{},
		sf:     map[string]*sync.WaitGroup{},
		bw:     map[string]float64{},
		closed: make(chan struct{}),
	}
}

func muxConfig() *yamux.Config {
	c := yamux.DefaultConfig()
	c.EnableKeepAlive = true
	c.KeepAliveInterval = 10 * time.Second
	c.ConnectionWriteTimeout = 25 * time.Second
	c.StreamOpenTimeout = 30 * time.Second
	c.MaxStreamWindowSize = 4 << 20
	c.LogOutput = io.Discard
	return c
}

// Start begins accepting direct peer connections and serving the internal API
// over multiplexed streams.
func (m *Manager) Start(ctx context.Context) error {
	m.httpLn = newChanListener()
	go func() {
		srv := &http.Server{Handler: m.cfg.Internal, ReadHeaderTimeout: 15 * time.Second}
		_ = srv.Serve(m.httpLn)
	}()
	m.raftLn = newChanListener()
	if m.cfg.Listen != "" {
		ln, err := net.Listen("tcp", m.cfg.Listen)
		if err != nil {
			return fmt.Errorf("peer listener %s: %w", m.cfg.Listen, err)
		}
		m.ln = ln
		go m.acceptLoop(ln)
	}
	if m.cfg.RelayURL != "" {
		go m.relayListener(ctx)
	}
	go func() {
		<-ctx.Done()
		m.Close()
	}()
	return nil
}

func (m *Manager) ListenAddr() string {
	if m.ln == nil {
		return ""
	}
	return m.ln.Addr().String()
}

// RaftListener exposes raw raft streams ('R' kind) to the raft transport.
func (m *Manager) RaftListener() net.Listener { return m.raftLn }

func (m *Manager) revoked(id string) bool {
	return m.cfg.Revoked != nil && m.cfg.Revoked(id)
}

func (m *Manager) Close() {
	m.closeOn.Do(func() {
		close(m.closed)
		if m.ln != nil {
			_ = m.ln.Close()
		}
		if m.httpLn != nil {
			m.httpLn.Close()
		}
		if m.raftLn != nil {
			m.raftLn.Close()
		}
		m.mu.Lock()
		for _, p := range m.peers {
			p.close()
		}
		m.mu.Unlock()
	})
}

func (m *Manager) SetAddrs(peerID string, addrs []string) {
	m.mu.Lock()
	m.addrs[peerID] = addrs
	m.mu.Unlock()
}

// SetBandwidthCap throttles all peer links to mbps (0 clears). Used by the
// benchmark suite to simulate a bad link and by owners on metered networks.
func (m *Manager) SetBandwidthCap(peerID string, mbps float64) {
	m.mu.Lock()
	m.bw[peerID] = mbps
	m.mu.Unlock()
}

func (m *Manager) capFor(peerID string) float64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.bw[peerID]
}

func (m *Manager) tlsClient(peerID string) *tls.Config {
	pool := x509.NewCertPool()
	pool.AppendCertsFromPEM(m.cfg.CAPEM)
	cert, err := tls.X509KeyPair(m.cfg.Ident.CertPEM, m.cfg.Ident.KeyPEM)
	if err != nil {
		m.cfg.Logf("peer: node certificate not ready: %v", err)
	}
	return &tls.Config{
		Certificates:       []tls.Certificate{cert},
		InsecureSkipVerify: true, // verification is done below against the cluster CA + pinned CN
		MinVersion:         tls.VersionTLS13,
		NextProtos:         []string{"weave/1"},
		VerifyPeerCertificate: func(raw [][]byte, _ [][]*x509.Certificate) error {
			if len(raw) == 0 {
				return errors.New("peer presented no certificate")
			}
			cert, err := x509.ParseCertificate(raw[0])
			if err != nil {
				return err
			}
			opts := x509.VerifyOptions{Roots: pool, KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}
			if _, err := cert.Verify(opts); err != nil {
				return fmt.Errorf("peer certificate is not from this cluster: %w", err)
			}
			if cert.Subject.CommonName != peerID {
				return fmt.Errorf("peer identity mismatch: certificate says %q, expected %q", cert.Subject.CommonName, peerID)
			}
			return nil
		},
	}
}

func (m *Manager) tlsServer() *tls.Config {
	pool := x509.NewCertPool()
	pool.AppendCertsFromPEM(m.cfg.CAPEM)
	cert, _ := tls.X509KeyPair(m.cfg.Ident.CertPEM, m.cfg.Ident.KeyPEM)
	return &tls.Config{
		Certificates: []tls.Certificate{cert},
		ClientAuth:   tls.RequireAndVerifyClientCert,
		ClientCAs:    pool,
		MinVersion:   tls.VersionTLS13,
		NextProtos:   []string{"weave/1"},
	}
}

func (m *Manager) acceptLoop(ln net.Listener) {
	for {
		c, err := ln.Accept()
		if err != nil {
			return
		}
		go m.handleInbound(c)
	}
}

func (m *Manager) handleInbound(raw net.Conn) {
	_ = raw.SetDeadline(time.Now().Add(15 * time.Second))
	tc := tls.Server(raw, m.tlsServer())
	if err := tc.Handshake(); err != nil {
		raw.Close()
		return
	}
	_ = tc.SetDeadline(time.Time{})
	st := tc.ConnectionState()
	if len(st.PeerCertificates) == 0 {
		tc.Close()
		return
	}
	peerID := st.PeerCertificates[0].Subject.CommonName
	if peerID == "" || peerID == m.cfg.SelfID {
		tc.Close()
		return
	}
	if m.revoked(peerID) {
		tc.Close()
		return
	}
	sess, err := yamux.Server(tc, muxConfig())
	if err != nil {
		tc.Close()
		return
	}
	p, isNew := m.register(peerID, sess, tc, "direct", false)
	if !isNew {
		return
	}
	go m.serve(peerID, sess, p)
}

func (m *Manager) register(peerID string, sess *yamux.Session, base net.Conn, path string, initiated bool) (*Peer, bool) {
	m.mu.Lock()
	old := m.peers[peerID]
	if old != nil && old.alive() {
		// Both sides may dial at once. Keep the session initiated by the
		// lexicographically smaller node ID, decided identically on both ends.
		preferNew := (m.cfg.SelfID < peerID) == initiated
		if !preferNew {
			m.mu.Unlock()
			sess.Close()
			base.Close()
			return old, false
		}
		old.close()
	}
	p := &Peer{ID: peerID, mgr: m, sess: sess, base: base, path: path, inits: initiated, since: time.Now()}
	m.peers[peerID] = p
	m.mu.Unlock()
	m.cfg.Logf("peer %s connected via %s", peerID, path)
	if m.cfg.OnPeer != nil {
		m.cfg.OnPeer(peerID, true)
	}
	return p, true
}

func (m *Manager) serve(peerID string, sess *yamux.Session, p *Peer) {
	for {
		s, err := sess.AcceptStream()
		if err != nil {
			m.mu.Lock()
			if cur := m.peers[peerID]; cur == p {
				delete(m.peers, peerID)
			}
			m.mu.Unlock()
			sess.Close()
			if m.cfg.OnPeer != nil {
				m.cfg.OnPeer(peerID, false)
			}
			m.cfg.Logf("peer %s disconnected", peerID)
			return
		}
		go m.handleStream(peerID, s)
	}
}

func (m *Manager) handleStream(peerID string, s net.Conn) {
	br := bufio.NewReader(s)
	kind, err := br.ReadByte()
	if err != nil {
		s.Close()
		return
	}
	switch kind {
	case 'H':
		select {
		case m.httpLn.ch <- &prefixedConn{Conn: s, r: br}:
		case <-m.closed:
			s.Close()
		}
	case 'R':
		// raft transport stream
		select {
		case m.raftLn.ch <- &prefixedConn{Conn: s, r: br}:
		case <-m.closed:
			s.Close()
		}
	case 'B':
		// Bandwidth probe: 4-byte big-endian length, then that many
		// bytes to discard, then one ack byte back.
		go func() {
			defer s.Close()
			var hdr [4]byte
			if _, err := io.ReadFull(br, hdr[:]); err != nil {
				return
			}
			n := int(hdr[0])<<24 | int(hdr[1])<<16 | int(hdr[2])<<8 | int(hdr[3])
			if n < 0 || n > 64<<20 {
				return
			}
			if _, err := io.CopyN(io.Discard, br, int64(n)); err != nil {
				return
			}
			_, _ = s.Write([]byte{0})
		}()
		return
	case 'T':
		line, err := br.ReadString('\n')
		if err != nil {
			s.Close()
			return
		}
		addr := strings.TrimSpace(line)
		if m.cfg.AllowTunnel == nil || !m.cfg.AllowTunnel(addr) {
			_, _ = s.Write([]byte("ERR target not allowed\n"))
			s.Close()
			return
		}
		up, err := net.DialTimeout("tcp", addr, 5*time.Second)
		if err != nil {
			_, _ = s.Write([]byte("ERR " + err.Error() + "\n"))
			s.Close()
			return
		}
		if _, err := s.Write([]byte("OK\n")); err != nil {
			up.Close()
			s.Close()
			return
		}
		go func() {
			_, _ = io.Copy(up, br)
			if tc, ok := up.(*net.TCPConn); ok {
				_ = tc.CloseWrite()
			} else {
				up.Close()
			}
		}()
		_, _ = io.Copy(s, up)
		s.Close()
		up.Close()
	default:
		s.Close()
	}
}

// ---- outbound ----

func (p *Peer) alive() bool {
	return p != nil && p.sess != nil && !p.sess.IsClosed()
}

func (p *Peer) close() {
	if p.base != nil {
		_ = p.base.Close()
	}
	if p.sess != nil {
		_ = p.sess.Close()
	}
}

func (p *Peer) Path() string {
	if p == nil {
		return ""
	}
	return p.path
}

func (p *Peer) Since() time.Time { return p.since }

func (m *Manager) Get(peerID string) *Peer {
	m.mu.Lock()
	defer m.mu.Unlock()
	p := m.peers[peerID]
	if p == nil || !p.alive() {
		return nil
	}
	return p
}

// Ensure establishes (or returns) a session to peerID.
func (m *Manager) Ensure(ctx context.Context, peerID string) (*Peer, error) {
	if p := m.Get(peerID); p != nil {
		return p, nil
	}
	// Coalesce concurrent dials to the same peer.
	m.mu.Lock()
	if wg, ok := m.sf[peerID]; ok {
		m.mu.Unlock()
		done := make(chan struct{})
		go func() { wg.Wait(); close(done) }()
		select {
		case <-done:
			if p := m.Get(peerID); p != nil {
				return p, nil
			}
			return nil, fmt.Errorf("could not connect to node %s", peerID)
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	wg := &sync.WaitGroup{}
	wg.Add(1)
	m.sf[peerID] = wg
	addrs := append([]string(nil), m.addrs[peerID]...)
	m.mu.Unlock()
	defer func() {
		m.mu.Lock()
		delete(m.sf, peerID)
		m.mu.Unlock()
		wg.Done()
	}()

	var lastErr error
	for _, addr := range addrs {
		p, err := m.dialDirect(ctx, peerID, addr)
		if err == nil {
			return p, nil
		}
		lastErr = err
	}
	if m.cfg.RelayURL != "" {
		p, err := m.dialRelay(ctx, peerID)
		if err == nil {
			return p, nil
		}
		m.cfg.Logf("peer %s via relay: %v", peerID, err)
		lastErr = err
	}
	if lastErr == nil {
		lastErr = errors.New("no address known")
	}
	return nil, fmt.Errorf("cannot reach node %s (%v)", peerID, lastErr)
}

func (m *Manager) dialDirect(ctx context.Context, peerID, addr string) (*Peer, error) {
	d := net.Dialer{Timeout: 4 * time.Second}
	raw, err := d.DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, err
	}
	if cap := m.capFor(peerID); cap > 0 {
		raw = newThrottle(raw, cap)
	}
	tc := tls.Client(raw, m.tlsClient(peerID))
	// A reachable-but-wrong host (e.g. a private IP that exists on the
	// dialer's own network) must not wedge us: cap the handshake.
	hctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := tc.HandshakeContext(hctx); err != nil {
		raw.Close()
		return nil, err
	}
	sess, err := yamux.Client(tc, muxConfig())
	if err != nil {
		tc.Close()
		return nil, err
	}
	p, isNew := m.register(peerID, sess, tc, "direct", true)
	if !isNew {
		return p, nil
	}
	go m.serve(peerID, sess, p)
	return p, nil
}

func (m *Manager) dialRelay(ctx context.Context, peerID string) (*Peer, error) {
	raw, gotPeer, initiator, err := relay.Pair(ctx, relay.DialConfig{
		RelayURL: m.cfg.RelayURL, ClusterID: m.cfg.ClusterID, NodeID: m.cfg.SelfID,
		Auth: m.cfg.RelayAuth, Want: peerID,
	})
	if err != nil {
		return nil, err
	}
	if gotPeer != peerID {
		raw.Close()
		return nil, fmt.Errorf("relay paired with unexpected node %s", gotPeer)
	}
	if cap := m.capFor(peerID); cap > 0 {
		raw = newThrottle(raw, cap)
	}
	sess, tc, err := m.handshake(raw, peerID, initiator)
	if err != nil {
		raw.Close()
		return nil, err
	}
	p, isNew := m.register(peerID, sess, tc, "relay", initiator)
	if !isNew {
		return p, nil
	}
	go m.serve(peerID, sess, p)
	return p, nil
}

// handshake wraps a raw connection in TLS + yamux. The initiator is always
// the TLS client, which both sides learn from the relay's pairing message.
func (m *Manager) handshake(raw net.Conn, peerID string, initiator bool) (*yamux.Session, *tls.Conn, error) {
	var tc *tls.Conn
	if initiator {
		tc = tls.Client(raw, m.tlsClient(peerID))
	} else {
		tc = tls.Server(raw, m.tlsServer())
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := tc.HandshakeContext(ctx); err != nil {
		return nil, nil, fmt.Errorf("relay TLS handshake failed: %w", err)
	}
	var sess *yamux.Session
	var err error
	if initiator {
		sess, err = yamux.Client(tc, muxConfig())
	} else {
		sess, err = yamux.Server(tc, muxConfig())
	}
	if err != nil {
		tc.Close()
		return nil, nil, err
	}
	return sess, tc, nil
}

// relayListener keeps one waiting connection parked on the relay so peers can
// reach this node without any inbound connectivity. Ephemeral nodes rely on
// this exclusively.
func (m *Manager) relayListener(ctx context.Context) {
	backoff := time.Second
	for ctx.Err() == nil {
		conn, peerID, initiator, err := relay.Pair(ctx, relay.DialConfig{
			RelayURL: m.cfg.RelayURL, ClusterID: m.cfg.ClusterID, NodeID: m.cfg.SelfID,
			Auth: m.cfg.RelayAuth, Want: "",
		})
		if err != nil {
			select {
			case <-ctx.Done():
				return
			case <-time.After(backoff):
			}
			if backoff < 15*time.Second {
				backoff *= 2
			}
			continue
		}
		backoff = time.Second
		if cap := m.capFor(peerID); cap > 0 {
			conn = newThrottle(conn, cap)
		}
		sess, tc, err := m.handshake(conn, peerID, initiator)
		if err != nil {
			m.cfg.Logf("peer %s via relay: handshake failed: %v", peerID, err)
			conn.Close()
			continue
		}
		if p, isNew := m.register(peerID, sess, tc, "relay", initiator); isNew {
			go m.serve(peerID, sess, p)
		}
	}
}

// ---- per-peer operations ----

func (p *Peer) openStream(kind byte) (net.Conn, error) {
	p.mu.Lock()
	sess := p.sess
	p.mu.Unlock()
	if sess == nil || sess.IsClosed() {
		return nil, errors.New("peer session is closed")
	}
	s, err := sess.OpenStream()
	if err != nil {
		return nil, err
	}
	if _, err := s.Write([]byte{kind}); err != nil {
		s.Close()
		return nil, err
	}
	return s, nil
}

// HTTPClient returns a client whose requests are multiplexed to the peer's
// internal API. The addr argument is deliberately ignored.
func (p *Peer) HTTPClient() *http.Client {
	return p.httpClient(30 * time.Second)
}

// BlobClient is an HTTP client for multi-hundred-MB blob transfers over
// slow relay links (a 500MB GGUF at 10 Mbps takes ~7 minutes).
func (p *Peer) BlobClient() *http.Client {
	return p.httpClient(30 * time.Minute)
}

func (p *Peer) httpClient(timeout time.Duration) *http.Client {
	tr := &http.Transport{
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			return p.openStream('H')
		},
		MaxIdleConnsPerHost: 8,
		IdleConnTimeout:     60 * time.Second,
		DisableCompression:  true,
	}
	return &http.Client{Transport: tr, Timeout: timeout}
}

// Tunnel opens a raw TCP stream to a local address on the peer. Used for
// llama.cpp RPC and for streaming blobs without going through the public API.
func (p *Peer) Tunnel(addr string) (net.Conn, error) {
	s, err := p.openStream('T')
	if err != nil {
		return nil, err
	}
	if _, err := s.Write([]byte(addr + "\n")); err != nil {
		s.Close()
		return nil, err
	}
	br := bufio.NewReader(s)
	line, err := br.ReadString('\n')
	if err != nil {
		s.Close()
		return nil, err
	}
	if !strings.HasPrefix(line, "OK") {
		s.Close()
		return nil, fmt.Errorf("peer refused tunnel: %s", strings.TrimSpace(strings.TrimPrefix(line, "ERR ")))
	}
	return &prefixedConn{Conn: s, r: br}, nil
}

// OpenKind opens a stream of the given kind. 'R' is reserved for raft.
func (p *Peer) OpenKind(kind byte) (net.Conn, error) {
	return p.openStream(kind)
}

// Peers returns the IDs of currently connected peers.
func (m *Manager) Peers() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []string
	for id, p := range m.peers {
		if p.alive() {
			out = append(out, id)
		}
	}
	return out
}

// Ping measures round-trip time over the multiplexed session.
func (p *Peer) Ping() (time.Duration, error) {
	p.mu.Lock()
	sess := p.sess
	p.mu.Unlock()
	if sess == nil || sess.IsClosed() {
		return 0, errors.New("peer session is closed")
	}
	return sess.Ping()
}

// MeasureBW sends n bytes to the peer's discard sink and returns Mbps.
func (p *Peer) MeasureBW(n int) (float64, error) {
	if n <= 0 || n > 64<<20 {
		return 0, fmt.Errorf("bad probe size")
	}
	s, err := p.openStream('B')
	if err != nil {
		return 0, err
	}
	defer s.Close()
	var hdr [4]byte
	hdr[0], hdr[1], hdr[2], hdr[3] = byte(n>>24), byte(n>>16), byte(n>>8), byte(n)
	if _, err := s.Write(hdr[:]); err != nil {
		return 0, err
	}
	buf := make([]byte, 32<<10)
	start := time.Now()
	left := n
	for left > 0 {
		k := len(buf)
		if k > left {
			k = left
		}
		if _, err := s.Write(buf[:k]); err != nil {
			return 0, err
		}
		left -= k
	}
	// Wait for the peer's ack byte.
	ack := make([]byte, 1)
	_ = s.SetReadDeadline(time.Now().Add(30 * time.Second))
	if _, err := s.Read(ack); err != nil {
		return 0, err
	}
	secs := time.Since(start).Seconds()
	if secs <= 0 {
		return 0, fmt.Errorf("clock skew")
	}
	return float64(n) * 8 / secs / 1e6, nil
}

// ---- plumbing ----

type prefixedConn struct {
	net.Conn
	r io.Reader
}

func (c *prefixedConn) Read(p []byte) (int, error) { return c.r.Read(p) }

type chanListener struct {
	ch     chan net.Conn
	closed chan struct{}
	once   sync.Once
}

func newChanListener() *chanListener {
	return &chanListener{ch: make(chan net.Conn), closed: make(chan struct{})}
}

func (l *chanListener) Accept() (net.Conn, error) {
	select {
	case c := <-l.ch:
		return c, nil
	case <-l.closed:
		return nil, net.ErrClosed
	}
}
func (l *chanListener) Close() error {
	l.once.Do(func() { close(l.closed) })
	return nil
}
func (l *chanListener) Addr() net.Addr { return &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 0} }
