// Package relay implements Weave's third connectivity tier: a rendezvous and
// forwarding relay for nodes that cannot accept inbound connections.
//
// Wire protocol (v1), shared by the Go reference relay and the Cloudflare
// Worker in relay/:
//
//	GET /v1/ws?cluster=<id>&node=<id>&auth=<hash>&want=<peer>&role=<node|proxy>
//
// The relay sends a text JSON hello, then pairs the connection with a waiting
// peer (if want is set) and sends {"t":"paired"}. After that, binary frames are
// forwarded verbatim to the paired peer. All multiplexing, TLS and identity
// verification happen end-to-end between nodes; the relay is a dumb pipe.
//
// A head may also register role=proxy. The relay then forwards ordinary HTTPS
// requests for /c/<cluster>/... to it, which is how the dashboard and remote
// enrollment work from networks that cannot reach the head directly.
package relay

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

const (
	RoleNode  = "node"
	RoleProxy = "proxy"
)

type ctrl struct {
	T      string            `json:"t"`
	Peer   string            `json:"peer,omitempty"`
	Nodes  []string          `json:"nodes,omitempty"`
	Error  string            `json:"error,omitempty"`
	ID     string            `json:"id,omitempty"`
	Method string            `json:"method,omitempty"`
	Path   string            `json:"path,omitempty"`
	Header map[string]string `json:"header,omitempty"`
	Body   string            `json:"body,omitempty"`
	Status int               `json:"status,omitempty"`
	// Initiator tells the two paired sides which one should act as TLS client.
	Initiator bool `json:"initiator,omitempty"`
}

func wsURL(base, cluster, node, auth, want, role string) string {
	base = strings.TrimRight(base, "/")
	base = strings.Replace(base, "https://", "wss://", 1)
	base = strings.Replace(base, "http://", "ws://", 1)
	if !strings.HasPrefix(base, "ws") {
		base = "wss://" + base
	}
	return fmt.Sprintf("%s/v1/ws?cluster=%s&node=%s&auth=%s&want=%s&role=%s",
		base, urlEscape(cluster), urlEscape(node), urlEscape(auth), urlEscape(want), role)
}

func urlEscape(s string) string {
	r := strings.NewReplacer("%", "%25", "&", "%26", "=", "%3D", "+", "%2B", "#", "%23", "?", "%3F", " ", "%20", "/", "%2F")
	return r.Replace(s)
}

// PublicURL builds the externally reachable URL for a cluster path.
func PublicURL(base, cluster, path string) string {
	base = strings.TrimRight(base, "/")
	return fmt.Sprintf("%s/c/%s%s", base, urlEscape(cluster), path)
}

type DialConfig struct {
	RelayURL  string
	ClusterID string
	NodeID    string
	Auth      string
	Want      string
	Role      string
	Dialer    *websocket.Dialer
}

// Pair connects to the relay and waits until it is paired with a peer.
// It returns a net.Conn carrying raw frames, the peer's node ID, and whether
// this side initiated the pairing (and therefore acts as the TLS client).
func Pair(ctx context.Context, cfg DialConfig) (net.Conn, string, bool, error) {
	if cfg.Role == "" {
		cfg.Role = RoleNode
	}
	d := cfg.Dialer
	if d == nil {
		d = &websocket.Dialer{HandshakeTimeout: 20 * time.Second, Proxy: http.ProxyFromEnvironment}
	}
	hdr := http.Header{}
	hdr.Set("User-Agent", "weave-relay-client/1")
	ws, resp, err := d.DialContext(ctx, wsURL(cfg.RelayURL, cfg.ClusterID, cfg.NodeID, cfg.Auth, cfg.Want, cfg.Role), hdr)
	if err != nil {
		if resp != nil {
			return nil, "", false, fmt.Errorf("relay refused connection (HTTP %d): %w", resp.StatusCode, err)
		}
		return nil, "", false, fmt.Errorf("relay unreachable: %w", err)
	}
	ws.SetReadLimit(64 << 20)

	// Keep the connection alive while waiting to be paired. The relay pings
	// every 25s; each pong extends our read deadline.
	_ = ws.SetReadDeadline(time.Now().Add(5 * time.Minute))
	ws.SetPongHandler(func(string) error {
		return ws.SetReadDeadline(time.Now().Add(5 * time.Minute))
	})

	for {
		_, data, err := ws.ReadMessage()
		if err != nil {
			ws.Close()
			return nil, "", false, fmt.Errorf("relay pairing failed: %w", err)
		}
		var c ctrl
		if err := json.Unmarshal(data, &c); err != nil {
			ws.Close()
			return nil, "", false, errors.New("relay sent a malformed control frame")
		}
		switch c.T {
		case "hello":
			continue
		case "paired":
			_ = ws.SetReadDeadline(time.Time{})
			conn := NewWSConn(ws)
			conn.startPing(25 * time.Second)
			return conn, c.Peer, c.Initiator, nil
		case "error":
			ws.Close()
			return nil, "", false, fmt.Errorf("relay: %s", c.Error)
		}
	}
}

// WSConn adapts a WebSocket to net.Conn with binary message framing.
type WSConn struct {
	c    *websocket.Conn
	rd   io.Reader
	rmu  sync.Mutex
	wmu  sync.Mutex
	addr net.Addr
}

type fakeAddr string

func (f fakeAddr) Network() string { return "relay" }
func (f fakeAddr) String() string  { return string(f) }

func NewWSConn(c *websocket.Conn) *WSConn {
	return &WSConn{c: c, addr: fakeAddr("relay")}
}

func (w *WSConn) Read(p []byte) (int, error) {
	w.rmu.Lock()
	defer w.rmu.Unlock()
	for {
		if w.rd != nil {
			n, err := w.rd.Read(p)
			if err == io.EOF {
				w.rd = nil
				if n > 0 {
					return n, nil
				}
				continue
			}
			return n, err
		}
		t, r, err := w.c.NextReader()
		if err != nil {
			return 0, err
		}
		if t != websocket.BinaryMessage {
			continue
		}
		w.rd = r
	}
}

func (w *WSConn) Write(p []byte) (int, error) {
	w.wmu.Lock()
	defer w.wmu.Unlock()
	if err := w.c.WriteMessage(websocket.BinaryMessage, p); err != nil {
		return 0, err
	}
	return len(p), nil
}

func (w *WSConn) Close() error         { return w.c.Close() }
func (w *WSConn) LocalAddr() net.Addr  { return w.addr }
func (w *WSConn) RemoteAddr() net.Addr { return w.addr }
func (w *WSConn) SetDeadline(t time.Time) error {
	_ = w.c.SetReadDeadline(t)
	return w.c.SetWriteDeadline(t)
}
func (w *WSConn) SetReadDeadline(t time.Time) error  { return w.c.SetReadDeadline(t) }
func (w *WSConn) SetWriteDeadline(t time.Time) error { return w.c.SetWriteDeadline(t) }

func (w *WSConn) startPing(every time.Duration) {
	go func() {
		t := time.NewTicker(every)
		defer t.Stop()
		for range t.C {
			w.wmu.Lock()
			err := w.c.WriteControl(websocket.PingMessage, nil, time.Now().Add(10*time.Second))
			w.wmu.Unlock()
			if err != nil {
				return
			}
		}
	}()
}

// ---- Go reference relay server ----

type Server struct {
	mu       sync.Mutex
	clusters map[string]*cluster
	upgrader websocket.Upgrader
	Logf     func(string, ...any)
}

type cluster struct {
	nodes   map[string]*nodeConn
	waiting []*nodeConn
	proxy   *nodeConn
	httpMu  sync.Mutex
	pending map[string]chan ctrl
	nextID  int
}

type frame struct {
	text bool
	data []byte
}

type nodeConn struct {
	id       string
	cluster  string
	role     string
	want     string
	ws       *websocket.Conn
	send     chan frame
	wmu      sync.Mutex // serializes ALL websocket writes (data + ping)
	done     chan struct{}
	closeOne sync.Once
	paired   atomicBool
	mate     atomicPtr
}

type atomicBool struct {
	mu sync.Mutex
	v  bool
}

func (a *atomicBool) set(v bool) { a.mu.Lock(); a.v = v; a.mu.Unlock() }
func (a *atomicBool) get() bool  { a.mu.Lock(); defer a.mu.Unlock(); return a.v }

type atomicPtr struct {
	mu sync.Mutex
	p  *nodeConn
}

func (a *atomicPtr) set(p *nodeConn) { a.mu.Lock(); a.p = p; a.mu.Unlock() }
func (a *atomicPtr) get() *nodeConn  { a.mu.Lock(); defer a.mu.Unlock(); return a.p }

func NewServer() *Server {
	return &Server{
		clusters: map[string]*cluster{},
		upgrader: websocket.Upgrader{
			ReadBufferSize:  32 * 1024,
			WriteBufferSize: 32 * 1024,
			CheckOrigin:     func(*http.Request) bool { return true },
		},
		Logf: func(string, ...any) {},
	}
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("content-type", "application/json")
		s.mu.Lock()
		n := len(s.clusters)
		s.mu.Unlock()
		fmt.Fprintf(w, `{"ok":true,"clusters":%d}`, n)
	})
	mux.HandleFunc("/v1/ws", s.handleWS)
	mux.HandleFunc("/c/", s.handleHTTPProxy)
	return mux
}

func (s *Server) cluster(name string) *cluster {
	s.mu.Lock()
	defer s.mu.Unlock()
	c := s.clusters[name]
	if c == nil {
		c = &cluster{nodes: map[string]*nodeConn{}, pending: map[string]chan ctrl{}}
		s.clusters[name] = c
	}
	return c
}

func (s *Server) handleWS(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	cid, nid := q.Get("cluster"), q.Get("node")
	if cid == "" || nid == "" {
		http.Error(w, "cluster and node are required", http.StatusBadRequest)
		return
	}
	ws, err := s.upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	ws.SetReadLimit(64 << 20)
	nc := &nodeConn{
		id: nid, cluster: cid, role: q.Get("role"), want: q.Get("want"),
		ws: ws, send: make(chan frame, 256), done: make(chan struct{}),
	}
	if nc.role == "" {
		nc.role = RoleNode
	}
	c := s.cluster(cid)

	// Register, replacing a stale connection with the same ID.
	c.httpMu.Lock()
	old := c.nodes[nid]
	c.nodes[nid] = nc
	if nc.role == RoleProxy {
		c.proxy = nc
	}
	c.httpMu.Unlock()
	if old != nil && old != nc && !old.paired.get() {
		// A re-parked waiter replaces a stale waiter, but must NEVER
		// murder the node's live paired session (that churn killed
		// every relay link within a second of pairing).
		old.close()
	}

	go nc.writeLoop()
	go nc.pingLoop()
	s.Logf("relay: %s/%s connected role=%s want=%q", cid, nid, nc.role, nc.want)

	names := func() []string {
		c.httpMu.Lock()
		defer c.httpMu.Unlock()
		out := make([]string, 0, len(c.nodes))
		for id := range c.nodes {
			out = append(out, id)
		}
		return out
	}
	nc.enqueueJSON(ctrl{T: "hello", Nodes: names()})

	if nc.role == RoleProxy {
		s.proxyLoop(c, nc)
		return
	}

	if nc.want != "" {
		if mate := s.takeWaiter(c, nc); mate != nil {
			s.pair(nc, mate)
		} else {
			c.httpMu.Lock()
			c.waiting = append(c.waiting, nc)
			c.httpMu.Unlock()
		}
	} else {
		c.httpMu.Lock()
		c.waiting = append(c.waiting, nc)
		c.httpMu.Unlock()
	}

	s.readLoop(c, nc)
}

func (s *Server) takeWaiter(c *cluster, nc *nodeConn) *nodeConn {
	c.httpMu.Lock()
	defer c.httpMu.Unlock()
	alive := func(w *nodeConn) bool {
		select {
		case <-w.done:
			return false // closing/replaced connection: never hand it out
		default:
			return true
		}
	}
	// 1. The exact node we asked for, if it has a LIVE parked connection.
	for _, w := range c.waiting {
		if w == nc || w.id == nc.id || !alive(w) {
			continue
		}
		if nc.want != "" && w.id == nc.want {
			return s.removeWaiter(c, w)
		}
	}
	// 2. A waiter specifically waiting for us.
	for _, w := range c.waiting {
		if w == nc || w.id == nc.id || !alive(w) {
			continue
		}
		if w.want != "" && w.want == nc.id {
			return s.removeWaiter(c, w)
		}
	}
	// 3. Any live parked (want=="") waiter. Last resort: without this, a node
	// with no inbound connectivity could never be reached.
	for _, w := range c.waiting {
		if w == nc || w.id == nc.id || !alive(w) {
			continue
		}
		if w.want == "" {
			return s.removeWaiter(c, w)
		}
	}
	return nil
}

func (s *Server) removeWaiter(c *cluster, w *nodeConn) *nodeConn {
	for i, x := range c.waiting {
		if x == w {
			c.waiting = append(c.waiting[:i], c.waiting[i+1:]...)
			return w
		}
	}
	return nil
}

func (s *Server) pair(a, b *nodeConn) {
	a.paired.set(true)
	b.paired.set(true)
	a.mate.set(b)
	b.mate.set(a)
	a.enqueueJSON(ctrl{T: "paired", Peer: b.id, Initiator: true})
	b.enqueueJSON(ctrl{T: "paired", Peer: a.id, Initiator: false})
	s.Logf("relay: paired %s <-> %s", a.id, b.id)
}

func (nc *nodeConn) enqueueJSON(c ctrl) {
	b, _ := json.Marshal(c)
	select {
	case nc.send <- frame{text: true, data: b}:
	default:
	}
}

func (nc *nodeConn) enqueueBin(b []byte, text bool) bool {
	select {
	case nc.send <- frame{text: text, data: b}:
		return true
	case <-nc.done:
		return false
	default:
		return false
	}
}

func (nc *nodeConn) writeLoop() {
	for {
		select {
		case f := <-nc.send:
			_ = nc.ws.SetWriteDeadline(time.Now().Add(30 * time.Second))
			t := websocket.BinaryMessage
			if f.text {
				t = websocket.TextMessage
			}
			nc.wmu.Lock()
			err := nc.ws.WriteMessage(t, f.data)
			nc.wmu.Unlock()
			if err != nil {
				nc.close()
				return
			}
		case <-nc.done:
			return
		}
	}
}

func (nc *nodeConn) pingLoop() {
	t := time.NewTicker(25 * time.Second)
	defer t.Stop()
	for {
		select {
		case <-t.C:
			nc.wmu.Lock()
			err := nc.ws.WriteControl(websocket.PingMessage, nil, time.Now().Add(10*time.Second))
			nc.wmu.Unlock()
			if err != nil {
				nc.close()
				return
			}
		case <-nc.done:
			return
		}
	}
}

func (nc *nodeConn) close() {
	nc.closeOne.Do(func() {
		close(nc.done)
		_ = nc.ws.Close()
	})
}

func (s *Server) readLoop(c *cluster, nc *nodeConn) {
	defer func() {
		nc.close()
		c.httpMu.Lock()
		if c.nodes[nc.id] == nc {
			delete(c.nodes, nc.id)
		}
		if c.proxy == nc {
			c.proxy = nil
		}
		for i, w := range c.waiting {
			if w == nc {
				c.waiting = append(c.waiting[:i], c.waiting[i+1:]...)
				break
			}
		}
		c.httpMu.Unlock()
		if m := nc.mate.get(); m != nil {
			m.close()
		}
		s.Logf("relay: %s/%s disconnected", nc.cluster, nc.id)
	}()
	for {
		t, data, err := nc.ws.ReadMessage()
		if err != nil {
			if nc.paired.get() {
				s.Logf("relay: %s/%s paired link down: %v", nc.cluster, nc.id, err)
			}
			return
		}
		if nc.paired.get() {
			if m := nc.mate.get(); m != nil {
				if !m.enqueueBin(data, t == websocket.TextMessage) {
					// Slow peer: drop the link rather than buffer unbounded.
					return
				}
			}
			continue
		}
		// Unpaired control frames: allow a later want upgrade.
		var msg ctrl
		if json.Unmarshal(data, &msg) == nil && msg.T == "want" && msg.Peer != "" {
			nc.want = msg.Peer
			if mate := s.takeWaiter(c, nc); mate != nil {
				s.pair(nc, mate)
			}
		}
	}
}

func (s *Server) proxyLoop(c *cluster, nc *nodeConn) {
	defer func() {
		c.httpMu.Lock()
		if c.proxy == nc {
			c.proxy = nil
		}
		c.httpMu.Unlock()
	}()
	for {
		_, data, err := nc.ws.ReadMessage()
		if err != nil {
			return
		}
		var msg ctrl
		if json.Unmarshal(data, &msg) != nil || msg.T != "httpresp" {
			continue
		}
		c.httpMu.Lock()
		ch := c.pending[msg.ID]
		delete(c.pending, msg.ID)
		c.httpMu.Unlock()
		if ch != nil {
			ch <- msg
		}
	}
}

func (s *Server) handleHTTPProxy(w http.ResponseWriter, r *http.Request) {
	rest := strings.TrimPrefix(r.URL.Path, "/c/")
	parts := strings.SplitN(rest, "/", 2)
	if len(parts) < 2 {
		http.Error(w, "not found", 404)
		return
	}
	cid, path := parts[0], "/"+parts[1]
	if r.URL.RawQuery != "" {
		path += "?" + r.URL.RawQuery
	}
	c := s.cluster(cid)
	c.httpMu.Lock()
	p := c.proxy
	if p == nil {
		c.httpMu.Unlock()
		http.Error(w, "cluster head is not connected to this relay", http.StatusBadGateway)
		return
	}
	c.nextID++
	id := fmt.Sprintf("r%d", c.nextID)
	ch := make(chan ctrl, 1)
	c.pending[id] = ch
	c.httpMu.Unlock()

	body, _ := io.ReadAll(io.LimitReader(r.Body, 16<<20))
	hdr := map[string]string{}
	for k := range r.Header {
		hdr[k] = r.Header.Get(k)
	}
	msg := ctrl{T: "http", ID: id, Method: r.Method, Path: path, Header: hdr, Body: base64.StdEncoding.EncodeToString(body)}
	b, _ := json.Marshal(msg)
	p.enqueueBin(b, true)

	select {
	case resp := <-ch:
		for k, v := range resp.Header {
			w.Header().Set(k, v)
		}
		w.Header().Set("X-Weave-Path", "relay")
		if resp.Status == 0 {
			resp.Status = 200
		}
		w.WriteHeader(resp.Status)
		out, _ := base64.StdEncoding.DecodeString(resp.Body)
		_, _ = w.Write(out)
	case <-time.After(120 * time.Second):
		http.Error(w, "cluster head did not answer through the relay", http.StatusGatewayTimeout)
	case <-r.Context().Done():
	}
}

// ---- head-side proxy client ----

type ProxyClient struct {
	Cfg   DialConfig
	Local http.Handler
	Logf  func(string, ...any)
	ws    *websocket.Conn
	mu    sync.Mutex
}

func (p *ProxyClient) Run(ctx context.Context) {
	for ctx.Err() == nil {
		err := p.runOnce(ctx)
		if ctx.Err() != nil {
			return
		}
		p.Logf("relay proxy disconnected: %v (retrying)", err)
		select {
		case <-ctx.Done():
			return
		case <-time.After(5 * time.Second):
		}
	}
}

func (p *ProxyClient) runOnce(ctx context.Context) error {
	p.Cfg.Role = RoleProxy
	ws, _, err := (&websocket.Dialer{HandshakeTimeout: 20 * time.Second, Proxy: http.ProxyFromEnvironment}).
		DialContext(ctx, wsURL(p.Cfg.RelayURL, p.Cfg.ClusterID, p.Cfg.NodeID, p.Cfg.Auth, "", RoleProxy), nil)
	if err != nil {
		return err
	}
	p.mu.Lock()
	p.ws = ws
	p.mu.Unlock()
	defer ws.Close()
	ws.SetReadLimit(64 << 20)
	p.Logf("relay proxy connected: %s", p.Cfg.RelayURL)
	for {
		_, data, err := ws.ReadMessage()
		if err != nil {
			return err
		}
		var msg ctrl
		if json.Unmarshal(data, &msg) != nil || msg.T != "http" {
			continue
		}
		go p.serveHTTP(ws, msg)
	}
}

func (p *ProxyClient) serveHTTP(ws *websocket.Conn, msg ctrl) {
	body, _ := base64.StdEncoding.DecodeString(msg.Body)
	req, err := http.NewRequest(msg.Method, "http://weave.local"+msg.Path, strings.NewReader(string(body)))
	if err != nil {
		return
	}
	for k, v := range msg.Header {
		req.Header.Set(k, v)
	}
	req.Header.Del("Accept-Encoding")
	rec := &bufResp{header: http.Header{}, status: 200}
	p.Local.ServeHTTP(rec, req)
	resp := ctrl{T: "httpresp", ID: msg.ID, Status: rec.status, Header: map[string]string{}, Body: base64.StdEncoding.EncodeToString([]byte(rec.body.String()))}
	for k, v := range rec.header {
		if len(v) > 0 {
			resp.Header[k] = v[0]
		}
	}
	b, _ := json.Marshal(resp)
	p.mu.Lock()
	_ = ws.WriteMessage(websocket.TextMessage, b)
	p.mu.Unlock()
}

type bufResp struct {
	header http.Header
	status int
	body   strings.Builder
}

func (b *bufResp) Header() http.Header         { return b.header }
func (b *bufResp) Write(p []byte) (int, error) { return b.body.Write(p) }
func (b *bufResp) WriteHeader(s int)           { b.status = s }
