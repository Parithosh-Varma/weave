package relay

import (
	"context"
	"fmt"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/hashicorp/yamux"
)

// TestStabilityPair holds a yamux session over a relay pairing for 60s with
// traffic. It reproduces the production flap (sessions dying in ~10s).
func TestStabilityPair(t *testing.T) {
	if testing.Short() {
		t.Skip("stability")
	}
	srv := NewServer()
	srv.Logf = func(f string, a ...any) {}
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	// wsURL expects http base; build relay URL from test server.
	base := "ws" + ts.URL[4:] // http:// -> ws://
	_ = base
	relayURL := ts.URL
	if env := getenv("WEAVE_TEST_RELAY"); env != "" {
		relayURL = env
	}

	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	type res struct {
		conn interface{ Read([]byte) (int, error) }
		peer string
		init bool
		err  error
	}
	ach := make(chan res, 1)
	go func() {
		c, p, init, err := Pair(ctx, DialConfig{RelayURL: relayURL, ClusterID: "c", NodeID: "a", Auth: "x", Want: ""})
		ach <- res{c, p, init, err}
	}()
	time.Sleep(300 * time.Millisecond)
	bc, bpeer, binit, err := Pair(ctx, DialConfig{RelayURL: relayURL, ClusterID: "c", NodeID: "b", Auth: "x", Want: "a"})
	if err != nil {
		t.Fatalf("dialer pair: %v", err)
	}
	ar := <-ach
	if ar.err != nil {
		t.Fatalf("waiter pair: %v", ar.err)
	}
	t.Logf("paired: a init=%v peer=%q, b init=%v peer=%q", ar.init, ar.peer, binit, bpeer)
	_ = fmt.Sprint()

	mkSess := func(raw interface {
		Read([]byte) (int, error)
		Write([]byte) (int, error)
		Close() error
	}, client bool) *yamux.Session {
		cfg := yamux.DefaultConfig()
		cfg.EnableKeepAlive = true
		cfg.KeepAliveInterval = 2 * time.Second
		cfg.LogOutput = discard{}
		if client {
			s, err := yamux.Client(raw, cfg)
			if err != nil {
				t.Fatalf("yamux client: %v", err)
			}
			return s
		}
		s, err := yamux.Server(raw, cfg)
		if err != nil {
			t.Fatalf("yamux server: %v", err)
		}
		return s
	}

	aConn := ar.conn.(interface {
		Read([]byte) (int, error)
		Write([]byte) (int, error)
		Close() error
	})
	bConn := bc.(interface {
		Read([]byte) (int, error)
		Write([]byte) (int, error)
		Close() error
	})
	asess := mkSess(aConn, true)
	bsess := mkSess(bConn, false)

	// blast + hold
	done := make(chan error, 1)
	go func() {
		for i := 0; i < 200; i++ {
			s, err := asess.OpenStream()
			if err != nil {
				done <- fmt.Errorf("open %d: %w", i, err)
				return
			}
			msg := []byte(fmt.Sprintf("ping-%d", i))
			if _, err := s.Write(msg); err != nil {
				done <- fmt.Errorf("write %d: %w", i, err)
				return
			}
			buf := make([]byte, 64)
			s.SetReadDeadline(time.Now().Add(10 * time.Second))
			n, err := s.Read(buf)
			if err != nil || string(buf[:n]) != string(msg) {
				done <- fmt.Errorf("echo %d: n=%d err=%v", i, n, err)
				return
			}
			s.Close()
			time.Sleep(200 * time.Millisecond)
		}
		done <- nil
	}()
	go func() {
		for {
			s, err := bsess.AcceptStream()
			if err != nil {
				return
			}
			go func(s interface {
				Read([]byte) (int, error)
				Write([]byte) (int, error)
				Close() error
			}) {
				defer s.Close()
				buf := make([]byte, 64)
				for {
					n, err := s.Read(buf)
					if err != nil {
						return
					}
					if _, err := s.Write(buf[:n]); err != nil {
						return
					}
				}
			}(s)
		}
	}()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("traffic failed: %v", err)
		}
	case <-time.After(75 * time.Second):
		t.Fatal("timed out")
	}
	if asess.IsClosed() || bsess.IsClosed() {
		t.Fatal("session died during test")
	}
	t.Log("60s+ of relayed yamux traffic survived")
}

func getenv(k string) string {
	return debugGetenv(k)
}

type discard struct{}

func (discard) Write(p []byte) (int, error) { return len(p), nil }
