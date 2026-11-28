package peer

import (
	"net"
	"sync"
	"time"
)

// throttle enforces a shared bandwidth cap (megabits per second) on a link.
// It is used by `weave bench --throttle` to produce honest numbers for bad
// networks, and by owners who want to protect a metered connection.
type throttle struct {
	net.Conn
	mbps float64
	mu   sync.Mutex
	next time.Time
}

func newThrottle(c net.Conn, mbps float64) net.Conn {
	return &throttle{Conn: c, mbps: mbps}
}

func (t *throttle) Read(p []byte) (int, error) {
	n, err := t.Conn.Read(p)
	t.wait(n)
	return n, err
}

func (t *throttle) Write(p []byte) (int, error) {
	t.wait(len(p))
	return t.Conn.Write(p)
}

func (t *throttle) wait(n int) {
	if t.mbps <= 0 || n <= 0 {
		return
	}
	bytesPerSec := t.mbps * 1e6 / 8
	dur := time.Duration(float64(n) / bytesPerSec * float64(time.Second))
	t.mu.Lock()
	now := time.Now()
	if t.next.Before(now) {
		t.next = now
	}
	t.next = t.next.Add(dur)
	sleep := time.Until(t.next)
	t.mu.Unlock()
	if sleep > 0 {
		time.Sleep(sleep)
	}
}
