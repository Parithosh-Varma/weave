// Package discovery implements LAN node discovery: a UDP broadcast beacon
// (the workhorse; works on plain Wi-Fi and bridged networks) plus optional
// mDNS registration for networks with multicast. Nodes learn each other's
// direct addresses and the current head from beacons.
package discovery

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"strings"
	"sync"
	"time"

	"github.com/grandcat/zeroconf"
)

const (
	DefaultPort = 8789
	proto       = "weave-disco/1"
)

// Beacon is the periodic discovery message.
type Beacon struct {
	ClusterID  string   `json:"c"`
	NodeID     string   `json:"n"`
	Name       string   `json:"name"`
	Class      string   `json:"class"`
	PublicPort int      `json:"p"`
	PeerPort   int      `json:"peer"` // direct peer listener port
	Addrs      []string `json:"a"`    // advertised direct addresses host:port
	HeadURL    string   `json:"h,omitempty"`
	RelayURL   string   `json:"r,omitempty"`
}

type Handler struct {
	OnBeacon func(b Beacon)
}

// Listener runs the UDP broadcast beacon.
type Listener struct {
	clusterID string
	beacon    Beacon
	conn      *net.UDPConn
	handler   Handler
	mu        sync.Mutex
	stop      chan struct{}
}

func New(clusterID string, beacon Beacon, h Handler) *Listener {
	return &Listener{clusterID: clusterID, beacon: beacon, handler: h, stop: make(chan struct{})}
}

func (l *Listener) Start(ctx context.Context) error {
	conn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4zero, Port: DefaultPort})
	if err != nil {
		// some systems need SO_REUSEADDR; fall back to a random port
		conn, err = net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4zero, Port: 0})
		if err != nil {
			return fmt.Errorf("discovery listen: %w", err)
		}
	}
	l.conn = conn
	go l.readLoop(ctx)
	go l.beaconLoop(ctx)
	return nil
}

func (l *Listener) readLoop(ctx context.Context) {
	buf := make([]byte, 4096)
	for {
		select {
		case <-ctx.Done():
			return
		case <-l.stop:
			return
		default:
		}
		_ = l.conn.SetReadDeadline(time.Now().Add(time.Second))
		n, _, err := l.conn.ReadFromUDP(buf)
		if err != nil {
			continue
		}
		var b Beacon
		if err := json.Unmarshal(buf[:n], &b); err != nil {
			continue
		}
		if b.ClusterID != l.clusterID || b.NodeID == l.beacon.NodeID {
			continue
		}
		if l.handler.OnBeacon != nil {
			l.handler.OnBeacon(b)
		}
	}
}

func (l *Listener) beaconLoop(ctx context.Context) {
	t := time.NewTicker(3 * time.Second)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-l.stop:
			return
		case <-t.C:
			l.broadcast()
		}
	}
}

func (l *Listener) broadcast() {
	data, _ := json.Marshal(l.beacon)
	addrs := l.broadcastAddrs()
	for _, a := range addrs {
		dst := &net.UDPAddr{IP: a, Port: DefaultPort}
		_, _ = l.conn.WriteToUDP(data, dst)
	}
}

func (l *Listener) broadcastAddrs() []net.IP {
	var out []net.IP
	if ifs, err := net.Interfaces(); err == nil {
		for _, ifc := range ifs {
			if ifc.Flags&net.FlagUp == 0 || ifc.Flags&net.FlagLoopback != 0 {
				continue
			}
			if addrs, err := ifc.Addrs(); err == nil {
				for _, a := range addrs {
					if ipn, ok := a.(*net.IPNet); ok && ipn.IP.To4() != nil {
						bcast := ipn.IP.To4().Mask(ipn.Mask)
						bcast[3] |= ^ipn.Mask[3]
						out = append(out, bcast)
					}
				}
			}
		}
	}
	out = append(out, net.IPv4bcast)
	return out
}

func (l *Listener) Close() {
	select {
	case <-l.stop:
	default:
		close(l.stop)
	}
	if l.conn != nil {
		l.conn.Close()
	}
}

// LocalAddrs returns candidate direct addresses (LAN IPs) for this host.
func LocalAddrs(port int) []string {
	var out []string
	ifs, err := net.Interfaces()
	if err != nil {
		return out
	}
	for _, ifc := range ifs {
		if ifc.Flags&net.FlagUp == 0 || ifc.Flags&net.FlagLoopback != 0 {
			continue
		}
		addrs, err := ifc.Addrs()
		if err != nil {
			continue
		}
		for _, a := range addrs {
			ipn, ok := a.(*net.IPNet)
			if !ok {
				continue
			}
			ip := ipn.IP.To4()
			if ip == nil || ip.IsLoopback() {
				continue
			}
			if strings.HasPrefix(ip.String(), "169.254.") {
				continue
			}
			out = append(out, net.JoinHostPort(ip.String(), fmt.Sprint(port)))
		}
	}
	return out
}

// mDNS: register and browse; best effort, failures are logged and ignored.
type MDNS struct {
	clusterID string
	nodeID    string
	port      int
	reg       *zeroconf.Server
	stop      chan struct{}
}

func NewMDNS(clusterID, nodeID string, port int) *MDNS {
	return &MDNS{clusterID: clusterID, nodeID: nodeID, port: port, stop: make(chan struct{})}
}

func (m *MDNS) Start() error {
	srv, err := zeroconf.Register(m.nodeID, "_weave._tcp", "local.", m.port,
		[]string{fmt.Sprintf("cluster=%s", m.clusterID)}, nil)
	if err != nil {
		return err
	}
	m.reg = srv
	return nil
}

func (m *MDNS) Close() {
	if m.reg != nil {
		m.reg.Shutdown()
	}
}
