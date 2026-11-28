// Command weave is the owner's interface to the cluster: init, join, serve,
// status, jobs, models, nodes.
package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"time"

	"github.com/parithosh-varma/weave/internal/api"
	"github.com/parithosh-varma/weave/internal/config"
	"github.com/parithosh-varma/weave/internal/discovery"
	"github.com/parithosh-varma/weave/internal/identity"
	"github.com/parithosh-varma/weave/internal/node"
)

var version = "0.1.0-dev"

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	cmd, args := os.Args[1], os.Args[2:]
	var err error
	switch cmd {
	case "init":
		err = cmdInit(args)
	case "join":
		err = cmdJoin(args)
	case "serve", "start":
		err = cmdServe(args)
	case "status":
		err = cmdStatus(args)
	case "nodes":
		err = cmdNodes(args)
	case "pending", "approve":
		err = cmdApprove(args)
	case "pause", "resume":
		err = cmdPause(args)
	case "token":
		err = cmdToken(args)
	case "put":
		err = cmdPut(args)
	case "run":
		err = cmdRun(args)
	case "jobs", "job":
		err = cmdJobs(args)
	case "bench":
		err = cmdBench(args)
	case "cancel":
		err = cmdCancel(args)
	case "serve-model", "serve_model":
		err = cmdServeModel(args)
	case "models":
		err = cmdModels(args)
	case "stop-model":
		err = cmdStopModel(args)
	case "relay":
		err = cmdRelay(args)
	case "leave":
		err = cmdLeave(args)
	case "recover":
		err = cmdRecover(args)
	case "version", "-v", "--version":
		fmt.Println("weave", version)
	default:
		fmt.Fprintf(os.Stderr, "unknown command %q\n\n", cmd)
		usage()
		os.Exit(2)
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		os.Exit(1)
	}
}

func usage() {
	fmt.Println(`weave — pool your computers into one cluster.

  weave init [--name NAME] [--relay URL] [--auto-approve]   create a cluster on this machine
  weave join <token> [--ephemeral] [--no-start]             join a cluster, then serve
  weave serve [--head URL]                                   run the agent (head or worker)
  weave status                                              pool overview
  weave nodes                                               list nodes
  weave pending | weave approve <node>                      enrollment approvals
  weave pause <node> | weave resume <node>                  stop/start new work on a node
  weave token [--lan-only]                                  print a join token for a new node
  weave put <file...>                                       upload files to the cluster store
  weave run --map SQL [--reduce SQL] files...               run a distributed data job
  weave jobs | weave job <id> | weave cancel <id>            inspect jobs
  weave bench <data|models> [--dry-run]                     benchmark harness (data jobs / model tok/s)
  weave serve-model <model.gguf> --name NAME [--replicas N] [--force]   serve a model
  weave models | weave stop-model <name>                    manage models
  weave relay [--port PORT]                                 run a relay rendezvous server
  weave leave                                               leave the cluster (owner approves removal)
  weave recover                                             force raft back to single-voter (quorum repair)
  weave version`)
}

// ---- API client ----

type client struct {
	base  string
	token string
	http  *http.Client
}

func newClient(headFlag string) (*client, error) {
	cfg, err := config.Load()
	if err != nil {
		return nil, fmt.Errorf("no config; run `weave init` or `weave join` first")
	}
	base := cfg.HeadAPI()
	if headFlag != "" {
		base = strings.TrimRight(headFlag, "/")
	}
	return &client{base: base, token: cfg.AdminToken, http: &http.Client{Timeout: 120 * time.Second}}, nil
}

func (c *client) do(method, path string, body any, out any) error {
	var rdr io.Reader
	if body != nil {
		b, _ := json.Marshal(body)
		rdr = bytes.NewReader(b)
	}
	req, err := http.NewRequest(method, c.base+path, rdr)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	if body != nil {
		req.Header.Set("content-type", "application/json")
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return fmt.Errorf("head unreachable at %s: %w\n  is `weave serve` running? wrong --head?", c.base, err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(io.LimitReader(resp.Body, 32<<20))
	if resp.StatusCode == 401 {
		return fmt.Errorf("rejected: bad admin token (run `weave token` on the head)")
	}
	if resp.StatusCode >= 300 {
		var m map[string]any
		if json.Unmarshal(b, &m) == nil {
			if e, ok := m["error"]; ok {
				return fmt.Errorf("%v", e)
			}
		}
		return fmt.Errorf("HTTP %d: %s", resp.StatusCode, trunc(string(b), 300))
	}
	if out != nil {
		return json.Unmarshal(b, out)
	}
	return nil
}

func trunc(s string, n int) string {
	if len(s) > n {
		return s[:n] + "…"
	}
	return s
}

// hoistFlags moves known --flags (in --k=v or --k v form) ahead of
// positionals so flag order on the command line doesn't matter.
func hoistFlags(args []string, takesValue map[string]bool) []string {
	var flags, pos []string
	i := 0
	for i < len(args) {
		a := args[i]
		name := strings.TrimPrefix(strings.TrimPrefix(a, "--"), "-")
		if strings.HasPrefix(a, "-") {
			if eq := strings.IndexByte(name, '='); eq >= 0 {
				name = name[:eq]
			}
			if _, ok := takesValue[name]; ok {
				if strings.Contains(a, "=") {
					flags = append(flags, a)
					i++
				} else if takesValue[name] && i+1 < len(args) {
					flags = append(flags, a, args[i+1])
					i += 2
				} else {
					flags = append(flags, a)
					i++
				}
				continue
			}
		}
		pos = append(pos, a)
		i++
	}
	return append(flags, pos...)
}

// ---- init / join / serve ----

func quote(s string) string { return strconv.Quote(s) }

func cmdInit(args []string) error {
	fs := flag.NewFlagSet("init", flag.ExitOnError)
	name := fs.String("name", "", "cluster name")
	relayURL := fs.String("relay", "", "relay URL for remote nodes (enables WAN joins)")
	auto := fs.Bool("auto-approve", false, "approve join requests without asking")
	_ = fs.Parse(args)

	cfg := config.Defaults()
	if *name != "" {
		cfg.ClusterName = *name
	} else {
		h, _ := os.Hostname()
		cfg.ClusterName = strings.Split(h, ".")[0] + "-cluster"
	}
	cfg.ClusterID = "c_" + randHex(6)
	cfg.NodeID = identity.NewNodeID()
	cfg.Secret = identity.NewSecret()
	cfg.AdminToken = identity.NewSecret()
	cfg.RelayURL = *relayURL
	cfg.AutoApprove = *auto
	cfg.LlamaDir = filepath.Join(cfg.DataDir, "llama", "current")
	// The cluster CA is born here, at init time — the one explicit
	// "create a cluster" act. The agent never mints a trust root silently:
	// if state is lost later, serve refuses to invent a new one without
	// the owner re-running init.
	ca, err := identity.NewCA(cfg.ClusterName)
	if err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(cfg.DataDir, "ca.json"),
		[]byte(`{"cert":`+quote(string(ca.CertPEM))+`,"key":`+quote(string(ca.KeyPEM))+`}`), 0600); err != nil {
		return err
	}
	if err := cfg.Save(); err != nil {
		return err
	}
	id, err := identity.New(cfg.NodeID)
	if err != nil {
		return err
	}
	if err := id.Save(cfg.DataDir); err != nil {
		return err
	}
	fmt.Printf("cluster %q created (id %s)\n", cfg.ClusterName, cfg.ClusterID)
	fmt.Printf("node id: %s\n", cfg.NodeID)
	fmt.Println("start it with:  weave serve")
	if *relayURL == "" {
		fmt.Println("tip: pass --relay <url> later via `weave token` hosts to let remote nodes join")
	}
	return nil
}

func cmdToken(args []string) error {
	fs := flag.NewFlagSet("token", flag.ExitOnError)
	lanOnly := fs.Bool("lan-only", false, "omit the relay URL (LAN joins only)")
	admin := fs.Bool("admin", false, "print the admin token (dashboard/API) instead of a join token")
	_ = fs.Parse(args)
	cfg, err := config.Load()
	if err != nil {
		return err
	}
	if *admin {
		fmt.Println(cfg.AdminToken)
		return nil
	}
	seeds := []string{fmt.Sprintf("http://%s", localPublic(cfg))}
	t := identity.JoinToken{
		ClusterID: cfg.ClusterID, Cluster: cfg.ClusterName, Secret: cfg.Secret,
		Seeds: seeds, HeadID: cfg.NodeID,
		PeerAddrs: discovery.LocalAddrs(cfg.PeerPort),
	}
	if extra := os.Getenv("WEAVE_ADVERTISE"); extra != "" {
		t.PeerAddrs = append(t.PeerAddrs, extra)
	}
	if !*lanOnly && cfg.RelayURL != "" {
		t.Relay = cfg.RelayURL
	}
	t.AdminURL = seeds[0]
	token := t.Encode()
	fmt.Println(token)
	// One-command UX: put the full paste-ready join line on the clipboard
	// so the owner never hand-assembles it (and never pastes the token
	// with shell metacharacters around it).
	cmd := "curl -fsSL https://raw.githubusercontent.com/Parithosh-Varma/weave/main/install/join.sh | bash -s -- " + token
	if copyToClipboard(cmd) {
		fmt.Fprintln(os.Stderr, "full join command copied to clipboard — paste it on the new machine")
	}
	return nil
}

// copyToClipboard is best-effort (pbcopy / xclip / wl-copy / clip).
// It never fails the command; it just skips quietly.
func copyToClipboard(s string) bool {
	var c *exec.Cmd
	switch runtime.GOOS {
	case "darwin":
		c = exec.Command("pbcopy")
	case "windows":
		c = exec.Command("clip")
	default:
		if _, err := exec.LookPath("wl-copy"); err == nil {
			c = exec.Command("wl-copy")
		} else if _, err := exec.LookPath("xclip"); err == nil {
			c = exec.Command("xclip", "-selection", "clipboard")
		} else {
			return false
		}
	}
	c.Stdin = strings.NewReader(s)
	return c.Run() == nil
}

func localPublic(cfg *config.Config) string {
	if cfg.HeadURL != "" {
		return strings.TrimPrefix(cfg.HeadURL, "http://")
	}
	addrs := discovery.LocalAddrs(cfg.PublicPort)
	if len(addrs) > 0 {
		return addrs[0]
	}
	return fmt.Sprintf("127.0.0.1:%d", cfg.PublicPort)
}

func randHex(n int) string {
	const abc = "0123456789abcdef"
	b := make([]byte, n)
	for i := range b {
		b[i] = abc[time.Now().UnixNano()%16]
		time.Sleep(time.Nanosecond)
	}
	return string(b)
}

func cmdServe(args []string) error {
	fs := flag.NewFlagSet("serve", flag.ExitOnError)
	head := fs.String("head", "", "head URL (workers use the joined head by default)")
	pubPort := fs.Int("public-port", 0, "public API port (default from config)")
	peerPort := fs.Int("peer-port", 0, "peer transport port (default from config)")
	_ = fs.Parse(args)
	cfg, err := config.Load()
	if err != nil {
		return err
	}
	if *head != "" {
		cfg.HeadURL = *head
	}
	if *pubPort != 0 {
		cfg.PublicPort = *pubPort
	}
	if *peerPort != 0 {
		cfg.PeerPort = *peerPort
	}
	_ = cfg.Save()
	ag, err := node.New(cfg, func(f string, v ...any) {
		fmt.Printf("[weave] "+f+"\n", v...)
	})
	if err != nil {
		return err
	}
	if err := ag.Start(); err != nil {
		return err
	}
	pubsrv := api.New(ag)
	srv := &http.Server{
		Addr: fmt.Sprintf(":%d", cfg.PublicPort), Handler: pubsrv.Handler(),
		ReadHeaderTimeout: 15 * time.Second,
	}
	if cfg.RelayURL != "" && cfg.Role != "worker" {
		ag.RunRelayProxy(pubsrv.Handler())
		fmt.Println("relay proxy: this head is reachable through the relay")
	}
	fmt.Printf("weave agent up: node=%s head=%v leader=%v api=http://127.0.0.1:%d/ dashboard at / \n",
		cfg.NodeID, cfg.Role != "worker", ag.IsLeader(), cfg.PublicPort)
	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		return err
	}
	return nil
}
