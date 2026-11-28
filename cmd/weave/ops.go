package main

import (
	"flag"
	"fmt"
	"net/http"
	"os"

	"github.com/parithosh-varma/weave/internal/relay"
)

type stateView struct {
	Cluster  map[string]any   `json:"cluster"`
	Self     string           `json:"self"`
	Leader   string           `json:"leader"`
	IsLeader bool             `json:"is_leader"`
	Nodes    []map[string]any `json:"nodes"`
	Jobs     []map[string]any `json:"jobs"`
	Models   []map[string]any `json:"models"`
	Pending  int              `json:"pending"`
}

func cmdStatus(args []string) error {
	fs := flag.NewFlagSet("status", flag.ExitOnError)
	head := fs.String("head", "", "head URL")
	_ = fs.Parse(args)
	c, err := newClient(*head)
	if err != nil {
		return err
	}
	var st stateView
	if err := c.do("GET", "/api/v1/state", nil, &st); err != nil {
		return err
	}
	name, _ := st.Cluster["name"].(string)
	fmt.Printf("cluster %q: %d node(s), %d job(s), %d model(s), %d pending approval(s)\n",
		name, len(st.Nodes), len(st.Jobs), len(st.Models), st.Pending)
	for _, n := range st.Nodes {
		load, _ := n["load"].(map[string]any)
		fmt.Printf("  %-24s %-10s cpu=%4.0f%% tasks=%v mem_free=%s path=%s%v\n",
			short(n["name"])+" ("+shortID(n["id"])+")", n["class"],
			num(load["cpu_percent"]), load["tasks_running"],
			gb(num(load["mem_free"])), n["path"], paused(n))
	}
	for _, j := range st.Jobs {
		fmt.Printf("  job %-30s %s\n", short(j["name"])+" ("+shortID(j["id"])+")", j["state"])
	}
	for _, m := range st.Models {
		fmt.Printf("  model %-24s %-8s %s\n", m["name"], m["mode"], m["state"])
	}
	return nil
}

func cmdNodes(args []string) error {
	fs := flag.NewFlagSet("nodes", flag.ExitOnError)
	head := fs.String("head", "", "head URL")
	_ = fs.Parse(args)
	c, err := newClient(*head)
	if err != nil {
		return err
	}
	var st stateView
	if err := c.do("GET", "/api/v1/state", nil, &st); err != nil {
		return err
	}
	for _, n := range st.Nodes {
		hw, _ := n["hw"].(map[string]any)
		fmt.Printf("%s\n  id=%v class=%v path=%v addrs=%v\n  hw: %v %v, %v cores, %s ram\n",
			n["name"], n["id"], n["class"], n["path"], n["addrs"],
			hw["os"], hw["arch"], hw["cores"], gb(num(hw["mem_total"])))
	}
	return nil
}

func cmdApprove(args []string) error {
	fs := flag.NewFlagSet("approve", flag.ExitOnError)
	head := fs.String("head", "", "head URL")
	_ = fs.Parse(args)
	c, err := newClient(*head)
	if err != nil {
		return err
	}
	if len(os.Args) > 1 && os.Args[1] == "pending" || fs.NArg() == 0 {
		var pend []map[string]any
		if err := c.do("GET", "/api/v1/pending", nil, &pend); err != nil {
			return err
		}
		if len(pend) == 0 {
			fmt.Println("no pending join requests")
			return nil
		}
		for _, p := range pend {
			fmt.Printf("  %v (%v) fingerprint=%v\n", p["name"], p["id"], p["fingerprint"])
		}
		if fs.NArg() == 0 {
			return nil
		}
	}
	for _, id := range fs.Args() {
		var out map[string]any
		if err := c.do("POST", "/api/v1/nodes/"+id+"/approve", nil, &out); err != nil {
			return fmt.Errorf("approve %s: %w", shortID(id), err)
		}
		fmt.Printf("approved %s\n", shortID(id))
	}
	return nil
}

func cmdLeave(args []string) error {
	fmt.Println("to remove this node: on the head run `weave nodes`, then DELETE /api/v1/nodes/<id>")
	fmt.Println("(dashboard: Nodes → no remove button yet; use the API)")
	return nil
}

func cmdRelay(args []string) error {
	fs := flag.NewFlagSet("relay", flag.ExitOnError)
	port := fs.Int("port", 8795, "listen port")
	_ = fs.Parse(args)
	srv := relay.NewServer()
	srv.Logf = func(f string, a ...any) { fmt.Printf("[relay] "+f+"\n", a...) }
	fmt.Printf("weave relay on :%d  (healthz at /healthz)\n", *port)
	return http.ListenAndServe(fmt.Sprintf(":%d", *port), srv.Handler())
}

func short(v any) string {
	s, _ := v.(string)
	if len(s) > 28 {
		return s[:27] + "…"
	}
	return s
}

func shortID(v any) string {
	s, _ := v.(string)
	if len(s) > 12 {
		return s[:12]
	}
	return s
}

func num(v any) float64 {
	switch n := v.(type) {
	case float64:
		return n
	case int:
		return float64(n)
	}
	return 0
}

func gb(b float64) string {
	if b >= 1<<30 {
		return fmt.Sprintf("%.1f GB", b/float64(1<<30))
	}
	return fmt.Sprintf("%.0f MB", b/float64(1<<20))
}

func paused(n map[string]any) string {
	if p, _ := n["paused"].(bool); p {
		return " [paused]"
	}
	return ""
}

func cmdPause(args []string) error {
	fs := flag.NewFlagSet("pause", flag.ExitOnError)
	head := fs.String("head", "", "head URL")
	_ = fs.Parse(args)
	if fs.NArg() == 0 {
		return fmt.Errorf("usage: weave %s <node-id>  (see `weave nodes`)", os.Args[1])
	}
	c, err := newClient(*head)
	if err != nil {
		return err
	}
	action := os.Args[1]
	if action != "pause" && action != "resume" {
		return fmt.Errorf("unknown action %q", action)
	}
	for _, id := range fs.Args() {
		var out map[string]any
		if err := c.do("POST", "/api/v1/nodes/"+id+"/"+action, nil, &out); err != nil {
			return fmt.Errorf("%s %s: %w", action, shortID(id), err)
		}
		fmt.Printf("%s %sd\n", shortID(id), action)
	}
	return nil
}
