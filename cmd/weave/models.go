package main

import (
	"flag"
	"fmt"
	"os"
	"time"
)

func cmdServeModel(args []string) error {
	// Accept flags in any position: Go's flag package stops at the first
	// positional, silently dropping flags after the file. Hoist them first.
	args = hoistFlags(args, map[string]bool{"name": true, "replicas": true, "ctx": true, "force": false, "head": true})
	fs := flag.NewFlagSet("serve-model", flag.ExitOnError)
	head := fs.String("head", "", "head URL")
	name := fs.String("name", "", "model name for /v1 (default: file base)")
	replicas := fs.Int("replicas", 0, "force N replicas (default: planner decides)")
	ctxLen := fs.Int("ctx", 4096, "context length")
	force := fs.Bool("force", false, "run even if the planner warns it will be slow")
	_ = fs.Parse(args)
	if fs.NArg() == 0 {
		return fmt.Errorf("usage: weave serve-model <model.gguf> --name NAME [--replicas N] [--force]")
	}
	path := fs.Arg(0)
	mname := *name
	if mname == "" {
		mname = baseNoExt(path)
	}
	c, err := newClient(*head)
	if err != nil {
		return err
	}
	fmt.Printf("uploading %s…\n", path)
	hash, size, err := putFile(c, path)
	if err != nil {
		return err
	}
	fmt.Printf("weights %s (%s)\n", hash[:12], gb(float64(size)))
	var st map[string]any
	err = c.do("POST", "/api/v1/models", map[string]any{
		"name": mname, "gguf": hash, "gguf_name": baseName(path),
		"size_bytes": size, "replicas": *replicas, "context_len": *ctxLen, "force": *force,
	}, &st)
	if err != nil {
		if isPlanWarning(err) {
			fmt.Printf("\n%s\n", err)
			return fmt.Errorf("aborted: re-run with --force to serve anyway")
		}
		return err
	}
	fmt.Printf("model %q serving (%s). endpoint: %s/v1 (model=%s)\n", mname, st["mode"], c.base, mname)
	if w, ok := st["warnings"].([]any); ok && len(w) > 0 {
		for _, x := range w {
			fmt.Printf("warning: %v\n", x)
		}
	}
	fmt.Printf("plan: %v\n", st["plan"])
	return nil
}

func isPlanWarning(err error) bool {
	return err != nil && (contains(err.Error(), "planner warns") || contains(err.Error(), "will be slow"))
}

func contains(s, sub string) bool {
	return len(s) >= len(sub) && (func() bool {
		for i := 0; i+len(sub) <= len(s); i++ {
			if s[i:i+len(sub)] == sub {
				return true
			}
		}
		return false
	}())
}

func cmdModels(args []string) error {
	fs := flag.NewFlagSet("models", flag.ExitOnError)
	head := fs.String("head", "", "head URL")
	_ = fs.Parse(args)
	c, err := newClient(*head)
	if err != nil {
		return err
	}
	var models []map[string]any
	if err := c.do("GET", "/api/v1/models", nil, &models); err != nil {
		return err
	}
	if len(models) == 0 {
		fmt.Println("no models serving. try: weave serve-model <file.gguf> --name NAME")
		return nil
	}
	for _, m := range models {
		nodes, _ := m["nodes"].([]any)
		var nn []string
		for _, n := range nodes {
			nm, _ := n.(map[string]any)
			nn = append(nn, fmt.Sprint(nm["node_name"]))
		}
		fmt.Printf("%-20s %-8s %-9s est %.0f tok/s  [%s]\n", m["name"], m["mode"], m["state"], num(m["est_tps"]), join(nn, ","))
		if w, ok := m["warnings"].([]any); ok {
			for _, x := range w {
				fmt.Printf("  warning: %v\n", x)
			}
		}
	}
	return nil
}

func cmdStopModel(args []string) error {
	fs := flag.NewFlagSet("stop-model", flag.ExitOnError)
	head := fs.String("head", "", "head URL")
	_ = fs.Parse(args)
	if fs.NArg() == 0 {
		return fmt.Errorf("usage: weave stop-model <name>")
	}
	c, err := newClient(*head)
	if err != nil {
		return err
	}
	var out map[string]any
	if err := c.do("DELETE", "/api/v1/models/"+fs.Arg(0), nil, &out); err != nil {
		return err
	}
	fmt.Println("stopped")
	return nil
}

func baseNoExt(p string) string {
	b := baseName(p)
	for i := len(b) - 1; i >= 0; i-- {
		if b[i] == '.' {
			return b[:i]
		}
	}
	return b
}

func baseName(p string) string {
	for i := len(p) - 1; i >= 0; i-- {
		if p[i] == '/' {
			return p[i+1:]
		}
	}
	return p
}

func join(s []string, sep string) string {
	out := ""
	for i, v := range s {
		if i > 0 {
			out += sep
		}
		out += v
	}
	return out
}

var _ = time.Now
var _ = os.Args
