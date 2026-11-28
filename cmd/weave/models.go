package main

import (
	"flag"
	"fmt"
	"net/http"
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
	hashOnly := fs.String("hash", "", "serve a blob already in the cluster store (skips upload)")
	replicas := fs.Int("replicas", 0, "force N replicas (default: planner decides)")
	ctxLen := fs.Int("ctx", 4096, "context length")
	force := fs.Bool("force", false, "run even if the planner warns it will be slow")
	_ = fs.Parse(args)
	if fs.NArg() == 0 && *hashOnly == "" {
		return fmt.Errorf("usage: weave serve-model <model.gguf> --name NAME [--replicas N] [--force]\n   or: weave serve-model --hash <blob> --name NAME [...] (blob already in store)")
	}
	path := fs.Arg(0)
	mname := *name
	if mname == "" {
		if *hashOnly != "" {
			mname = (*hashOnly)[:12]
		} else {
			mname = baseNoExt(path)
		}
	}
	c, err := newClient(*head)
	if err != nil {
		return err
	}
	// Deploying means fetching hundreds of MB over relay links plus model
	// load: allow up to 30 minutes for the call (progress is visible via
	// `weave models` / the dashboard while it runs).
	c.http.Timeout = 30 * time.Minute
	var hash string
	var size int64
	var ggufName string
	if *hashOnly != "" {
		hash = *hashOnly
		ggufName = mname + ".gguf"
		// The blob is already in the store; just read its size.
		req, _ := http.NewRequest("HEAD", c.base+"/api/v1/blobs/"+hash, nil)
		req.Header.Set("Authorization", "Bearer "+c.token)
		resp, err := c.http.Do(req)
		if err != nil || resp.StatusCode != 200 {
			return fmt.Errorf("blob %s is not on the head; upload the file first", hash[:12])
		}
		resp.Body.Close()
		fmt.Sscanf(resp.Header.Get("X-Weave-Blob-Size"), "%d", &size)
		fmt.Printf("weights %s (%s, already in store)\n", hash[:12], gb(float64(size)))
	} else {
		fmt.Printf("uploading %s…\n", path)
		var err error
		hash, size, err = putFile(c, path)
		if err != nil {
			return err
		}
		ggufName = baseName(path)
		fmt.Printf("weights %s (%s)\n", hash[:12], gb(float64(size)))
	}
	var st map[string]any
	err = c.do("POST", "/api/v1/models", map[string]any{
		"name": mname, "gguf": hash, "gguf_name": ggufName,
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
