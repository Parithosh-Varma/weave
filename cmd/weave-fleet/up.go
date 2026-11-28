package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/parithosh-varma/weave/internal/config"
)

func cmdUp(args []string) error {
	fs := flag.NewFlagSet("up", flag.ExitOnError)
	token := fs.String("join", "", "join token from `weave token` (required)")
	fresh := fs.Bool("fresh", false, "wipe remote identity/config first (re-enroll as new nodes)")
	_ = fs.Parse(args)
	if *token == "" {
		return fmt.Errorf("usage: weave-fleet up --join <token>")
	}
	cfg, err := config.Load()
	if err != nil {
		return fmt.Errorf("no local cluster config: %w", err)
	}
	f, err := loadFleet()
	if err != nil {
		return err
	}
	if len(f.Shells) == 0 {
		return fmt.Errorf("no shells registered; see `weave-fleet add`")
	}
	head := &headClient{base: cfg.HeadAPI(), token: cfg.AdminToken}
	for _, s := range f.Shells {
		fmt.Printf("=== %s (%s)\n", s.Name, s.Account)
		if err := provisionShell(&s, *token, head, *fresh); err != nil {
			fmt.Printf("FAILED: %v\n", err)
			continue
		}
		fmt.Printf("%s: serving\n", s.Name)
	}
	return nil
}

type headClient struct {
	base, token string
}

func (h *headClient) approveAll() error {
	var pend []map[string]any
	if err := h.get("/api/v1/pending", &pend); err != nil {
		return err
	}
	for _, p := range pend {
		id, _ := p["id"].(string)
		var out map[string]any
		if err := h.post("/api/v1/nodes/"+id+"/approve", nil, &out); err != nil {
			fmt.Printf("  approve %s: %v\n", shortID(id), err)
			continue
		}
		fmt.Printf("  approved %s (%v)\n", shortID(id), p["name"])
	}
	return nil
}

func (h *headClient) get(path string, out any) error        { return h.do("GET", path, nil, out) }
func (h *headClient) post(path string, body, out any) error { return h.do("POST", path, body, out) }

func (h *headClient) do(method, path string, body, out any) error {
	var rdr io.Reader
	if body != nil {
		b, _ := json.Marshal(body)
		rdr = bytes.NewReader(b)
	}
	req, err := http.NewRequest(method, h.base+path, rdr)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+h.token)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if resp.StatusCode >= 300 {
		return fmt.Errorf("HTTP %d: %s", resp.StatusCode, truncStr(string(b), 200))
	}
	if out != nil {
		return json.Unmarshal(b, out)
	}
	return nil
}

func provisionShell(s *Shell, token string, head *headClient, fresh bool) error {
	// 0. Stop any previous agent (a running binary cannot be overwritten).
	_, _ = s.SSH(s.Env() + "pkill -f '[w]eave serve'; pkill -f '[w]eave join'; sleep 1; echo stopped")
	if fresh {
		// Ephemeral nodes are cattle: wipe identity so they re-enroll
		// against the current CA instead of presenting a stale one.
		_, _ = s.SSH(s.Env() + "rm -rf ~/.weave/identity.json ~/.weave/config.json ~/.weave/raft; echo wiped")
	}
	// 1. Detect arch.
	out, err := s.SSH("uname -m")
	if err != nil {
		return fmt.Errorf("unreachable: %w", err)
	}
	arch := "amd64"
	if strings.Contains(out, "aarch64") || strings.Contains(out, "arm64") {
		arch = "arm64"
	}
	fmt.Printf("  arch: linux/%s\n", arch)

	// 2. Build (or reuse) the agent binary for that arch.
	binDir, _ := os.MkdirTemp("", "fleet")
	defer os.RemoveAll(binDir)
	weaveBin := filepath.Join(binDir, "weave")
	fmt.Printf("  building agent (linux/%s)…\n", arch)
	cmd := exec.Command("go", "build", "-o", weaveBin, "./cmd/weave")
	cmd.Dir = repoRoot()
	cmd.Env = append(os.Environ(), "GOOS=linux", "GOARCH="+arch)
	if out, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("build: %v\n%s", err, out)
	}

	// 3. Stage duckdb.
	home, _ := os.UserHomeDir()
	duck := filepath.Join(home, ".weave", "duckdb", "linux-"+arch, "duckdb")
	if _, err := os.Stat(duck); err != nil {
		return fmt.Errorf("duckdb linux-%s not staged in ~/.weave/duckdb; fetch it first", arch)
	}

	// 4. Copy everything up (binaries live in $HOME so they survive sleep).
	if _, err := s.SSH(s.Env() + "mkdir -p ~/.weave/bin"); err != nil {
		return err
	}
	skipAgent := false
	if !fresh {
		// Skip re-upload when the remote binary is identical.
		if out, err := s.SSH(s.Env() + "sha256sum ~/.weave/bin/weave 2>/dev/null | cut -d' ' -f1"); err == nil {
			if lh, err := fileSHA256(weaveBin); err == nil && strings.TrimSpace(out) == lh {
				fmt.Printf("  agent binary unchanged, skipping upload\n")
				skipAgent = true
			}
		}
	}
	if !skipAgent {
		fmt.Printf("  uploading agent (%d MB)…\n", fileSize(weaveBin)>>20)
		if err := s.SCP(weaveBin, s.Remote("~/.weave/bin/weave")); err != nil {
			return fmt.Errorf("scp weave: %w", err)
		}
	}
	if _, err := s.SSH(s.Env() + "test -x ~/.weave/bin/duckdb || echo NEED_DUCKDB"); err != nil {
		return err
	}
	fmt.Printf("  uploading duckdb (%d MB)…\n", fileSize(duck)>>20)
	if err := s.SCP(duck, s.Remote("~/.weave/bin/duckdb")); err != nil {
		return fmt.Errorf("scp duckdb: %w", err)
	}
	if _, err := s.SSH(s.Env() + "chmod +x ~/.weave/bin/weave ~/.weave/bin/duckdb && ~/.weave/bin/weave version"); err != nil {
		return fmt.Errorf("remote verify: %w", err)
	}

	// 5. Join in the background: it blocks waiting for approval, then
	// fetches its certificate and serves by itself. One keypair, one
	// enroll per node — no split-brain cert fetching.
	joinCmd := fmt.Sprintf(s.Env()+"PATH=$HOME/.weave/bin:$PATH nohup ~/.weave/bin/weave join --ephemeral '%s' > ~/.weave/agent.log 2>&1 & sleep 10; tail -4 ~/.weave/agent.log", token)
	fmt.Printf("  joining (will approve shortly)…\n")
	if out, err := s.SSH(joinCmd); err != nil {
		return fmt.Errorf("join: %w\n%s", err, out)
	} else {
		fmt.Printf("  %s\n", strings.TrimSpace(out))
	}
	time.Sleep(5 * time.Second)
	fmt.Printf("  approving…\n")
	if err := head.approveAll(); err != nil {
		return fmt.Errorf("approve: %w", err)
	}
	return nil
}

func fileSHA256(p string) (string, error) {
	f, err := os.Open(p)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func repoRoot() string {
	if r := os.Getenv("WEAVE_REPO"); r != "" {
		return r
	}
	home, _ := os.UserHomeDir()
	return filepath.Join(home, "Downloads", "CLUSTER")
}

func fileSize(p string) int64 {
	fi, err := os.Stat(p)
	if err != nil {
		return 0
	}
	return fi.Size()
}

func shortID(s string) string {
	if len(s) > 12 {
		return s[:12]
	}
	return s
}

func truncStr(s string, n int) string {
	if len(s) > n {
		return s[:n] + "…"
	}
	return s
}
