package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/parithosh-varma/weave/internal/config"
	"github.com/parithosh-varma/weave/internal/identity"
	"github.com/parithosh-varma/weave/internal/node"
	"github.com/parithosh-varma/weave/internal/relay"
)

func cmdJoin(args []string) error {
	fs := flag.NewFlagSet("join", flag.ExitOnError)
	ephemeral := fs.Bool("ephemeral", false, "opportunistic node (cloud shell, spot VM): never votes, may vanish")
	headCand := fs.Bool("head-candidate", false, "this node may hold cluster state and vote (default: worker)")
	pubPort := fs.Int("public-port", 0, "public API port for this node")
	peerPort := fs.Int("peer-port", 0, "peer transport port for this node")
	noStart := fs.Bool("no-start", false, "only write config, do not start serving")
	name := fs.String("name", "", "node name (default: hostname)")
	_ = fs.Parse(args)
	if fs.NArg() < 1 {
		return fmt.Errorf("usage: weave join <token> [--ephemeral]")
	}
	tok, err := identity.DecodeJoinToken(fs.Arg(0))
	if err != nil {
		return fmt.Errorf("bad token: %w", err)
	}
	cfg := config.Defaults()
	cfg.ClusterID, cfg.ClusterName = tok.ClusterID, tok.Cluster
	cfg.NodeID = identity.NewNodeID()
	cfg.Secret = tok.Secret
	cfg.RelayURL = tok.Relay
	cfg.HeadURL = firstSeed(tok)
	if *name != "" {
		cfg.NodeName = *name
	}
	if *ephemeral || isCloudShell() {
		cfg.Class = "ephemeral"
		cfg.Role = "worker"
		if *ephemeral {
			fmt.Println("ephemeral node: will take burst work but never vote or hold state")
		} else {
			fmt.Println("cloud shell detected: joining as an ephemeral burst node")
		}
	} else {
		// Plain joins are workers: they contribute CPU/RAM but never vote.
		// Pass --head-candidate only for machines that should hold cluster state.
		cfg.Role = "worker"
		if *headCand {
			cfg.Role = "head-candidate"
			fmt.Println("head-candidate: this node will hold replicated cluster state")
		}
	}
	id, err := identity.New(cfg.NodeID)
	if err != nil {
		return err
	}
	if err := id.Save(cfg.DataDir); err != nil {
		return err
	}
	// We know the head's identity from the token itself; record it now so
	// both --no-start and waiting joins can reach the head immediately.
	if tok.HeadID != "" {
		cfg.Seeds = []string{tok.HeadID}
		if len(tok.PeerAddrs) > 0 {
			cfg.StaticPeers = map[string][]string{tok.HeadID: tok.PeerAddrs}
		}
		if err := cfg.Save(); err != nil {
			return err
		}
	}
	csr, err := id.CSR()
	if err != nil {
		return err
	}
	enrollBody, _ := json.Marshal(map[string]any{
		"node_id": cfg.NodeID, "name": cfg.NodeName, "class": cfg.Class,
		"csr_pem": string(csr), "hw": map[string]any{}, "addrs": []string{},
		"relay_only": tok.Relay != "" && len(tok.PeerAddrs) == 0 && len(tok.Seeds) == 1,
	})
	headURLs := candidateHeadURLs(tok)
	var lastErr error
	var approved *node.EnrollResponse
	for _, base := range headURLs {
		resp, err := tryEnroll(base, tok.Secret, enrollBody)
		if err != nil {
			lastErr = err
			continue
		}
		approved = resp
		cfg.HeadURL = base
		break
	}
	if approved == nil {
		return fmt.Errorf("could not reach the head tried %d URL(s); last: %v", len(headURLs), lastErr)
	}
	if approved.Status == "denied" {
		return fmt.Errorf("head refused: %s", approved.Error)
	}
	if approved.Status == "pending" {
		fmt.Println("join request is pending: ask the owner to run `weave approve " + cfg.NodeID + "`")
		if *noStart {
			// Fleet mode: config is saved, approval + serve happen separately.
			if err := cfg.Save(); err != nil {
				return err
			}
			fmt.Println("config saved (not approved yet). run `weave serve` after approval.")
			return nil
		}
		fmt.Println("(waiting for approval…)")
		pollURLs := candidateHeadURLs(tok)
		for i := 0; i < 600; i++ {
			time.Sleep(5 * time.Second)
			for _, u := range pollURLs {
				st, err := pollEnroll(u, tok.Secret, cfg.NodeID)
				if err == nil && st == "approved" {
					approved.Status = "approved"
					// re-enroll to fetch the cert
					if r2, err := tryEnroll(u, tok.Secret, enrollBody); err == nil {
						approved = r2
					}
					break
				}
			}
			if approved.Status == "approved" {
				break
			}
		}
	}
	if approved.Status != "approved" {
		if err := cfg.Save(); err != nil {
			return err
		}
		return fmt.Errorf("not approved yet; config saved — run `weave serve` after approval")
	}
	if err := id.SetCert([]byte(approved.CertPEM), []byte(approved.CAPEM)); err != nil {
		return fmt.Errorf("bad certificate from head: %w", err)
	}
	if err := id.Save(cfg.DataDir); err != nil {
		return err
	}
	// Seeds for peer dialing: the head's node id; addrs arrive via discovery.
	cfg.Seeds = []string{approved.HeadID}
	if len(tok.PeerAddrs) > 0 {
		cfg.StaticPeers = map[string][]string{approved.HeadID: tok.PeerAddrs}
	}
	if err := cfg.Save(); err != nil {
		return err
	}
	fmt.Printf("joined %q as %s (%s)\n", tok.Cluster, cfg.NodeID, cfg.Class)
	if *noStart {
		return nil
	}
	var serveArgs []string
	if *pubPort != 0 {
		serveArgs = append(serveArgs, "--public-port", fmt.Sprint(*pubPort))
	}
	if *peerPort != 0 {
		serveArgs = append(serveArgs, "--peer-port", fmt.Sprint(*peerPort))
	}
	return cmdServe(serveArgs)
}

func firstSeed(tok *identity.JoinToken) string {
	if len(tok.Seeds) > 0 {
		return tok.Seeds[0]
	}
	if tok.Relay != "" {
		return relay.PublicURL(tok.Relay, tok.ClusterID, "")
	}
	return ""
}

func candidateHeadURLs(tok *identity.JoinToken) []string {
	var out []string
	for _, s := range tok.Seeds {
		if !strings.HasPrefix(s, "http") {
			s = "http://" + s
		}
		out = append(out, s)
	}
	if tok.Relay != "" {
		out = append(out, relay.PublicURL(tok.Relay, tok.ClusterID, ""))
	}
	return out
}

func tryEnroll(base, secret string, body []byte) (*node.EnrollResponse, error) {
	req, _ := http.NewRequest("POST", strings.TrimRight(base, "/")+"/api/v1/enroll", strings.NewReader(string(body)))
	req.Header.Set("X-Weave-Join-Secret", secret)
	req.Header.Set("content-type", "application/json")
	cl := &http.Client{Timeout: 20 * time.Second}
	resp, err := cl.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	var out node.EnrollResponse
	if err := json.Unmarshal(b, &out); err != nil {
		return nil, fmt.Errorf("HTTP %d: %s", resp.StatusCode, trunc(string(b), 200))
	}
	return &out, nil
}

func pollEnroll(base, secret, nodeID string) (string, error) {
	req, _ := http.NewRequest("GET", strings.TrimRight(base, "/")+"/api/v1/enroll/status?node="+nodeID, nil)
	req.Header.Set("X-Weave-Join-Secret", secret)
	cl := &http.Client{Timeout: 20 * time.Second}
	resp, err := cl.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	var m map[string]string
	if err := json.Unmarshal(b, &m); err != nil {
		return "", err
	}
	return m["status"], nil
}

func isCloudShell() bool {
	if os.Getenv("CLOUD_SHELL") == "true" {
		return true
	}
	h, _ := os.Hostname()
	return strings.HasPrefix(h, "cloudshell") || strings.HasPrefix(h, "cs-")
}
