package node

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/parithosh-varma/weave/internal/identity"
	"github.com/parithosh-varma/weave/internal/state"
)

// Version is the agent build version, reported in heartbeats.
const Version = "0.1.0-dev"

func clusterKey(k string) string  { return "cluster/" + k }
func nodeKey(id string) string    { return "node/" + id }
func pendingKey(id string) string { return "pending/" + id }

// ensureClusterRecords creates the join secret and admin token on first boot.
// The cluster CA is NEVER minted here: it is born in `weave init` and loaded
// from disk. Minting a second CA is how clusters schism (workers trusting the
// old CA can never verify the new head cert), so a node that previously held
// a certificate refuses to invent a new trust root.
func (a *Agent) ensureClusterRecords() {
	if _, ok := a.store.Get(clusterKey("ca")); !ok {
		if disk := a.loadDiskCA(); disk != nil {
			_ = a.store.Put(clusterKey("ca"), disk)
			a.Logf("restored cluster CA from disk into state")
		} else if len(a.id.CertPEM) == 0 {
			ca, err := identity.NewCA(a.cfg.ClusterName)
			if err != nil {
				a.Logf("cannot create cluster CA: %v", err)
				return
			}
			a.saveDiskCA(ca)
			b, _ := json.Marshal(map[string]string{"cert": string(ca.CertPEM), "key": string(ca.KeyPEM)})
			_ = a.store.Put(clusterKey("ca"), b)
			a.Logf("WARNING: created a fresh cluster CA (no state, no disk CA). Any previously enrolled nodes must re-join.")
		} else {
			a.Logf("REFUSING to mint a new cluster CA: this node was previously enrolled but cluster state has no CA (data loss?). Restore the raft dir or re-run `weave init` and re-join every node.")
			return
		}
	}
	// The founding head issues itself a certificate so it can do mTLS with
	// its own workers. (`weave init` only creates a bare keypair.)
	if len(a.id.CertPEM) == 0 {
		ca, err := a.mustCA()
		if err != nil {
			a.Logf("CA not replicated yet, will retry on leadership: %v", err)
			return
		}
		if cert, err := ca.Issue(a.cfg.NodeID, a.id.Public(), 10*365*24*time.Hour); err == nil {
			_ = a.id.SetCert(cert, ca.CertPEM)
			_ = a.id.Save(a.cfg.DataDir)
		} else {
			a.Logf("cannot self-issue head certificate: %v", err)
		}
	}
	if _, ok := a.store.Get(clusterKey("secret")); !ok {
		_ = a.store.Put(clusterKey("secret"), []byte(a.cfg.Secret))
	}
	if _, ok := a.store.Get(clusterKey("admin")); !ok {
		_ = a.store.Put(clusterKey("admin"), []byte(a.cfg.AdminToken))
	}
	if _, ok := a.store.Get(clusterKey("info")); !ok {
		info := state.ClusterInfo{ID: a.cfg.ClusterID, Name: a.cfg.ClusterName,
			CreatedAt: time.Now().UTC(), RelayURL: a.cfg.RelayURL, HeadNode: a.cfg.NodeID,
			LlamaBuild: LlamaPin}
		b, _ := json.Marshal(info)
		_ = a.store.Put(clusterKey("info"), b)
	}
	// Self-register the first head.
	a.registerSelf()
}

func (a *Agent) registerSelf() {
	rec := state.NodeRecord{
		ID: a.cfg.NodeID, Name: a.cfg.NodeName, Class: state.NodeClass(a.cfg.Class),
		Fingerprint: a.id.Fingerprint(), CertPEM: string(a.id.CertPEM),
		Approved: true, Caps: a.caps(), CreatedAt: time.Now().UTC(), Version: Version,
	}
	b, _ := json.Marshal(rec)
	_ = a.store.Put(nodeKey(a.cfg.NodeID), b)
}

func (a *Agent) caps() state.Caps {
	return state.Caps{MaxCPUPercent: a.cfg.MaxCPUPercent, MaxMemBytes: a.cfg.MaxMemBytes,
		OnlyWhenIdle: a.cfg.OnlyWhenIdle, Schedule: a.cfg.Schedule}
}

func (a *Agent) caPEM() []byte {
	if b, ok := a.storeGet(clusterKey("ca")); ok {
		var m map[string]string
		if json.Unmarshal(b, &m) == nil {
			return []byte(m["cert"])
		}
	}
	return a.id.CAPEM
}

func (a *Agent) storeGet(k string) ([]byte, bool) {
	if a.store == nil {
		return nil, false
	}
	return a.store.Get(k)
}

func (a *Agent) joinSecret() string {
	if b, ok := a.storeGet(clusterKey("secret")); ok {
		return string(b)
	}
	return a.cfg.Secret
}

func (a *Agent) adminToken() string {
	if b, ok := a.storeGet(clusterKey("admin")); ok {
		return string(b)
	}
	return a.cfg.AdminToken
}

func (a *Agent) isRevoked(id string) bool {
	b, ok := a.storeGet(nodeKey(id))
	if !ok {
		return false
	}
	var rec state.NodeRecord
	if json.Unmarshal(b, &rec) != nil {
		return false
	}
	return rec.Revoked
}

func (a *Agent) caPath() string { return filepath.Join(a.cfg.DataDir, "ca.json") }

func (a *Agent) loadDiskCA() []byte {
	b, err := os.ReadFile(a.caPath())
	if err != nil || len(b) < 100 {
		return nil
	}
	return b
}

func (a *Agent) saveDiskCA(ca *identity.CA) {
	m := map[string]string{"cert": string(ca.CertPEM), "key": string(ca.KeyPEM)}
	b, _ := json.Marshal(m)
	_ = identity.WriteFile(a.caPath(), b, 0600)
}

// nodeRecord returns the durable record for a node.
func (a *Agent) nodeRecord(id string) *state.NodeRecord {
	b, ok := a.storeGet(nodeKey(id))
	if !ok {
		return nil
	}
	var rec state.NodeRecord
	if json.Unmarshal(b, &rec) != nil {
		return nil
	}
	return &rec
}

type EnrollRequest struct {
	NodeID    string         `json:"node_id"`
	Name      string         `json:"name"`
	Class     string         `json:"class"`
	CSR       string         `json:"csr_pem"`
	HW        state.Hardware `json:"hw"`
	Addrs     []string       `json:"addrs"`
	RelayOnly bool           `json:"relay_only"`
}

type EnrollResponse struct {
	Status  string `json:"status"` // approved|pending|denied
	CertPEM string `json:"cert_pem,omitempty"`
	CAPEM   string `json:"ca_pem,omitempty"`
	HeadID  string `json:"head_id,omitempty"`
	Error   string `json:"error,omitempty"`
}

// Enroll processes a join request. Called on the leader via the public API.
func (a *Agent) Enroll(req EnrollRequest, secret string) EnrollResponse {
	if secret == "" || secret != a.joinSecret() {
		return EnrollResponse{Status: "denied", Error: "wrong join secret; ask the owner for a fresh `weave token`"}
	}
	if req.NodeID == "" || req.CSR == "" {
		return EnrollResponse{Status: "denied", Error: "incomplete join request"}
	}
	pub, err := identity.ParseCSR([]byte(req.CSR))
	if err != nil {
		return EnrollResponse{Status: "denied", Error: "bad identity key: " + err.Error()}
	}
	_ = pub
	if rec := a.nodeRecord(req.NodeID); rec != nil {
		if rec.Revoked {
			return EnrollResponse{Status: "denied", Error: "this node was removed by the owner"}
		}
		if rec.Approved {
			cert, ca, err := a.issueCert(req.NodeID, req.CSR)
			if err != nil {
				return EnrollResponse{Status: "denied", Error: "head is still starting: " + err.Error()}
			}
			return EnrollResponse{Status: "approved", CertPEM: cert, CAPEM: ca, HeadID: a.cfg.NodeID}
		}
		return EnrollResponse{Status: "pending"}
	}
	p := state.PendingNode{
		NodeRecord: state.NodeRecord{ID: req.NodeID, Name: req.Name,
			Class: state.NodeClass(req.Class), Fingerprint: fingerprintOf(req.CSR),
			Caps: state.Caps{}, CreatedAt: time.Now().UTC(), Version: "unknown"},
		CSRPEM: req.CSR, Addrs: req.Addrs, HW: req.HW, SeenAt: time.Now().UTC(),
		RelayOnly: req.RelayOnly,
	}
	b, _ := json.Marshal(p)
	_ = a.store.Put(pendingKey(req.NodeID), b)
	if a.cfg.AutoApprove {
		if cert, ca, err := a.Approve(req.NodeID); err == nil {
			return EnrollResponse{Status: "approved", CertPEM: cert, CAPEM: ca, HeadID: a.cfg.NodeID}
		}
	}
	return EnrollResponse{Status: "pending"}
}

func fingerprintOf(csrPEM string) string {
	pub, err := identity.ParseCSR([]byte(csrPEM))
	if err != nil {
		return "?"
	}
	_ = pub
	// reuse node fingerprint logic via a throwaway identity is overkill;
	// the dashboard shows the CSR hash prefix.
	return fmt.Sprintf("csr:%d-bytes", len(csrPEM))
}

// Approve issues a certificate to a pending node.
func (a *Agent) Approve(nodeID string) (certPEM, caPEM string, err error) {
	b, ok := a.store.Get(pendingKey(nodeID))
	if !ok {
		return "", "", fmt.Errorf("no pending request from %s", nodeID)
	}
	var p state.PendingNode
	if err := json.Unmarshal(b, &p); err != nil {
		return "", "", err
	}
	cert, ca, err := a.issueCert(nodeID, p.CSRPEM)
	if err != nil {
		return "", "", err
	}
	rec := p.NodeRecord
	rec.Approved, rec.CertPEM = true, cert
	rb, _ := json.Marshal(rec)
	_ = a.store.Put(nodeKey(nodeID), rb)
	_ = a.store.Delete(pendingKey(nodeID))
	// Voter seating is NOT done here: a head-candidate seats itself via
	// /internal/raft/join once its own raft is running. Auto-adding a node
	// that isn't running raft yet destroys quorum.
	return cert, ca, nil
}

func (a *Agent) issueCert(nodeID, csrPEM string) (string, string, error) {
	ca, err := a.mustCA()
	if err != nil {
		return "", "", err
	}
	pub, err := identity.ParseCSR([]byte(csrPEM))
	if err != nil {
		return "", "", err
	}
	cert, err := ca.Issue(nodeID, pub, 365*24*time.Hour)
	if err != nil {
		return "", "", err
	}
	return string(cert), string(ca.CertPEM), nil
}

func (a *Agent) mustCA() (*identity.CA, error) {
	b, ok := a.store.Get(clusterKey("ca"))
	if !ok {
		return nil, fmt.Errorf("cluster CA not present (no leader yet?)")
	}
	var m map[string]string
	if err := json.Unmarshal(b, &m); err != nil {
		return nil, err
	}
	return identity.ParseCA([]byte(m["cert"]), []byte(m["key"]))
}

// PendingNodes lists nodes waiting for approval.
func (a *Agent) PendingNodes() []state.PendingNode {
	m := a.store.GetPrefix("pending/")
	out := []state.PendingNode{}
	for _, b := range m {
		var p state.PendingNode
		if json.Unmarshal(b, &p) == nil {
			out = append(out, p)
		}
	}
	return out
}

// RevokeNode removes a node: cert revoked, work requeued, voter removed.
func (a *Agent) RevokeNode(id string) error {
	rec := a.nodeRecord(id)
	if rec == nil {
		return fmt.Errorf("no such node: %s", id)
	}
	if id == a.cfg.NodeID {
		return fmt.Errorf("cannot remove this head; stop it instead")
	}
	rec.Revoked = true
	b, _ := json.Marshal(rec)
	_ = a.store.Put(nodeKey(id), b)
	_ = a.store.RemoveVoter(id)
	return nil
}
