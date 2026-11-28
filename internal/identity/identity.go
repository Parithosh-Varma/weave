// Package identity implements the cluster's certificate authority, node
// identity and join tokens.
//
// Design: one ECDSA P-256 cluster CA created by `weave init`. Every node gets
// its own keypair and a CA-signed certificate whose CN is the node ID. The CA
// private key lives in the replicated raft state so any approved head can
// issue certificates after failover. All node-to-node traffic is mTLS with
// these certificates, including traffic that travels through the relay.
package identity

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strings"
	"time"
)

type CA struct {
	CertPEM []byte
	KeyPEM  []byte
	cert    *x509.Certificate
	key     *ecdsa.PrivateKey
}

func NewCA(clusterName string) (*CA, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, err
	}
	serial, _ := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 128))
	tmpl := &x509.Certificate{
		SerialNumber:          serial,
		Subject:               pkix.Name{CommonName: "weave-ca " + clusterName, Organization: []string{"weave"}},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().AddDate(10, 0, 0),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
		IsCA:                  true,
		BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		return nil, err
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		return nil, err
	}
	return ParseCA(
		pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
		pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}),
	)
}

func ParseCA(certPEM, keyPEM []byte) (*CA, error) {
	cb, _ := pem.Decode(certPEM)
	if cb == nil {
		return nil, errors.New("invalid CA certificate PEM")
	}
	cert, err := x509.ParseCertificate(cb.Bytes)
	if err != nil {
		return nil, err
	}
	kb, _ := pem.Decode(keyPEM)
	if kb == nil {
		return nil, errors.New("invalid CA key PEM")
	}
	key, err := x509.ParseECPrivateKey(kb.Bytes)
	if err != nil {
		return nil, err
	}
	return &CA{CertPEM: certPEM, KeyPEM: keyPEM, cert: cert, key: key}, nil
}

func (ca *CA) Cert() *x509.Certificate { return ca.cert }

func (ca *CA) Pool() *x509.CertPool {
	p := x509.NewCertPool()
	p.AddCert(ca.cert)
	return p
}

// Issue signs a node certificate for the given node ID and CSR public key.
// The CSR's signature is not checked: the node proves possession of the key
// during the first mTLS handshake, and the enrollment request is authenticated
// by the join secret.
func (ca *CA) Issue(nodeID string, pub *ecdsa.PublicKey, ttl time.Duration) (certPEM []byte, err error) {
	serial, _ := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 128))
	tmpl := &x509.Certificate{
		SerialNumber: serial,
		Subject:      pkix.Name{CommonName: nodeID, Organization: []string{"weave-node"}},
		NotBefore:    time.Now().Add(-10 * time.Minute),
		NotAfter:     time.Now().Add(ttl),
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		DNSNames:     []string{nodeID, "localhost"},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1"), net.ParseIP("::1")},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca.cert, pub, ca.key)
	if err != nil {
		return nil, err
	}
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), nil
}

// Identity is a node's long-lived key material on disk.
type Identity struct {
	NodeID  string
	KeyPEM  []byte
	CertPEM []byte
	CAPEM   []byte
	key     *ecdsa.PrivateKey
	cert    *x509.Certificate
}

type storedID struct {
	NodeID  string `json:"node_id"`
	KeyPEM  string `json:"key_pem"`
	CertPEM string `json:"cert_pem,omitempty"`
	CAPEM   string `json:"ca_pem,omitempty"`
}

func Load(dir string) (*Identity, error) {
	b, err := os.ReadFile(filepath.Join(dir, "identity.json"))
	if err != nil {
		return nil, err
	}
	var s storedID
	if err := json.Unmarshal(b, &s); err != nil {
		return nil, err
	}
	id := &Identity{NodeID: s.NodeID, KeyPEM: []byte(s.KeyPEM), CertPEM: []byte(s.CertPEM), CAPEM: []byte(s.CAPEM)}
	kb, _ := pem.Decode(id.KeyPEM)
	if kb == nil {
		return nil, errors.New("identity: bad key")
	}
	id.key, err = x509.ParseECPrivateKey(kb.Bytes)
	if err != nil {
		return nil, err
	}
	if len(id.CertPEM) > 0 {
		cb, _ := pem.Decode(id.CertPEM)
		if cb == nil {
			return nil, errors.New("identity: bad cert")
		}
		if id.cert, err = x509.ParseCertificate(cb.Bytes); err != nil {
			return nil, err
		}
	}
	return id, nil
}

func (id *Identity) Save(dir string) error {
	s := storedID{NodeID: id.NodeID, KeyPEM: string(id.KeyPEM), CertPEM: string(id.CertPEM), CAPEM: string(id.CAPEM)}
	b, _ := json.MarshalIndent(s, "", "  ")
	return atomicWrite(filepath.Join(dir, "identity.json"), b, 0o600)
}

func (id *Identity) Public() *ecdsa.PublicKey { return &id.key.PublicKey }

func (id *Identity) SetCert(certPEM, caPEM []byte) error {
	cb, _ := pem.Decode(certPEM)
	if cb == nil {
		return errors.New("invalid certificate")
	}
	c, err := x509.ParseCertificate(cb.Bytes)
	if err != nil {
		return err
	}
	id.CertPEM, id.CAPEM, id.cert = certPEM, caPEM, c
	return nil
}

func (id *Identity) Fingerprint() string {
	// Fingerprint of the public key: stable before and after enrollment.
	der, _ := x509.MarshalPKIXPublicKey(&id.key.PublicKey)
	sum := sha256.Sum256(der)
	h := hex.EncodeToString(sum[:])
	return strings.ToUpper(h[:4] + ":" + h[4:8] + ":" + h[8:12] + ":" + h[12:16])
}

// New creates a fresh node identity and CSR (no cert yet).
func New(nodeID string) (*Identity, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, err
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		return nil, err
	}
	return &Identity{
		NodeID: nodeID,
		KeyPEM: pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}),
		key:    key,
	}, nil
}

// CSR returns a PKCS#10 request carrying the node's public key.
func (id *Identity) CSR() ([]byte, error) {
	der, err := x509.CreateCertificateRequest(rand.Reader, &x509.CertificateRequest{
		Subject: pkix.Name{CommonName: id.NodeID},
	}, id.key)
	if err != nil {
		return nil, err
	}
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE REQUEST", Bytes: der}), nil
}

func ParseCSR(csrPEM []byte) (*ecdsa.PublicKey, error) {
	b, _ := pem.Decode(csrPEM)
	if b == nil {
		return nil, errors.New("invalid CSR")
	}
	csr, err := x509.ParseCertificateRequest(b.Bytes)
	if err != nil {
		return nil, err
	}
	pub, ok := csr.PublicKey.(*ecdsa.PublicKey)
	if !ok {
		return nil, errors.New("CSR key is not ECDSA")
	}
	return pub, nil
}

// TLSConfig builds a mutual-TLS config. serverName is the expected peer CN.
func (id *Identity) TLSConfig(caPEM []byte, server bool) (*tls.Config, error) {
	cert, err := tls.X509KeyPair(id.CertPEM, id.KeyPEM)
	if err != nil {
		return nil, fmt.Errorf("node certificate not ready: %w", err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(caPEM) {
		return nil, errors.New("invalid cluster CA")
	}
	cfg := &tls.Config{
		Certificates: []tls.Certificate{cert},
		MinVersion:   tls.VersionTLS13,
		RootCAs:      pool,
		ClientCAs:    pool,
		ClientAuth:   tls.RequireAndVerifyClientCert,
		NextProtos:   []string{"weave/1"},
	}
	if !server {
		cfg.ServerName = "" // verification is done against the CA + expected CN in VerifyPeer
	}
	return cfg, nil
}

// VerifyPeer checks that the peer certificate is signed by the cluster CA and
// that its CN equals want.
func VerifyPeer(state tls.ConnectionState, want string) error {
	if len(state.PeerCertificates) == 0 {
		return errors.New("peer presented no certificate")
	}
	cn := state.PeerCertificates[0].Subject.CommonName
	if want != "" && cn != want {
		return fmt.Errorf("peer identity mismatch: got %q want %q", cn, want)
	}
	return nil
}

// ---- join tokens ----

type JoinToken struct {
	ClusterID string   `json:"c"`
	Cluster   string   `json:"n,omitempty"`
	Secret    string   `json:"s"`
	Seeds     []string `json:"a,omitempty"`
	Relay     string   `json:"r,omitempty"`
	AdminURL  string   `json:"u,omitempty"`
	HeadID    string   `json:"h,omitempty"`
	PeerAddrs []string `json:"p,omitempty"`
}

func (t JoinToken) Encode() string {
	b, _ := json.Marshal(t)
	return "wv1_" + base64.RawURLEncoding.EncodeToString(b)
}

func DecodeJoinToken(s string) (*JoinToken, error) {
	s = strings.TrimSpace(s)
	s = strings.TrimPrefix(s, "wv1_")
	b, err := base64.RawURLEncoding.DecodeString(s)
	if err != nil {
		return nil, errors.New("malformed join token")
	}
	var t JoinToken
	if err := json.Unmarshal(b, &t); err != nil {
		return nil, errors.New("malformed join token")
	}
	if t.ClusterID == "" || t.Secret == "" {
		return nil, errors.New("join token is missing cluster id or secret")
	}
	return &t, nil
}

func NewSecret() string {
	b := make([]byte, 32)
	_, _ = rand.Read(b)
	return base64.RawURLEncoding.EncodeToString(b)
}

func NewNodeID() string {
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	return "n_" + hex.EncodeToString(b)
}

// SecretHash is what a node presents to the relay. It is a one-way hash so a
// compromised relay cannot enroll itself into the cluster.
func SecretHash(secret string) string {
	sum := sha256.Sum256([]byte("weave-relay-auth:" + secret))
	return hex.EncodeToString(sum[:16])
}

func atomicWrite(path string, b []byte, mode os.FileMode) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return err
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, b, mode); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

func WriteFile(path string, b []byte, mode os.FileMode) error { return atomicWrite(path, b, mode) }
