package config

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"runtime"
)

type Config struct {
	DataDir       string              `json:"data_dir"`
	NodeID        string              `json:"node_id"`
	NodeName      string              `json:"node_name"`
	ClusterID     string              `json:"cluster_id"`
	ClusterName   string              `json:"cluster_name"`
	Secret        string              `json:"secret"`
	AdminToken    string              `json:"admin_token"`
	RelayURL      string              `json:"relay_url,omitempty"`
	Seeds         []string            `json:"seeds,omitempty"`
	HeadURL       string              `json:"head_url,omitempty"`
	StaticPeers   map[string][]string `json:"static_peers,omitempty"`
	Role          string              `json:"role"` // head-candidate | worker
	Class         string              `json:"class"`
	PublicPort    int                 `json:"public_port"`
	InternalPort  int                 `json:"internal_port"`
	PeerPort      int                 `json:"peer_port"`
	RaftPort      int                 `json:"raft_port"`
	Discovery     bool                `json:"discovery"`
	AutoApprove   bool                `json:"auto_approve"`
	MaxCPUPercent int                 `json:"max_cpu_percent"`
	MaxMemBytes   uint64              `json:"max_mem_bytes,omitempty"`
	OnlyWhenIdle  bool                `json:"only_when_idle"`
	Schedule      string              `json:"schedule,omitempty"`
	LlamaDir      string              `json:"llama_dir,omitempty"`
	DuckDB        string              `json:"duckdb,omitempty"`
	BlobDir       string              `json:"blob_dir,omitempty"`
}

func Defaults() Config {
	home, _ := os.UserHomeDir()
	dir := filepath.Join(home, ".weave")
	return Config{
		DataDir:       dir,
		Role:          "head-candidate",
		Class:         "persistent",
		PublicPort:    8787,
		InternalPort:  8788,
		PeerPort:      8790,
		RaftPort:      8791,
		Discovery:     true,
		NodeName:      hostname(),
		MaxCPUPercent: 0,
	}
}

func hostname() string {
	h, err := os.Hostname()
	if err != nil {
		return runtime.GOOS + "-node"
	}
	return h
}

func (c *Config) Path() string { return filepath.Join(c.DataDir, "config.json") }

func Load() (*Config, error) {
	home, _ := os.UserHomeDir()
	p := filepath.Join(home, ".weave", "config.json")
	b, err := os.ReadFile(p)
	if err != nil {
		return nil, err
	}
	var c Config
	if err := json.Unmarshal(b, &c); err != nil {
		return nil, err
	}
	if c.DataDir == "" {
		c.DataDir = filepath.Join(home, ".weave")
	}
	if c.LlamaDir == "" {
		c.LlamaDir = filepath.Join(c.DataDir, "llama", "current")
	}
	if c.BlobDir == "" {
		c.BlobDir = filepath.Join(c.DataDir, "blobs")
	}
	return &c, nil
}

func (c *Config) Save() error {
	if err := os.MkdirAll(c.DataDir, 0o700); err != nil {
		return err
	}
	b, _ := json.MarshalIndent(c, "", "  ")
	tmp := c.Path() + ".tmp"
	if err := os.WriteFile(tmp, b, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, c.Path())
}

func (c *Config) Validate() error {
	if c.NodeID == "" {
		return errors.New("node id is missing; run `weave init` or `weave join` first")
	}
	if c.ClusterID == "" {
		return errors.New("cluster id is missing; run `weave init` or `weave join` first")
	}
	return nil
}

// HeadAPI is the public API base URL for this node.
func (c *Config) HeadAPI() string {
	if c.HeadURL != "" {
		return c.HeadURL
	}
	return "http://127.0.0.1:8787"
}
