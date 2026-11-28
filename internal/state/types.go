// Package state holds the durable and runtime types shared by the agent,
// scheduler, API and dashboard. Everything that must survive a head failure
// lives in the raft KV store; volatile runtime data lives in memory on the
// leader and is rebuilt from heartbeats.
package state

import (
	"time"
)

type NodeClass string

const (
	ClassPersistent NodeClass = "persistent"
	ClassEphemeral  NodeClass = "ephemeral"
)

type AccelKind string

const (
	AccelCPU   AccelKind = "cpu"
	AccelMetal AccelKind = "metal"
	AccelCUDA  AccelKind = "cuda"
	AccelROCm  AccelKind = "rocm"
)

// Accel describes one compute device. VRAM is 0 for CPU and for Metal
// (unified memory), where MemTotal of the node is the relevant budget.
type Accel struct {
	Kind  AccelKind `json:"kind"`
	Name  string    `json:"name"`
	VRAM  uint64    `json:"vram_bytes,omitempty"`
	Count int       `json:"count,omitempty"`
}

type Battery struct {
	Present  bool    `json:"present"`
	Percent  float64 `json:"percent"`
	Charging bool    `json:"charging"`
	OnAC     bool    `json:"on_ac"`
}

// Caps are the owner's politeness controls for a node.
type Caps struct {
	MaxCPUPercent int    `json:"max_cpu_percent"`          // 0 = all cores
	MaxMemBytes   uint64 `json:"max_mem_bytes,omitempty"`  // 0 = no explicit cap
	OnlyWhenIdle  bool   `json:"only_when_idle,omitempty"` // only take work when the machine is idle
	Schedule      string `json:"schedule,omitempty"`       // e.g. "22:00-07:00" (local time); empty = always
}

func (c Caps) CPUFraction(cores int) float64 {
	if c.MaxCPUPercent <= 0 || c.MaxCPUPercent >= 100 {
		return 1
	}
	return float64(c.MaxCPUPercent) / 100
}

// Durable node record (raft). One per enrolled node.
type NodeRecord struct {
	ID          string    `json:"id"`
	Name        string    `json:"name"`
	Class       NodeClass `json:"class"`
	Fingerprint string    `json:"fingerprint"`
	CertPEM     string    `json:"cert_pem"`
	Approved    bool      `json:"approved"`
	Revoked     bool      `json:"revoked"`
	Caps        Caps      `json:"caps"`
	CreatedAt   time.Time `json:"created_at"`
	Version     string    `json:"version"`
}

// Hardware is the static description reported by a node at enrollment.
type Hardware struct {
	OS         string  `json:"os"`
	Arch       string  `json:"arch"`
	Cores      int     `json:"cores"`
	MemTotal   uint64  `json:"mem_total"`
	DiskTotal  uint64  `json:"disk_total"`
	Accels     []Accel `json:"accels"`
	Hostname   string  `json:"hostname"`
	CPUModel   string  `json:"cpu_model"`
	LlamaBuild string  `json:"llama_build,omitempty"` // pinned llama.cpp commit the node runs
}

type Load struct {
	CPUPercent   float64 `json:"cpu_percent"`
	MemUsed      uint64  `json:"mem_used"`
	MemFree      uint64  `json:"mem_free"`
	DiskFree     uint64  `json:"disk_free"`
	TasksRunning int     `json:"tasks_running"`
	IdleSeconds  float64 `json:"idle_seconds"` // seconds since last user input, -1 if unknown
}

// RuntimeNode is the leader's volatile view of a node.
type RuntimeNode struct {
	ID          string    `json:"id"`
	Name        string    `json:"name"`
	Class       NodeClass `json:"class"`
	HW          Hardware  `json:"hw"`
	Addrs       []string  `json:"addrs"` // direct dial candidates, host:port
	RelayOnly   bool      `json:"relay_only"`
	Caps        Caps      `json:"caps"`
	Paused      bool      `json:"paused"`
	Load        Load      `json:"load"`
	LastSeen    time.Time `json:"last_seen"`
	Path        string    `json:"path"` // path used by the head to reach this node: lan|direct|relay|local
	Version     string    `json:"version"`
	Fingerprint string    `json:"fingerprint"`
	// Measured link quality from this node to every peer it has probed.
	Links map[string]LinkQuality `json:"links,omitempty"`
}

func (n RuntimeNode) Alive(now time.Time) bool {
	return now.Sub(n.LastSeen) < 12*time.Second
}

func (n RuntimeNode) EffectiveMem() uint64 {
	if n.Caps.MaxMemBytes > 0 && n.Caps.MaxMemBytes < n.HW.MemTotal {
		return n.Caps.MaxMemBytes
	}
	return n.HW.MemTotal
}

func (n RuntimeNode) EffectiveCores() float64 {
	c := float64(n.HW.Cores) * n.Caps.CPUFraction(n.HW.Cores)
	if c < 0.5 {
		c = 0.5
	}
	return c
}

// LinkQuality is a directed measurement between two nodes.
type LinkQuality struct {
	RTTMs     float64   `json:"rtt_ms"`
	Mbps      float64   `json:"mbps"`
	Path      string    `json:"path"` // lan|direct|relay|loopback
	UpdatedAt time.Time `json:"updated_at"`
}

func (l LinkQuality) Known() bool { return l.UpdatedAt != (time.Time{}) && l.RTTMs > 0 }

type JobKind string

const (
	JobData  JobKind = "data"
	JobServe JobKind = "serve"
)

type JobState string

const (
	JobQueued   JobState = "queued"
	JobPlanning JobState = "planning"
	JobRunning  JobState = "running"
	JobDone     JobState = "done"
	JobFailed   JobState = "failed"
	JobCanceled JobState = "canceled"
	JobDegraded JobState = "degraded" // serving with fewer replicas than requested
)

func (s JobState) Terminal() bool {
	return s == JobDone || s == JobFailed || s == JobCanceled
}

// DataSpec describes a chunk-parallel SQL job.
//
// Contract: MapSQL and ReduceSQL both read from a view named `input`.
// The map stage receives one chunk of the input; the reduce stage receives
// the union of all map outputs.
type DataSpec struct {
	Inputs       []BlobRef `json:"inputs"`
	MapSQL       string    `json:"map_sql"`
	ReduceSQL    string    `json:"reduce_sql,omitempty"`  // empty => concatenate map outputs
	Output       string    `json:"output,omitempty"`      // logical output name
	ChunkBytes   int64     `json:"chunk_bytes,omitempty"` // target chunk size (default 96 MiB)
	OutputFormat string    `json:"output_format,omitempty"`
	// PrepareOnly skips the map/reduce stages (used by benchmarks).
	PrepareOnly bool `json:"prepare_only,omitempty"`
}

// ServeSpec describes a model deployment.
type ServeSpec struct {
	Model           string   `json:"model"` // logical name exposed on /v1/models
	GGUF            string   `json:"gguf"`  // CAS blob hash of the weights
	GGUFName        string   `json:"gguf_name"`
	SizeBytes       uint64   `json:"size_bytes"`
	Mode            string   `json:"mode"` // single|replicas|sharded (chosen by planner)
	Replicas        int      `json:"replicas"`
	Nodes           []string `json:"nodes"` // chosen placement
	ContextLen      int      `json:"context_len"`
	Force           bool     `json:"force,omitempty"` // run even if the planner warns
	Plan            string   `json:"plan,omitempty"`  // human-readable explanation
	Warnings        []string `json:"warnings,omitempty"`
	EstTokensPerSec float64  `json:"est_tokens_per_sec,omitempty"`
}

type TaskState string

const (
	TaskPending  TaskState = "pending"
	TaskAssigned TaskState = "assigned"
	TaskRunning  TaskState = "running"
	TaskDone     TaskState = "done"
	TaskFailed   TaskState = "failed"
)

type Task struct {
	ID         string    `json:"id"`
	JobID      string    `json:"job_id"`
	NodeID     string    `json:"node_id"`
	State      TaskState `json:"state"`
	Index      int       `json:"index"`
	Attempts   int       `json:"attempts"`
	LeaseUntil time.Time `json:"lease_until"`
	StartedAt  time.Time `json:"started_at,omitempty"`
	FinishedAt time.Time `json:"finished_at,omitempty"`
	Error      string    `json:"error,omitempty"`
	Chunk      *Chunk    `json:"chunk,omitempty"`
	OutputHash string    `json:"output_hash,omitempty"`
	OutputRows int64     `json:"output_rows,omitempty"`
	BytesIn    int64     `json:"bytes_in,omitempty"`
	BytesOut   int64     `json:"bytes_out,omitempty"`
	DurationMs int64     `json:"duration_ms,omitempty"`
	NodeName   string    `json:"node_name,omitempty"`
}

// Chunk is one unit of data work: a set of CAS blobs to read.
type Chunk struct {
	Index int       `json:"index"`
	Blobs []BlobRef `json:"blobs"`
	Rows  int64     `json:"rows,omitempty"`
	Bytes int64     `json:"bytes,omitempty"`
}

type BlobRef struct {
	Hash string `json:"hash"`
	Size int64  `json:"size"`
	Name string `json:"name,omitempty"`
}

type Job struct {
	ID         string             `json:"id"`
	Name       string             `json:"name"`
	Kind       JobKind            `json:"kind"`
	State      JobState           `json:"state"`
	Priority   int                `json:"priority"`
	CreatedAt  time.Time          `json:"created_at"`
	StartedAt  time.Time          `json:"started_at,omitempty"`
	FinishedAt time.Time          `json:"finished_at,omitempty"`
	Error      string             `json:"error,omitempty"`
	Data       *DataSpec          `json:"data,omitempty"`
	Serve      *ServeSpec         `json:"serve,omitempty"`
	Tasks      []*Task            `json:"tasks,omitempty"`
	Chunks     []*Chunk           `json:"chunks,omitempty"`
	Metrics    map[string]float64 `json:"metrics,omitempty"`
	Events     []JobEvent         `json:"events,omitempty"`
	Owner      string             `json:"owner,omitempty"`
}

type JobEvent struct {
	At      time.Time `json:"at"`
	Level   string    `json:"level"` // info|warn|error
	Message string    `json:"message"`
}

func (j *Job) Event(level, msg string) {
	j.Events = append(j.Events, JobEvent{At: time.Now().UTC(), Level: level, Message: msg})
	if len(j.Events) > 200 {
		j.Events = j.Events[len(j.Events)-200:]
	}
}

// ModelStatus is the live state of a deployed model (volatile, leader-side).
type ModelStatus struct {
	Name       string      `json:"name"`
	Mode       string      `json:"mode"`
	State      string      `json:"state"` // starting|ready|degraded|stopped|failed
	Nodes      []ModelNode `json:"nodes"`
	Plan       string      `json:"plan"`
	Warnings   []string    `json:"warnings"`
	Endpoint   string      `json:"endpoint"`
	EstTPS     float64     `json:"est_tps"`
	StartedAt  time.Time   `json:"started_at"`
	Error      string      `json:"error,omitempty"`
	Requests   int64       `json:"requests"`
	TokensOut  int64       `json:"tokens_out"`
	Throughput float64     `json:"tok_per_sec"`
	LastError  string      `json:"last_error,omitempty"`
	Progress   *ModelProgress `json:"progress,omitempty"`
}

// ModelProgress is machine-readable deploy progress for loading bars.
// Stage is one of: planning|fetching|starting|loading|ready|failed.
type ModelProgress struct {
	Stage     string    `json:"stage"`
	Detail    string    `json:"detail,omitempty"`
	Done      int       `json:"done"`
	Total     int       `json:"total"`
	UpdatedAt time.Time `json:"updated_at"`
}

type ModelNode struct {
	NodeID    string  `json:"node_id"`
	NodeName  string  `json:"node_name"`
	Role      string  `json:"role"` // replica|shard|rpc
	State     string  `json:"state"`
	Port      int     `json:"port,omitempty"`
	Layers    float64 `json:"layers,omitempty"` // fraction of layers held
	MemBytes  uint64  `json:"mem_bytes,omitempty"`
	TokPerSec float64 `json:"tok_per_sec,omitempty"`
	Requests  int64   `json:"requests,omitempty"`
}

// ClusterInfo is the small amount of cluster-wide config kept in raft.
type ClusterInfo struct {
	ID         string    `json:"id"`
	Name       string    `json:"name"`
	CreatedAt  time.Time `json:"created_at"`
	RelayURL   string    `json:"relay_url,omitempty"`
	HeadNode   string    `json:"head_node,omitempty"`
	LlamaBuild string    `json:"llama_build,omitempty"`
}

type PendingNode struct {
	NodeRecord
	CSRPEM    string    `json:"csr_pem"`
	Addrs     []string  `json:"addrs"`
	HW        Hardware  `json:"hw"`
	SeenAt    time.Time `json:"seen_at"`
	RelayOnly bool      `json:"relay_only"`
}
