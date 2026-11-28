// Package sched is the leader-side scheduler. It keeps the volatile view of
// the pool (from heartbeats), plans data jobs into chunk tasks, assigns them
// with leases, and requeues work when nodes vanish. All job state is mirrored
// into raft so another node can take over after failover.
package sched

import (
	"encoding/json"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/parithosh-varma/weave/internal/engine"
	"github.com/parithosh-varma/weave/internal/raftx"
	"github.com/parithosh-varma/weave/internal/state"
)

const (
	leaseDur   = 45 * time.Second
	nodeTTL    = 15 * time.Second
	maxAttempt = 4
)

// Assign is one unit of work offered to a node on heartbeat.
type Assign struct {
	TaskID    string          `json:"task_id"`
	JobID     string          `json:"job_id"`
	Kind      string          `json:"kind"` // map|reduce|serve-replica|serve-rpc
	MapSQL    string          `json:"map_sql,omitempty"`
	ReduceSQL string          `json:"reduce_sql,omitempty"`
	Blobs     []state.BlobRef `json:"blobs,omitempty"`
	// Sources maps blob hash -> node IDs believed to hold it.
	Sources map[string][]string `json:"sources,omitempty"`
	OutName string              `json:"out_name,omitempty"`
	MemMB   int                 `json:"mem_mb"`
	Threads int                 `json:"threads"`
	Timeout string              `json:"timeout"`
	Model   *state.ServeSpec    `json:"model,omitempty"`
}

// HeartbeatResp answers a worker heartbeat.
type HeartbeatResp struct {
	Assigns []Assign `json:"assigns"`
	Revoke  []string `json:"revoke"`
	Now     int64    `json:"now"`
}

type Scheduler struct {
	mu       sync.Mutex
	store    *raftx.Store
	selfID   string
	nodes    map[string]*state.RuntimeNode
	running  map[string]map[string]bool // node -> taskIDs it reports running
	revoke   map[string]map[string]bool // node -> taskIDs to kill
	inflight map[string]int
	paused   map[string]bool
	Logf     func(string, ...any)
}

func New(store *raftx.Store, selfID string, logf func(string, ...any)) *Scheduler {
	if logf == nil {
		logf = func(string, ...any) {}
	}
	return &Scheduler{
		store: store, selfID: selfID,
		nodes: map[string]*state.RuntimeNode{}, running: map[string]map[string]bool{},
		revoke: map[string]map[string]bool{}, inflight: map[string]int{}, Logf: logf,
	}
}

func jobKey(id string) string    { return "job/" + id }
func taskKey(j, t string) string { return "task/" + j + "/" + t }
func taskPfx(j string) string    { return "task/" + j + "/" }
func modelKey(n string) string   { return "model/" + n }

func (s *Scheduler) getJob(id string) *state.Job {
	b, ok := s.store.Get(jobKey(id))
	if !ok {
		return nil
	}
	var j state.Job
	if json.Unmarshal(b, &j) != nil {
		return nil
	}
	return &j
}

func (s *Scheduler) putJob(j *state.Job) {
	b, _ := json.Marshal(j)
	_ = s.store.Put(jobKey(j.ID), b)
}

func (s *Scheduler) putTask(t *state.Task) {
	b, _ := json.Marshal(t)
	_ = s.store.Put(taskKey(t.JobID, t.ID), b)
}

func (s *Scheduler) tasksOf(jobID string) []*state.Task {
	m := s.store.GetPrefix(taskPfx(jobID))
	out := make([]*state.Task, 0, len(m))
	for _, b := range m {
		var t state.Task
		if json.Unmarshal(b, &t) == nil {
			out = append(out, &t)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Index < out[j].Index })
	return out
}

// SubmitData validates and enqueues a data job. Inputs must already be in CAS.
func (s *Scheduler) SubmitData(name string, spec *state.DataSpec, priority int) (*state.Job, error) {
	if spec.MapSQL == "" {
		return nil, fmt.Errorf("map_sql is required")
	}
	if len(spec.Inputs) == 0 {
		return nil, fmt.Errorf("no inputs: upload files first (`weave put`)")
	}
	if spec.ChunkBytes <= 0 {
		spec.ChunkBytes = engine.DefaultChunkBytes
	}
	j := &state.Job{
		ID:   "j_" + time.Now().UTC().Format("20060102_150405") + "_" + rand4(),
		Name: name, Kind: state.JobData, State: state.JobQueued, Priority: priority,
		CreatedAt: time.Now().UTC(), Data: spec, Owner: s.selfID,
	}
	if j.Data.Output == "" {
		j.Data.Output = j.ID + "_final.parquet"
	}
	j.Event("info", fmt.Sprintf("queued with %d input blobs", len(spec.Inputs)))
	chunks := engine.PlanChunks(spec.Inputs, spec.ChunkBytes)
	j.Chunks = chunks
	j.Event("info", fmt.Sprintf("planned %d map tasks", len(chunks)))
	for i, c := range chunks {
		t := &state.Task{ID: fmt.Sprintf("%s_m%d", j.ID, i), JobID: j.ID, State: state.TaskPending, Index: i, Chunk: c,
			BytesIn: c.Bytes}
		s.putTask(t)
	}
	s.putJob(j)
	return j, nil
}

// Heartbeat registers a node and returns work for it. Called on the leader.
func (s *Scheduler) Heartbeat(n *state.RuntimeNode, running []string) HeartbeatResp {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	nc := *n
	nc.LastSeen = now
	if s.paused == nil {
		s.loadPaused()
	}
	if s.paused[n.ID] {
		nc.Paused = true
	}
	s.nodes[n.ID] = &nc
	set := map[string]bool{}
	for _, t := range running {
		set[t] = true
	}
	s.running[n.ID] = set
	// Revocations outstanding for this node.
	var revoke []string
	for t := range s.revoke[n.ID] {
		if !set[t] {
			delete(s.revoke[n.ID], t)
		} else {
			revoke = append(revoke, t)
		}
	}
	resp := HeartbeatResp{Now: now.Unix(), Revoke: revoke}
	if n.Paused || nc.Paused || !s.eligible(&nc) {
		return resp
	}
	free := int(nc.EffectiveCores()+0.5) - len(running)
	if free < 1 {
		free = 1
	}
	if free > 4 {
		free = 4 // max new tasks per heartbeat; steady trickle
	}
	for _, a := range s.pickTasks(&nc, free) {
		resp.Assigns = append(resp.Assigns, a)
	}
	return resp
}

func (s *Scheduler) eligible(n *state.RuntimeNode) bool {
	if n.Caps.OnlyWhenIdle && n.Load.IdleSeconds >= 0 && n.Load.IdleSeconds < 300 {
		return false
	}
	if n.Caps.Schedule != "" && !inSchedule(n.Caps.Schedule, time.Now()) {
		return false
	}
	return true
}

// pickTasks finds pending tasks for a node, cheapest-locality first.
func (s *Scheduler) pickTasks(n *state.RuntimeNode, limit int) []Assign {
	var out []Assign
	for _, j := range s.activeJobs() {
		if j.Kind != state.JobData || j.State == state.JobCanceled {
			continue
		}
		for _, t := range s.tasksOf(j.ID) {
			if len(out) >= limit {
				return out
			}
			if t.State != state.TaskPending {
				continue
			}
			if t.Attempts >= maxAttempt {
				continue
			}
			t.State, t.Attempts = state.TaskRunning, t.Attempts+1
			t.NodeID, t.NodeName = n.ID, n.Name
			t.StartedAt = time.Now().UTC()
			t.LeaseUntil = time.Now().Add(leaseDur)
			s.putTask(t)
			s.inflight[n.ID]++
			if j.State == state.JobQueued {
				j.State = state.JobRunning
				j.StartedAt = time.Now().UTC()
				j.Event("info", "first task started")
				s.putJob(j)
			}
			memMB := int(n.EffectiveMem() >> 20)
			if memMB > 8192 {
				memMB = 8192
			}
			as := Assign{
				TaskID: t.ID, JobID: j.ID, Kind: phaseOf(t), MapSQL: j.Data.MapSQL,
				ReduceSQL: j.Data.ReduceSQL, OutName: outName(j, t),
				MemMB:   memMB / max(1, int(n.EffectiveCores())),
				Threads: max(1, int(n.EffectiveCores())/max(1, len(out)+1)),
				Timeout: "30m",
			}
			if phaseOf(t) == "reduce" {
				// Gather finished map outputs as reduce inputs.
				var blobs []state.BlobRef
				sources := map[string][]string{}
				for _, mt := range s.tasksOf(j.ID) {
					if phaseOf(mt) != "map" || mt.State != state.TaskDone || mt.OutputHash == "" {
						continue
					}
					blobs = append(blobs, state.BlobRef{Hash: mt.OutputHash, Size: mt.BytesOut, Name: mt.ID + ".parquet"})
					if mt.NodeID != "" {
						sources[mt.OutputHash] = []string{mt.NodeID}
					}
				}
				as.Blobs, as.Sources = blobs, sources
			} else {
				as.Blobs = chunkBlobs(t)
				sources := map[string][]string{}
				for _, b := range as.Blobs {
					// Inputs were uploaded to the leader; map outputs stay where made.
					sources[b.Hash] = []string{s.selfID}
				}
				as.Sources = sources
			}
			out = append(out, as)
		}
	}
	return out
}

func chunkBlobs(t *state.Task) []state.BlobRef {
	if t.Chunk == nil {
		return nil
	}
	return t.Chunk.Blobs
}

func phaseOf(t *state.Task) string {
	if len(t.ID) > 3 && t.ID[len(t.ID)-2] == 'r' {
		return "reduce"
	}
	// reduce tasks are created with _r suffix
	for _, p := range []string{"_r"} {
		if len(t.ID) >= len(p) && t.ID[len(t.ID)-len(p):] == p {
			return "reduce"
		}
	}
	return "map"
}

func outName(j *state.Job, t *state.Task) string {
	if phaseOf(t) == "reduce" {
		return j.ID + "_final.parquet"
	}
	return fmt.Sprintf("%s_%s.parquet", j.ID, t.ID)
}

func (s *Scheduler) activeJobs() []*state.Job {
	m := s.store.GetPrefix("job/")
	var out []*state.Job
	for _, b := range m {
		var j state.Job
		if json.Unmarshal(b, &j) != nil {
			continue
		}
		if !j.State.Terminal() {
			out = append(out, &j)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Priority != out[j].Priority {
			return out[i].Priority > out[j].Priority
		}
		return out[i].CreatedAt.Before(out[j].CreatedAt)
	})
	return out
}

// Result records a finished task and advances the job.
func (s *Scheduler) Result(res TaskResult) {
	s.mu.Lock()
	defer s.mu.Unlock()
	b, ok := s.store.Get(taskKey(res.JobID, res.TaskID))
	if !ok {
		return
	}
	var t state.Task
	if json.Unmarshal(b, &t) != nil {
		return
	}
	if t.State == state.TaskDone {
		return // duplicate delivery
	}
	t.FinishedAt = time.Now().UTC()
	t.DurationMs = res.DurationMs
	if res.Error != "" {
		t.Error = res.Error
		if t.Attempts >= maxAttempt {
			t.State = state.TaskFailed
			s.putTask(&t)
			s.failJob(res.JobID, fmt.Sprintf("task %s failed %d times: %s", t.ID, t.Attempts, res.Error))
			return
		}
		t.State = state.TaskPending
		t.NodeID, t.Error = "", ""
		s.putTask(&t)
		return
	}
	t.State, t.OutputHash, t.OutputRows = state.TaskDone, res.OutputHash, res.OutputRows
	t.BytesOut = res.BytesOut
	s.putTask(&t)
	if s.inflight[t.NodeID] > 0 {
		s.inflight[t.NodeID]--
	}
	s.advance(res.JobID)
}

// advance checks whether a job's current phase is complete.
func (s *Scheduler) advance(jobID string) {
	j := s.getJob(jobID)
	if j == nil || j.State.Terminal() {
		return
	}
	tasks := s.tasksOf(jobID)
	var maps, mapsDone int
	var red *state.Task
	for _, t := range tasks {
		if phaseOf(t) == "reduce" {
			red = t
			continue
		}
		maps++
		if t.State == state.TaskDone {
			mapsDone++
		}
	}
	if red != nil {
		if red.State == state.TaskDone {
			j.State = state.JobDone
			j.FinishedAt = time.Now().UTC()
			j.Metrics = map[string]float64{"tasks": float64(len(tasks))}
			j.Event("info", fmt.Sprintf("done: %d rows in %s", red.OutputRows, j.Data.Output))
			s.putJob(j)
		}
		return
	}
	if maps > 0 && mapsDone == maps {
		// All maps done: create the reduce task.
		rt := &state.Task{ID: j.ID + "_r", JobID: j.ID, State: state.TaskPending, Index: maps}
		s.putTask(rt)
		if j.Data.ReduceSQL == "" {
			j.Event("info", "maps complete, concatenating")
		} else {
			j.Event("info", "maps complete, reducing")
		}
		s.putJob(j)
	}
}

func (s *Scheduler) failJob(id, why string) {
	j := s.getJob(id)
	if j == nil {
		return
	}
	j.State, j.Error, j.FinishedAt = state.JobFailed, why, time.Now().UTC()
	j.Event("error", why)
	s.putJob(j)
}

// Cancel marks a job canceled and revokes its running tasks.
func (s *Scheduler) Cancel(id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	j := s.getJob(id)
	if j == nil {
		return fmt.Errorf("no such job: %s", id)
	}
	if j.State.Terminal() {
		return fmt.Errorf("job %s is already %s", id, j.State)
	}
	j.State = state.JobCanceled
	j.FinishedAt = time.Now().UTC()
	j.Event("warn", "canceled by owner")
	s.putJob(j)
	for _, t := range s.tasksOf(id) {
		if t.State == state.TaskRunning && t.NodeID != "" {
			if s.revoke[t.NodeID] == nil {
				s.revoke[t.NodeID] = map[string]bool{}
			}
			s.revoke[t.NodeID][t.ID] = true
			t.State = state.TaskPending
			t.NodeID = ""
			s.putTask(t)
		}
	}
	return nil
}

// Tick requeues tasks whose lease expired or whose node is gone. Run every 2s.
func (s *Scheduler) Tick() {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	dead := map[string]bool{}
	for id, n := range s.nodes {
		if now.Sub(n.LastSeen) > nodeTTL {
			dead[id] = true
			n.Paused = true // stop assigning until it heartbeats again
		}
		if now.Sub(n.LastSeen) > 60*time.Second {
			// Gone for good (or reborn under a new id): drop from the view.
			// Tasks were already requeued above; records stay in raft.
			delete(s.nodes, id)
			delete(s.running, id)
		}
	}
	for _, j := range s.activeJobs() {
		changed := false
		for _, t := range s.tasksOf(j.ID) {
			if t.State != state.TaskRunning {
				continue
			}
			reporting := s.running[t.NodeID][t.ID]
			if dead[t.NodeID] || (!reporting && now.After(t.LeaseUntil)) {
				j.Event("warn", fmt.Sprintf("task %s lost (node %s gone or lease expired), requeueing (attempt %d)",
					t.ID, t.NodeName, t.Attempts+1))
				t.State, t.NodeID, t.Error = state.TaskPending, "", "node lost"
				s.putTask(t)
				if s.revoke[t.NodeID] == nil {
					s.revoke[t.NodeID] = map[string]bool{}
				}
				changed = true
			} else if reporting {
				t.LeaseUntil = now.Add(leaseDur)
				s.putTask(t)
			}
		}
		if changed {
			s.putJob(j)
		}
	}
}

// Nodes returns the current pool view.
func (s *Scheduler) Nodes() []*state.RuntimeNode {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]*state.RuntimeNode, 0, len(s.nodes))
	for _, n := range s.nodes {
		c := *n
		if s.paused[n.ID] {
			c.Paused = true
		}
		out = append(out, &c)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

// SetLinks records the link-quality matrix reported by a node.
func (s *Scheduler) SetLinks(id string, links map[string]state.LinkQuality) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if n, ok := s.nodes[id]; ok {
		n.Links = links
	}
}

// Job returns one job record, or nil.
func (s *Scheduler) Job(id string) *state.Job { return s.getJob(id) }

// Jobs returns all job records, newest first.
func (s *Scheduler) Jobs() []*state.Job {
	m := s.store.GetPrefix("job/")
	out := make([]*state.Job, 0, len(m))
	for _, b := range m {
		var j state.Job
		if json.Unmarshal(b, &j) == nil {
			out = append(out, &j)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].CreatedAt.After(out[j].CreatedAt) })
	return out
}

// TasksOf returns a job's tasks.
func (s *Scheduler) TasksOf(jobID string) []*state.Task { return s.tasksOf(jobID) }

// SetPaused flips the owner pause switch; paused nodes finish current work
// but receive nothing new. Persisted in raft.
func (s *Scheduler) SetPaused(id string, p bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.paused == nil {
		s.paused = map[string]bool{}
	}
	if p {
		s.paused[id] = true
		_ = s.store.Put("paused/"+id, []byte("1"))
	} else {
		delete(s.paused, id)
		_ = s.store.Delete("paused/" + id)
	}
}

func (s *Scheduler) loadPaused() {
	m := s.store.GetPrefix("paused/")
	for k := range m {
		id := k[len("paused/"):]
		if s.paused == nil {
			s.paused = map[string]bool{}
		}
		s.paused[id] = true
	}
}

type TaskResult struct {
	JobID      string
	TaskID     string
	Error      string
	OutputHash string
	OutputRows int64
	BytesOut   int64
	DurationMs int64
	Holder     string // node holding the output blob
	Port       int    // model tasks: serving port
}

func rand4() string {
	n := time.Now().UnixNano() % 46656
	const abc = "0123456789abcdefghijklmnopqrstuvwxyz"
	var b [3]byte
	for i := 2; i >= 0; i-- {
		b[i] = abc[n%36]
		n /= 36
	}
	return string(b[:])
}

func max(a, b int) int {
	if a > b {
		return a
	}
	return b
}

func inSchedule(spec string, now time.Time) bool {
	// "22:00-07:00" local time, overnight ranges supported.
	var h1, m1, h2, m2 int
	if _, err := fmt.Sscanf(spec, "%d:%d-%d:%d", &h1, &m1, &h2, &m2); err != nil {
		return true
	}
	cur := now.Hour()*60 + now.Minute()
	a, b := h1*60+m1, h2*60+m2
	if a <= b {
		return cur >= a && cur <= b
	}
	return cur >= a || cur <= b
}
