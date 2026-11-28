package main

// `weave bench` — the leftover benchmarking suite (crew RESILIENCE).
//
//   weave bench data [--files N] [--size-mb M] [--t1 SQL] [--t2-map SQL] [--t2-reduce SQL]
//                    [--timeout D] [--throttle-mbps X] [--throttle-node ID] [--dry-run]
//   weave bench models [--model NAME] [--concurrency C] [--requests R] [--prompt S]
//                      [--max-tokens N] [--timeout D] [--dry-run]
//
// data: generates N deterministic CSV files of ~M MB, uploads them with
// `put`, then runs two data jobs against the existing jobs API:
//   T1 = map-only scan (default: SELECT COUNT(*) FROM input), no reduce.
//   T2 = map + reduce aggregation (default: per-group sums + rollup).
// Prints a table with upload throughput and per-job duration/state.
//
// models: fires R POST /v1/chat/completions at concurrency C against the
// existing OpenAI-compatible endpoint and prints per-request latency plus
// aggregate completion tok/s (from usage.completion_tokens when reported).
//
// --dry-run prints the plan without uploading, submitting, or prompting.
// Heavy runs belong to crews A/B; this command only owns the harness.
// --throttle-mbps (with --throttle-node, default: every peer in state) sets
// the link-throttle API for the duration of the run and clears it after,
// to produce honest numbers on bad networks. Only affects newly established
// peer streams, so treat throttled numbers as approximate.

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
)

func cmdBench(args []string) error {
	if len(args) == 0 || args[0] == "-h" || args[0] == "--help" || args[0] == "help" {
		benchUsage()
		if len(args) == 0 {
			return fmt.Errorf("usage: weave bench <data|models> [flags]")
		}
		return nil
	}
	switch args[0] {
	case "data":
		return cmdBenchData(args[1:])
	case "models":
		return cmdBenchModels(args[1:])
	default:
		benchUsage()
		return fmt.Errorf("unknown bench target %q (want data|models)", args[0])
	}
}

func benchUsage() {
	fmt.Println(`weave bench — cluster benchmarking harness.

  weave bench data [--files 4] [--size-mb 8] [--timeout 20m] [--dry-run]
      upload N generated CSVs, run T1 (scan) + T2 (group-by+reduce), print table
  weave bench models [--model NAME] [--concurrency 4] [--requests 16] [--dry-run]
      concurrent /v1/chat/completions, print latency + tok/s

  data flags accept --t1, --t2-map, --t2-reduce to override the SQL templates,
  and --throttle-mbps N [--throttle-node ID] to cap a peer link for the run.`)
}

// ---- data bench ----

func cmdBenchData(args []string) error {
	fs := flag.NewFlagSet("bench data", flag.ExitOnError)
	head := fs.String("head", "", "head URL")
	files := fs.Int("files", 4, "generated CSV files to upload")
	sizeMB := fs.Int("size-mb", 8, "approx MB per generated file")
	t1 := fs.String("t1", "SELECT COUNT(*) AS n FROM input", "T1 map SQL (scan)")
	t2map := fs.String("t2-map", "SELECT grp, SUM(val) AS s, COUNT(*) AS n FROM input GROUP BY grp", "T2 map SQL")
	t2reduce := fs.String("t2-reduce", "SELECT grp, SUM(s) AS total, SUM(n) AS rows FROM input GROUP BY grp ORDER BY grp", "T2 reduce SQL")
	timeout := fs.Duration("timeout", 20*time.Minute, "max wait per job")
	throttle := fs.Float64("throttle-mbps", 0, "cap peer link(s) at N Mbit/s for the run (0 = off)")
	throttleNode := fs.String("throttle-node", "", "peer to throttle (default: every known peer)")
	dry := fs.Bool("dry-run", false, "print the plan without uploading or submitting")
	_ = fs.Parse(args)

	if *files <= 0 || *sizeMB <= 0 {
		return fmt.Errorf("--files and --size-mb must be positive")
	}
	c, err := newClient(*head)
	if err != nil {
		return err
	}
	totalMB := *files * *sizeMB
	fmt.Printf("bench data: %d files x ~%d MB (~%d MB), T1 scan + T2 group-by%s\n",
		*files, *sizeMB, totalMB, map[bool]string{true: " [dry-run]", false: ""}[*dry])
	fmt.Printf("  T1 map: %s\n  T2 map: %s\n  T2 reduce: %s\n", *t1, *t2map, *t2reduce)
	if *dry {
		fmt.Println("dry-run: would generate CSVs in $TMPDIR, upload via PUT /api/v1/blobs,")
		fmt.Println("dry-run: then POST /api/v1/jobs twice (T1 map-only, T2 map+reduce) and poll to done.")
		if *throttle > 0 {
			fmt.Printf("dry-run: would set throttle %.1f Mbps on %s, cleared at end.\n",
				*throttle, orDefault(*throttleNode, "every peer"))
		}
		return nil
	}

	// Optional link throttle for the duration of the run.
	if *throttle > 0 {
		targets, err := throttleTargets(c, *throttleNode)
		if err != nil {
			return err
		}
		for _, id := range targets {
			var out map[string]any
			if err := c.do("POST", "/api/v1/nodes/"+id+"/throttle",
				map[string]any{"mbps": *throttle}, &out); err != nil {
				return fmt.Errorf("throttle %s: %w", shortID(id), err)
			}
			fmt.Printf("  throttled %s to %.1f Mbps (cleared at end)\n", shortID(id), *throttle)
		}
		defer func() {
			for _, id := range targets {
				var out map[string]any
				_ = c.do("POST", "/api/v1/nodes/"+id+"/throttle", map[string]any{"mbps": 0}, &out)
			}
		}()
	}

	// Generate + upload.
	dir, err := os.MkdirTemp("", "weave-bench")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	type ref struct {
		Hash string `json:"hash"`
		Size int64  `json:"size"`
		Name string `json:"name"`
	}
	var inputs []ref
	upStart := time.Now()
	var upBytes int64
	for i := 0; i < *files; i++ {
		p := filepath.Join(dir, fmt.Sprintf("bench-%02d.csv", i))
		if err := genBenchCSV(p, *sizeMB<<20, int64(i)); err != nil {
			return err
		}
		hash, size, err := putFile(c, p)
		if err != nil {
			return fmt.Errorf("put %s: %w", p, err)
		}
		inputs = append(inputs, ref{hash, size, filepath.Base(p)})
		upBytes += size
	}
	upDur := time.Since(upStart)

	// Submit T1 (map-only) and T2 (map+reduce).
	t1id, err := submitBenchJob(c, "bench T1 scan", inputs, *t1, "")
	if err != nil {
		return fmt.Errorf("submit T1: %w", err)
	}
	t2id, err := submitBenchJob(c, "bench T2 group-by", inputs, *t2map, *t2reduce)
	if err != nil {
		return fmt.Errorf("submit T2: %w", err)
	}
	t1res, err := pollBenchJob(c, t1id, *timeout)
	if err != nil {
		return fmt.Errorf("T1: %w", err)
	}
	t2res, err := pollBenchJob(c, t2id, *timeout)
	if err != nil {
		return fmt.Errorf("T2: %w", err)
	}

	// Table.
	fmt.Printf("\n%-8s %-10s %-12s %-10s %-10s %s\n", "job", "state", "duration", "tasks", "rows_out", "id")
	printBenchRow("upload", "done", upDur.Round(time.Millisecond).String(), fmt.Sprintf("%d files", *files),
		fmt.Sprintf("%.1f MB/s", float64(upBytes)/upDur.Seconds()/1e6), "-")
	printBenchRow("T1", t1res.state, t1res.dur.Round(time.Millisecond).String(), fmt.Sprintf("%d/%d done", t1res.done, t1res.total),
		fmt.Sprint(t1res.rows), shortID(t1id))
	printBenchRow("T2", t2res.state, t2res.dur.Round(time.Millisecond).String(), fmt.Sprintf("%d/%d done", t2res.done, t2res.total),
		fmt.Sprint(t2res.rows), shortID(t2id))
	return nil
}

type benchJobRes struct {
	state string
	dur   time.Duration
	done  int
	total int
	rows  int64
}

func submitBenchJob(c *client, name string, inputs any, mapSQL, reduceSQL string) (string, error) {
	var job map[string]any
	err := c.do("POST", "/api/v1/jobs", map[string]any{
		"name": name,
		"data": map[string]any{
			"inputs": inputs, "map_sql": mapSQL, "reduce_sql": reduceSQL,
			"chunk_bytes": 96 << 20, "output_format": "parquet",
		},
	}, &job)
	if err != nil {
		return "", err
	}
	id, _ := job["id"].(string)
	fmt.Printf("  submitted %s (%s)\n", name, shortID(id))
	return id, nil
}

func pollBenchJob(c *client, id string, timeout time.Duration) (benchJobRes, error) {
	start := time.Now()
	for {
		var detail map[string]any
		if err := c.do("GET", "/api/v1/jobs/"+id, nil, &detail); err != nil {
			return benchJobRes{}, err
		}
		j, _ := detail["job"].(map[string]any)
		st, _ := j["state"].(string)
		if st == "done" || st == "failed" || st == "canceled" {
			tasks, _ := detail["tasks"].([]any)
			var done int
			var rows int64
			for _, t := range tasks {
				tm, _ := t.(map[string]any)
				if tm["state"] == "done" {
					done++
				}
				if n, ok := tm["output_rows"].(float64); ok {
					rows += int64(n)
				}
			}
			return benchJobRes{st, time.Since(start), done, len(tasks), rows}, nil
		}
		if time.Since(start) > timeout {
			return benchJobRes{}, fmt.Errorf("job %s still %s after %v", shortID(id), st, timeout)
		}
		time.Sleep(3 * time.Second)
	}
}

func printBenchRow(cols ...string) {
	fmt.Printf("%-8s %-10s %-12s %-10s %-10s %s\n", strAt(cols, 0), strAt(cols, 1),
		strAt(cols, 2), strAt(cols, 3), strAt(cols, 4), strAt(cols, 5))
}

func strAt(s []string, i int) string {
	if i < len(s) {
		return s[i]
	}
	return ""
}

// genBenchCSV writes ~n bytes of deterministic CSV (id,grp,val).
func genBenchCSV(path string, n int, seed int64) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()
	r := rand.New(rand.NewSource(seed))
	if _, err := io.WriteString(f, "id,grp,val\n"); err != nil {
		return err
	}
	written := int64(len("id,grp,val\n"))
	var id int64
	for written < int64(n) {
		line := fmt.Sprintf("%d,g%02d,%.3f\n", id, r.Intn(20), r.Float64()*1000)
		m, err := io.WriteString(f, line)
		if err != nil {
			return err
		}
		written += int64(m)
		id++
	}
	return nil
}

func throttleTargets(c *client, only string) ([]string, error) {
	if only != "" {
		return []string{only}, nil
	}
	var st stateView
	if err := c.do("GET", "/api/v1/state", nil, &st); err != nil {
		return nil, err
	}
	var out []string
	for _, n := range st.Nodes {
		id, _ := n["id"].(string)
		if id != "" && id != st.Self {
			out = append(out, id)
		}
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("no peers to throttle (single-node cluster?)")
	}
	return out, nil
}

func orDefault(s, d string) string {
	if s != "" {
		return s
	}
	return d
}

// ---- models bench ----

func cmdBenchModels(args []string) error {
	fs := flag.NewFlagSet("bench models", flag.ExitOnError)
	head := fs.String("head", "", "head URL")
	model := fs.String("model", "", "model name (default: the only ready model)")
	concurrency := fs.Int("concurrency", 4, "parallel completions")
	requests := fs.Int("requests", 16, "total completions to send")
	prompt := fs.String("prompt", "Write a haiku about clusters.", "user prompt")
	maxTokens := fs.Int("max-tokens", 64, "max completion tokens per request")
	timeout := fs.Duration("timeout", 5*time.Minute, "overall deadline")
	dry := fs.Bool("dry-run", false, "print the plan without sending requests")
	_ = fs.Parse(args)

	if *concurrency <= 0 || *requests <= 0 {
		return fmt.Errorf("--concurrency and --requests must be positive")
	}
	name := *model
	if name == "" && !*dry {
		c, err := newClient(*head)
		if err != nil {
			return err
		}
		var models []map[string]any
		if err := c.do("GET", "/api/v1/models", nil, &models); err != nil {
			return err
		}
		var ready []string
		for _, m := range models {
			if m["state"] == "ready" || m["state"] == "degraded" {
				ready = append(ready, fmt.Sprint(m["name"]))
			}
		}
		if len(ready) != 1 {
			return fmt.Errorf("pass --model (ready models: %s)", strings.Join(ready, ","))
		}
		name = ready[0]
	}
	fmt.Printf("bench models: model=%s requests=%d concurrency=%d max_tokens=%d%s\n",
		orDefault(name, "(unresolved)"), *requests, *concurrency, *maxTokens,
		map[bool]string{true: " [dry-run]", false: ""}[*dry])
	if *dry {
		fmt.Println("dry-run: would POST /v1/chat/completions with")
		fmt.Printf("dry-run: {model:%s, messages:[{role:user}], max_tokens:%d} x%d at C=%d,\n",
			orDefault(name, "?"), *maxTokens, *requests, *concurrency)
		fmt.Println("dry-run: then print p50/p95 latency + aggregate completion tok/s from usage.")
		return nil
	}
	c, err := newClient(*head)
	if err != nil {
		return err
	}
	if name == "" {
		return fmt.Errorf("pass --model NAME")
	}

	sem := make(chan struct{}, *concurrency)
	var mu sync.Mutex
	var lats []float64
	var tokOut int64
	var okN, failN int
	var firstErr error
	deadline := time.Now().Add(*timeout)
	var wg sync.WaitGroup
	wallStart := time.Now()
	for i := 0; i < *requests; i++ {
		wg.Add(1)
		sem <- struct{}{}
		go func() {
			defer wg.Done()
			defer func() { <-sem }()
			t, tok, err := oneCompletion(c, name, *prompt, *maxTokens)
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				failN++
				if firstErr == nil {
					firstErr = err
				}
				return
			}
			okN++
			lats = append(lats, t.Seconds())
			tokOut += tok
		}()
		if time.Now().After(deadline) {
			break
		}
	}
	wg.Wait()
	wall := time.Since(wallStart)
	if len(lats) == 0 {
		return fmt.Errorf("all %d requests failed (first: %v)", *requests, firstErr)
	}
	sort.Float64s(lats)
	p50 := lats[len(lats)/2]
	p95 := lats[int(float64(len(lats))*0.95)]
	if p95 == 0 {
		p95 = lats[len(lats)-1]
	}
	fmt.Printf("\n%-10s %-8s %-8s %-10s %-10s %s\n", "model", "ok/fail", "tok/s", "p50", "p95", "wall")
	fmt.Printf("%-10s %d/%d    %-8.1f %-10s %-10s %s\n", name, okN, failN,
		float64(tokOut)/wall.Seconds(), fmt.Sprintf("%.2fs", p50), fmt.Sprintf("%.2fs", p95),
		wall.Round(time.Second))
	if firstErr != nil {
		fmt.Printf("first error: %v\n", firstErr)
	}
	return nil
}

func oneCompletion(c *client, model, prompt string, maxTokens int) (time.Duration, int64, error) {
	body, _ := json.Marshal(map[string]any{
		"model": model,
		"messages": []map[string]string{
			{"role": "user", "content": prompt},
		},
		"max_tokens": maxTokens,
		"stream":     false,
	})
	req, err := http.NewRequest("POST", c.base+"/v1/chat/completions", bytes.NewReader(body))
	if err != nil {
		return 0, 0, err
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	req.Header.Set("content-type", "application/json")
	start := time.Now()
	resp, err := c.http.Do(req)
	if err != nil {
		return 0, 0, err
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
	el := time.Since(start)
	if resp.StatusCode >= 300 {
		return el, 0, fmt.Errorf("HTTP %d: %s", resp.StatusCode, trunc(string(b), 200))
	}
	var out struct {
		Usage struct {
			CompletionTokens int64 `json:"completion_tokens"`
		} `json:"usage"`
	}
	_ = json.Unmarshal(b, &out)
	return el, out.Usage.CompletionTokens, nil
}
