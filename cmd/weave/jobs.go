package main

import (
	"crypto/sha256"
	"encoding/hex"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"
)

func cmdPut(args []string) error {
	fs := flag.NewFlagSet("put", flag.ExitOnError)
	head := fs.String("head", "", "head URL")
	_ = fs.Parse(args)
	if fs.NArg() == 0 {
		return fmt.Errorf("usage: weave put <file...>")
	}
	c, err := newClient(*head)
	if err != nil {
		return err
	}
	for _, f := range fs.Args() {
		hash, size, err := putFile(c, f)
		if err != nil {
			return fmt.Errorf("put %s: %w", f, err)
		}
		fmt.Printf("%s  %s (%s)\n", hash, f, gb(float64(size)))
	}
	return nil
}

func putFile(c *client, path string) (string, int64, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", 0, err
	}
	defer f.Close()
	h := sha256.New()
	n, err := io.Copy(h, f)
	if err != nil {
		return "", 0, err
	}
	hash := hex.EncodeToString(h.Sum(nil))
	// skip upload if present
	req, _ := http.NewRequest("HEAD", c.base+"/api/v1/blobs/"+hash, nil)
	req.Header.Set("Authorization", "Bearer "+c.token)
	if resp, err := c.http.Do(req); err == nil {
		resp.Body.Close()
		if resp.StatusCode == 200 {
			return hash, n, nil
		}
	}
	f2, err := os.Open(path)
	if err != nil {
		return "", 0, err
	}
	defer f2.Close()
	req2, _ := http.NewRequest("PUT", c.base+"/api/v1/blobs/"+hash, f2)
	req2.Header.Set("Authorization", "Bearer "+c.token)
	req2.ContentLength = n
	resp, err := c.http.Do(req2)
	if err != nil {
		return "", 0, err
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode >= 300 {
		return "", 0, fmt.Errorf("HTTP %d: %s", resp.StatusCode, trunc(string(b), 200))
	}
	return hash, n, nil
}

func cmdRun(args []string) error {
	args = hoistFlags(args, map[string]bool{"head": true, "map": true, "reduce": true, "name": true, "chunk-mb": true})
	fs := flag.NewFlagSet("run", flag.ExitOnError)
	head := fs.String("head", "", "head URL")
	mapSQL := fs.String("map", "", "map SQL (reads view `input`)")
	reduceSQL := fs.String("reduce", "", "reduce SQL over map outputs (empty = concatenate)")
	name := fs.String("name", "", "job name")
	chunkMB := fs.Int64("chunk-mb", 96, "target MB per map task")
	_ = fs.Parse(args)
	if *mapSQL == "" {
		return fmt.Errorf("usage: weave run --map 'SELECT ... FROM input' [--reduce '...'] files...")
	}
	if fs.NArg() == 0 {
		return fmt.Errorf("no input files")
	}
	c, err := newClient(*head)
	if err != nil {
		return err
	}
	type ref struct {
		Hash string `json:"hash"`
		Size int64  `json:"size"`
		Name string `json:"name"`
	}
	var inputs []ref
	for _, f := range fs.Args() {
		hash, size, err := putFile(c, f)
		if err != nil {
			return fmt.Errorf("put %s: %w", f, err)
		}
		fmt.Printf("uploaded %s (%s)\n", filepath.Base(f), gb(float64(size)))
		inputs = append(inputs, ref{hash, size, filepath.Base(f)})
	}
	jobName := *name
	if jobName == "" {
		jobName = fmt.Sprintf("run %s", time.Now().Format("15:04:05"))
	}
	var job map[string]any
	err = c.do("POST", "/api/v1/jobs", map[string]any{
		"name": jobName,
		"data": map[string]any{
			"inputs": inputs, "map_sql": *mapSQL, "reduce_sql": *reduceSQL,
			"chunk_bytes": *chunkMB << 20, "output_format": "parquet",
		},
	}, &job)
	if err != nil {
		return err
	}
	fmt.Printf("job %s queued (%d map tasks)\n", job["id"], len(inputs))
	fmt.Printf("watch: weave job %s\n", job["id"])
	return nil
}

func cmdJobs(args []string) error {
	fs := flag.NewFlagSet("jobs", flag.ExitOnError)
	head := fs.String("head", "", "head URL")
	_ = fs.Parse(args)
	c, err := newClient(*head)
	if err != nil {
		return err
	}
	if fs.NArg() == 0 {
		var jobs []map[string]any
		if err := c.do("GET", "/api/v1/jobs", nil, &jobs); err != nil {
			return err
		}
		if len(jobs) == 0 {
			fmt.Println("no jobs yet")
			return nil
		}
		for _, j := range jobs {
			fmt.Printf("%-32s %-10s %s\n", shortID(j["id"]), j["state"], short(j["name"]))
		}
		return nil
	}
	id := fs.Arg(0)
	var detail map[string]any
	if err := c.do("GET", "/api/v1/jobs/"+id, nil, &detail); err != nil {
		return err
	}
	j, _ := detail["job"].(map[string]any)
	fmt.Printf("%s  %s  state=%s\n", j["id"], j["name"], j["state"])
	if e, _ := j["error"].(string); e != "" {
		fmt.Printf("error: %s\n", e)
	}
	tasks, _ := detail["tasks"].([]any)
	done, failed, running, pending := 0, 0, 0, 0
	for _, t := range tasks {
		tm, _ := t.(map[string]any)
		switch tm["state"] {
		case "done":
			done++
		case "failed":
			failed++
		case "running", "assigned":
			running++
		default:
			pending++
		}
	}
	fmt.Printf("tasks: %d done, %d running, %d pending, %d failed (of %d)\n", done, running, pending, failed, len(tasks))
	for _, t := range tasks {
		tm, _ := t.(map[string]any)
		if s, _ := tm["state"].(string); s == "failed" {
			fmt.Printf("  FAILED %s on %v: %v\n", tm["id"], tm["node_name"], tm["error"])
		}
	}
	if evs, _ := j["events"].([]any); len(evs) > 0 {
		fmt.Println("events:")
		for _, e := range evs {
			em, _ := e.(map[string]any)
			fmt.Printf("  [%v] %v: %v\n", em["at"], em["level"], em["message"])
		}
	}
	if j["state"] == "done" {
		fmt.Printf("output: weave job %s --output > out.parquet  (or GET /api/v1/jobs/%s/output)\n", id, id)
	}
	return nil
}

func cmdCancel(args []string) error {
	fs := flag.NewFlagSet("cancel", flag.ExitOnError)
	head := fs.String("head", "", "head URL")
	_ = fs.Parse(args)
	if fs.NArg() == 0 {
		return fmt.Errorf("usage: weave cancel <job-id>")
	}
	c, err := newClient(*head)
	if err != nil {
		return err
	}
	var out map[string]any
	if err := c.do("POST", "/api/v1/jobs/"+fs.Arg(0)+"/cancel", nil, &out); err != nil {
		return err
	}
	fmt.Println("canceled")
	return nil
}

var _ = strings.TrimSpace
