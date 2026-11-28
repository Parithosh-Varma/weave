// Package engine runs the per-node data work: it wraps the DuckDB CLI,
// builds the SQL for map and reduce phases, and plans chunk layouts.
// Every phase runs as a subprocess in the task sandbox with explicit
// memory, thread and time limits.
package engine

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"
)

type Runner struct {
	Bin     string // path to the duckdb CLI
	WorkDir string // sandbox root for temp files
}

func (r *Runner) ResolveBin() string {
	if r.Bin != "" {
		if _, err := os.Stat(r.Bin); err == nil {
			return r.Bin
		}
	}
	if p, err := exec.LookPath("duckdb"); err == nil {
		return p
	}
	return "duckdb"
}

// Run executes sql against an in-memory database and returns stderr on
// failure. memMB caps DuckDB's buffer manager; threads caps its parallelism.
func (r *Runner) Run(ctx context.Context, sql string, memMB int, threads int) (string, error) {
	pre := fmt.Sprintf("SET threads=%d;\nSET memory_limit='%dMB';\nSET temp_directory='%s';\n",
		max(threads, 1), max(memMB, 256), r.tmp())
	full := pre + sql
	bin := r.ResolveBin()
	ctx, cancel := context.WithTimeout(ctx, 30*time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, bin, "-no-agent", "-csv", "-header", "-c", full)
	cmd.Dir = r.WorkDir
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	if err := cmd.Run(); err != nil {
		msg := strings.TrimSpace(stderr.String())
		if len(msg) > 2000 {
			msg = msg[:2000] + "…"
		}
		if msg == "" {
			msg = err.Error()
		}
		return "", fmt.Errorf("duckdb failed: %s", msg)
	}
	return stdout.String(), nil
}

func (r *Runner) tmp() string {
	d := filepath.Join(r.WorkDir, "tmp")
	_ = os.MkdirAll(d, 0o700)
	return d
}

func max(a, b int) int {
	if a > b {
		return a
	}
	return b
}

// ExtOf maps a file name to the DuckDB reader to use.
func ExtOf(name string) string {
	l := strings.ToLower(name)
	switch {
	case strings.HasSuffix(l, ".parquet"), strings.HasSuffix(l, ".pq"):
		return "parquet"
	case strings.HasSuffix(l, ".json"), strings.HasSuffix(l, ".ndjson"), strings.HasSuffix(l, ".jsonl"):
		return "json"
	default:
		return "csv"
	}
}

// readExpr builds a read_* call for one local file, tolerating CSV schema
// drift via union_by_name.
func readExpr(path, kind string) string {
	q := "'" + strings.ReplaceAll(path, "'", "''") + "'"
	switch kind {
	case "parquet":
		return fmt.Sprintf("read_parquet([%s])", q)
	case "json":
		return fmt.Sprintf("read_json([%s])", q)
	default:
		return fmt.Sprintf("read_csv([%s], header=true, union_by_name=true)", q)
	}
}

// InputView builds `CREATE OR REPLACE VIEW input AS ...` over local files.
// Mixed formats are unioned by name; a missing-file error aborts the task.
func InputView(files []string) string {
	if len(files) == 0 {
		return "CREATE OR REPLACE VIEW input AS SELECT * FROM (SELECT 1 AS _x) WHERE false;"
	}
	var parts []string
	for _, f := range files {
		parts = append(parts, fmt.Sprintf("SELECT * FROM %s", readExpr(f, ExtOf(f))))
	}
	return "CREATE OR REPLACE VIEW input AS " + strings.Join(parts, "\nUNION ALL BY NAME\n") + ";"
}

// MapSQL wraps user SQL (which reads view `input`) into a task that writes
// one parquet file and reports its row count.
func MapSQL(userSQL, outPath string) string {
	return fmt.Sprintf("%s\nCOPY (%s) TO '%s' (FORMAT PARQUET);",
		"", userSQL, escape(outPath)) + "\nSELECT count(*) AS rows FROM '" + escape(outPath) + "';"
}

// ReduceSQL wraps user SQL over the map outputs. An empty userSQL means
// plain concatenation.
func ReduceSQL(userSQL string, mapFiles []string, outPath string) string {
	var from string
	if userSQL == "" {
		var parts []string
		for _, f := range mapFiles {
			parts = append(parts, fmt.Sprintf("SELECT * FROM read_parquet(['%s'])", escape(f)))
		}
		from = strings.Join(parts, "\nUNION ALL BY NAME\n")
	} else {
		from = "(" + userSQL + ")"
	}
	return fmt.Sprintf("%s\nCOPY (%s) TO '%s' (FORMAT PARQUET);\nSELECT count(*) AS rows FROM '%s';",
		InputView(mapFiles), from, escape(outPath), escape(outPath))
}

func escape(s string) string { return strings.ReplaceAll(s, "'", "''") }

// CountRows returns the row count of a parquet file.
func (r *Runner) CountRows(ctx context.Context, path string) (int64, error) {
	out, err := r.Run(ctx, fmt.Sprintf("SELECT count(*) AS c FROM '%s';", escape(path)), 512, 1)
	if err != nil {
		return 0, err
	}
	var n int64
	for _, line := range strings.Split(out, "\n") {
		line = strings.TrimSpace(stripANSI(line))
		if line == "" || strings.HasPrefix(line, "c") || strings.Contains(line, "WARNING") {
			continue
		}
		fmt.Sscanf(line, "%d", &n)
		break
	}
	return n, nil
}

// stripANSI removes terminal color codes (duckdb prints warnings to stdout).
func stripANSI(s string) string {
	var b strings.Builder
	in := false
	for i := 0; i < len(s); i++ {
		if s[i] == 0x1b && i+1 < len(s) && s[i+1] == '[' {
			in = true
			i++
			continue
		}
		if in {
			if (s[i] >= 'a' && s[i] <= 'z') || (s[i] >= 'A' && s[i] <= 'Z') {
				in = false
			}
			continue
		}
		b.WriteByte(s[i])
	}
	return b.String()
}
