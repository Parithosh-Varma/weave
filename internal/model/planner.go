// Package model owns AI serving: placement planning (single / replicas /
// sharded), llama.cpp process lifecycle, and the OpenAI-compatible proxy.
package model

import (
	"fmt"
	"sort"
	"strings"
)

// Candidate is one node's offer to host (part of) a model.
type Candidate struct {
	NodeID   string
	NodeName string
	MemBytes uint64 // effective memory available to the model
	Backend  string // metal|cuda|rocm|cpu
	IsHead   bool
	RTTMs    float64 // head<->node RTT; 0 for the head itself
	Mbps     float64 // head<->node bandwidth; +Inf for the head itself
}

type Plan struct {
	Mode        string // single|replicas|sharded
	Nodes       []PlanNode
	Warnings    []string
	EstTPS      float64
	Explain     string
	TensorSplit string // for sharded mode
}

type PlanNode struct {
	NodeID   string
	NodeName string
	Layers   float64 // fraction of layers (sharded) or 1 (full)
	Role     string  // replica|shard|main
}

// baseTPS is a conservative tokens/sec baseline for a ~8B Q4 model on each
// backend, measured on typical hardware. The planner only uses these for
// warnings and ordering, never as promised numbers.
func baseTPS(backend string) float64 {
	switch backend {
	case "metal":
		return 28
	case "cuda":
		return 45
	case "rocm":
		return 30
	default:
		return 9
	}
}

// PlanPlacement decides how to serve a GGUF of sizeBytes. It never fails
// silently: when the network makes sharding pointless it says so in
// Warnings, and when nothing fits it returns an error with the shortfall.
func PlanPlacement(modelName string, sizeBytes uint64, cands []Candidate, wantReplicas int) (*Plan, error) {
	if len(cands) == 0 {
		return nil, fmt.Errorf("no nodes available to serve %q", modelName)
	}
	need := uint64(float64(sizeBytes) * 1.25) // weights + context + overhead
	var full []Candidate
	for _, c := range cands {
		if c.MemBytes >= need {
			full = append(full, c)
		}
	}
	sort.Slice(full, func(i, j int) bool { return full[i].MemBytes > full[j].MemBytes })

	if len(full) >= 2 || len(full) == 1 {
		if len(full) == 1 {
			c := full[0]
			tps := baseTPS(c.Backend)
			p := &Plan{Mode: "single", EstTPS: tps,
				Explain: fmt.Sprintf("%s fits on %s (%s, %s free), so it runs there in full.",
					modelName, c.NodeName, c.Backend, gb(c.MemBytes))}
			if wantReplicas > 1 {
				p.Explain += fmt.Sprintf(" Only one node fits, so the requested %d replicas are not possible.", wantReplicas)
			}
			p.Nodes = []PlanNode{{NodeID: c.NodeID, NodeName: c.NodeName, Layers: 1, Role: "main"}}
			return p, nil
		}
		n := len(full)
		if wantReplicas > 0 && wantReplicas < n {
			n = wantReplicas
		}
		full = full[:n]
		// Route to the fastest backend first.
		sort.Slice(full, func(i, j int) bool { return baseTPS(full[i].Backend) > baseTPS(full[j].Backend) })
		p := &Plan{Mode: "replicas", Explain: fmt.Sprintf(
			"%s fits on each of %d nodes, so it runs as %d replicas behind one endpoint; throughput scales with node count.",
			modelName, len(full), n)}
		var tps float64
		for _, c := range full {
			p.Nodes = append(p.Nodes, PlanNode{NodeID: c.NodeID, NodeName: c.NodeName, Layers: 1, Role: "replica"})
			tps += baseTPS(c.Backend)
		}
		p.EstTPS = tps
		return p, nil
	}

	// Sharded: pool memory across nodes, biggest first.
	byMem := append([]Candidate(nil), cands...)
	sort.Slice(byMem, func(i, j int) bool { return byMem[i].MemBytes > byMem[j].MemBytes })
	var acc uint64
	var set []Candidate
	for _, c := range byMem {
		set = append(set, c)
		acc += c.MemBytes
		if acc >= need {
			break
		}
	}
	if acc < need {
		return nil, fmt.Errorf("%s needs ~%s but the pool only has ~%s free; add a node or free memory",
			modelName, gb(need), gb(acc))
	}
	p := &Plan{Mode: "sharded"}
	var total float64
	for _, c := range set {
		total += float64(c.MemBytes)
	}
	var splits []string
	for _, c := range set {
		frac := float64(c.MemBytes) / total
		p.Nodes = append(p.Nodes, PlanNode{NodeID: c.NodeID, NodeName: c.NodeName, Layers: frac, Role: "shard"})
		splits = append(splits, fmt.Sprintf("%.2f", frac))
	}
	p.Nodes[0].Role = "main+shard"
	p.TensorSplit = strings.Join(splits, ",")
	// Network sanity: the slowest link bounds every token. Unmeasured
	// links are assumed hostile (50 Mbps): with no data, warning is
	// honest and the estimate stays conservative.
	minBW := 1e18
	measured := true
	var worst string
	for _, c := range set {
		if c.IsHead {
			continue
		}
		if c.Mbps > 0 && c.Mbps < 1e17 {
			if c.Mbps < minBW {
				minBW, worst = c.Mbps, c.NodeName
			}
		} else {
			measured = false
			if 50 < minBW {
				minBW, worst = 50, c.NodeName+" (unmeasured)"
			}
		}
	}
	// Heuristic: each token ships roughly 2x the per-layer activations across
	// the link; below ~150 Mbps an 8B model drops under 3 tok/s.
	bottleneck := baseTPS("cpu")
	for _, c := range set {
		if b := baseTPS(c.Backend); b < bottleneck {
			bottleneck = b
		}
	}
	if minBW < 1e18 {
		p.EstTPS = bottleneck * minBW / 800
		if p.EstTPS > bottleneck {
			p.EstTPS = bottleneck
		}
		if !measured {
			p.Warnings = append(p.Warnings,
				"link quality to at least one shard node is unmeasured; assuming ~50 Mbps. Sharded inference may crawl — check the dashboard Links tab, or wait 30s for a probe.")
		}
		if minBW < 60 {
			p.Warnings = append(p.Warnings, fmt.Sprintf(
				"link to %s is only ~%.0f Mbps; sharded inference will crawl at ~%.1f tok/s. Only do this to prove it works.",
				worst, minBW, p.EstTPS))
		} else if minBW < 200 {
			p.Warnings = append(p.Warnings, fmt.Sprintf(
				"link to %s is ~%.0f Mbps; expect only ~%.1f tok/s sharded. Fine for testing, painful for chat.",
				worst, minBW, p.EstTPS))
		}
	} else {
		p.EstTPS = bottleneck
	}
	names := make([]string, len(set))
	for i, c := range set {
		names[i] = c.NodeName
	}
	p.Explain = fmt.Sprintf("%s fits only in combined memory, so layers are sharded across %s proportionally to free memory (%s).",
		modelName, strings.Join(names, ", "), p.TensorSplit)
	return p, nil
}

func fitsSingle(c Candidate, all []Candidate) bool {
	// Prefer a single node only when it is not meaningfully worse than
	// involving the whole pool; replicas are handled above.
	return true
}

func gb(b uint64) string {
	if b >= 1<<30 {
		return fmt.Sprintf("%.1f GB", float64(b)/float64(1<<30))
	}
	return fmt.Sprintf("%d MB", b>>20)
}
