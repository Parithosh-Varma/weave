package engine

import (
	"sort"

	"github.com/parithosh-varma/weave/internal/state"
)

// DefaultChunkBytes targets ~96 MiB of input per map task: big enough to
// amortize process startup, small enough to spread evenly.
const DefaultChunkBytes = 96 << 20

// PlanChunks bin-packs input blobs into chunks of roughly targetBytes.
// Blobs bigger than the target become singleton chunks; the scheduler still
// spreads those across nodes, and DuckDB parallelizes within the file.
// Order is first-fit over size-descending blobs for an even spread.
func PlanChunks(inputs []state.BlobRef, targetBytes int64) []*state.Chunk {
	if targetBytes <= 0 {
		targetBytes = DefaultChunkBytes
	}
	sorted := append([]state.BlobRef(nil), inputs...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].Size > sorted[j].Size })
	var chunks []*state.Chunk
	for _, b := range sorted {
		placed := false
		if b.Size < targetBytes {
			for _, c := range chunks {
				if c.Bytes+b.Size <= targetBytes {
					c.Blobs = append(c.Blobs, b)
					c.Bytes += b.Size
					placed = true
					break
				}
			}
		}
		if !placed {
			chunks = append(chunks, &state.Chunk{Index: len(chunks), Blobs: []state.BlobRef{b}, Bytes: b.Size})
		}
	}
	return chunks
}

// SplitForNode groups chunks round-robin; the scheduler uses its own
// placement, this is only for estimates and single-node runs.
func SplitForNode(chunks []*state.Chunk, node, of int) []*state.Chunk {
	var out []*state.Chunk
	for i, c := range chunks {
		if i%of == node {
			out = append(out, c)
		}
	}
	return out
}
