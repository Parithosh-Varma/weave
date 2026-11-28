# Model serving

`weave serve-model weights.gguf --name NAME` uploads the GGUF into the blob
store, asks the planner for a placement, and starts llama.cpp processes on the
chosen nodes. Inference speaks OpenAI dialect at `/v1/chat/completions` and
`/v1/completions` (proxied to the serving node over peer tunnels).

## Modes (planner, `internal/model`)

- **single** — fits on one node with headroom (weights × 1.25); runs whole.
- **replicas** — fits on ≥2 nodes; one full copy each, throughput sums.
- **sharded** — fits only in pooled memory; layers split proportionally to
  free memory, main server on the head plus `ggml-rpc-server` shards.

Without `--force`, planner warnings abort the deploy (HTTP 409 with plan +
`est_tps`) so you can confirm. Estimates are order-of-magnitude baselines for
a ~8B Q4 model (Metal ~28, CUDA ~45, ROCm ~30, CPU ~9 tok/s) — warnings and
ordering only, not promises. Links under ~200 Mbps warn; under ~60 Mbps the
planner says plainly it will crawl. Replicas favor the fastest backend first.

Flags: `--name` (default: file stem), `--replicas N` (default: planner),
`--ctx` (default 4096), `--force`.

## llama.cpp build (pinned)

The agent expects, under `~/.weave/llama/current/`:

- `llama-server`, `ggml-rpc-server` (RPC support compiled in)
- `COMMIT` — file containing the build's commit hash (checked against the
  cluster's pinned build; mismatch is reported, not hidden)

Pinned commit: **`a386950136a817a6e0368446922a48431920103c`**
(`LlamaPin` in `internal/node/serve.go`).

```sh
git clone https://github.com/ggerganov/llama.cpp
cd llama.cpp
git checkout a386950136a817a6e0368446922a48431920103c
cmake -B build -DGGML_RPC=ON -DCMAKE_BUILD_TYPE=Release
cmake --build build -j
mkdir -p ~/.weave/llama/current
cp build/bin/llama-server build/bin/ggml-rpc-server ~/.weave/llama/current/
git rev-parse HEAD > ~/.weave/llama/current/COMMIT
```

Every serving node needs these binaries (fleet uploads only `weave` +
`duckdb`; see [fleet.md](fleet.md) — provision llama.cpp separately).

Prebuilt fallback: llama.cpp publishes release binaries. They work if they
provide `llama-server` + an RPC-capable server build, but the `COMMIT` check
will flag the version skew — fine for testing, prefer the pinned source build
for anything shared.
