# Benchmarks

> Measured 2026-11-28 on cluster `c_080000` (Mac head paused from compute +
> 2× Cloud Shell workers, linux amd64, 2-core Xeon, over relay).
> Rows marked MEASURED are real runs; PENDING rows say exactly why.

## Data jobs (crew DATA → `/tmp/weave-progress/DONE_DATA`)

Setup: 4× ~26 MB Parquet (16M rows total, 5000 users), `--chunk-mb 30`,
map = per-user sums, reduce = totals. Output verified row-exact
(5000 users, sums match single-file ×4).

| Metric | Target setup | Result |
|---|---|---|
| Single-shell wall (T1) | cs1 only (cs2 paused) | MEASURED 40.3 s server-side (48 s CLI wall), 5/5 map tasks on cs1, attempts=1 |
| Dual-shell (T2) | cs1+cs2, 4 chunks | Maps split 2–2, map phase ~6 s vs ~14 s (~2x, noisy small absolutes); REDUCE FAILED — worker→worker fetch paired to head → 404 (relay pairing bug, since fixed; re-run pending) |
| Kill -9 mid-reduce → recovery | agent killed on reduce node | MEASURED PASS — head logged requeue (attempt 2), restarted agent, job done, output bit-identical hash, no dup rows (5000/5000) |
| Tiny E2E probe (1904 B CSV) | 1 map + reduce over WAN | MEASURED done ~16 s, sums exact — proves map→reduce→output path |
| 27 MB WAN blob fetch | head→shell over relay | BROKEN at measurement time (30 s HTTP timeout, since fixed; re-run pending) |

## Model serving (crew MODELS → `/tmp/weave-progress/DONE_MODELS`)

Setup: Qwen2.5-0.5B-Instruct Q4_K_M (469 MB,
`sha256 74a4da8c…e87b93d7a9db`), llama.cpp pin
`a386950…`, static build (`-DBUILD_SHARED_LIBS=OFF`), cs1 2-core Xeon,
`-t 4`, ctx 4096, temp 0. GGUF pre-seeded to shells out-of-band
(head→shell fetch was B1-broken at the time; since fixed).

| Metric | Target setup | Result |
|---|---|---|
| Single replica tok/s | direct llama-server on cs1, 3-sentence prompt | MEASURED non-stream 84 tok / 5.99 s wall = **14.0 tok/s wall** (prompt eval 48.6 tok/s, decode **15.5 tok/s**); stream 82 tok / 5.96 s = **15.6 tok/s**, 84 SSE chunks + [DONE]. Output coherent (0.5B factual sloppiness noted) |
| 4× concurrent on 1 replica | same | MEASURED 302 tok / 12.36 s wall = **24.4 tok/s aggregate** (1.57× solo), per-request latency ~2×, loadavg 2.95/2 cores (saturated) |
| Replicas tok/s (2 nodes) | 2× Qwen2.5-0.5B replicas, round-robin proxy | MEASURED working: 8 concurrent completions all succeed (5.2 s wall); single 14.0 tok/s wall, 15.6 stream, 24.4 aggregate on 4× concurrent (1.57×). Endpoint round-robins ready replicas (added after finding first-ready-only). Kill-1-replica → HealthCheck marks it `down` with reason, model `degraded`, endpoint keeps answering via survivor (failover MEASURED, 1.6 s) |
| Sharded tok/s + link Mbps | too-big model | PENDING (infeasible here): probe returned sharded plan, 4 nodes, split (0.41,0.20,0.20,0.20), est_tps=9, warnings=NULL (unknown links default +Inf — bug: slow-link warning never fires), then failed starting main+rpc on the paused head (by design it always serves main there). Correctness-proof only even in theory over relay |

## Chaos / failover (crew CHAOS → `/tmp/weave-progress/DONE_CHAOS`)

| Metric | Target setup | Result |
|---|---|---|
| Leader loss → new leader time | head pkill -9 + serve | OBSERVED (not timed): re-elected, state intact across 5+ head restarts this session; formal timing deferred |
| Worker loss mid-job → recovery | kill -9 agent mid-reduce (job j_…_133313) | MEASURED PASS — head requeued (attempt 2), job done, bit-identical output, no dup rows |
| Partition / relay flap | relay restart, pairing storms | OBSERVED: sessions re-park and reconnect automatically; formal partition test deferred |

## What you CAN quote today

Only the planner's built-in warning baselines (`internal/model/planner.go`,
not measurements): ~28 tok/s Metal, ~45 tok/s CUDA, ~30 tok/s ROCm, ~9 tok/s
CPU for a ~8B Q4 model. Anything else is PENDING.
