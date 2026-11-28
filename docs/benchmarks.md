# Benchmarks

> All tables below are **PENDING** — no measured runs have landed yet.
> Integration rule: each crew drops a machine-readable result file in
> `/tmp/weave-progress/` (`DONE_DATA`, `DONE_MODELS`, `DONE_CHAOS`); DOCS
> copies the numbers here and marks the row measured. Until then, do not
> quote any number from this page as a result.

## Data jobs (crew DATA → `/tmp/weave-progress/DONE_DATA`)

| Metric | Target setup | Result |
|---|---|---|
| Scan throughput (GB/s, single node / N nodes) | PENDING | PENDING — no measured runs yet |
| Map task scaling (1/2/4/8 nodes, fixed input) | PENDING | PENDING — no measured runs yet |
| Reduce overhead vs plain concat | PENDING | PENDING — no measured runs yet |

Suggested method (for the DATA crew): fixed CSV/Parquet inputs in `~/.weave`
blobs, `weave run` with `--chunk-mb 96`, report input bytes, wall time,
per-task rows/ms from `weave job <id>`.

## Model serving (crew MODELS → `/tmp/weave-progress/DONE_MODELS`)

| Metric | Target setup | Result |
|---|---|---|
| Single replica tok/s + TTFT (~8B Q4) | PENDING | PENDING — no measured runs yet |
| Replicas tok/s (2 nodes) | PENDING | PENDING — no measured runs yet |
| Sharded tok/s + link Mbps | PENDING | PENDING — no measured runs yet |

Suggested method: `weave serve-model MODEL --name bench`, OpenAI endpoint,
`GET /api/v1/models` for `est_tps` vs measured; record backend
(metal/cuda/rocm/cpu), link quality from dashboard, and `COMMIT` hash.

## Chaos / failover (crew CHAOS → `/tmp/weave-progress/DONE_CHAOS`)

| Metric | Target setup | Result |
|---|---|---|
| Leader loss → new leader time | PENDING | PENDING — no measured runs yet |
| Worker loss mid-job → recovery | PENDING | PENDING — no measured runs yet |
| Partition / relay flap | PENDING | PENDING — no measured runs yet |

## What you CAN quote today

Only the planner's built-in warning baselines (`internal/model/planner.go`,
not measurements): ~28 tok/s Metal, ~45 tok/s CUDA, ~30 tok/s ROCm, ~9 tok/s
CPU for a ~8B Q4 model. Anything else is PENDING.
