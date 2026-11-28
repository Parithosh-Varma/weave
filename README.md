# Weave — pool your computers into one cluster

Weave turns a handful of machines (laptops, desktops, Cloud Shell VMs) into one
pool for two jobs:

- **Distributed SQL** — chunk-parallel [DuckDB](https://duckdb.org/) jobs over
  files you upload (`weave run --map ... --reduce ...`).
- **LLM serving** — GGUF models via llama.cpp as replicas or tensor-sharded
  across nodes, behind an OpenAI-compatible endpoint (`/v1/chat/completions`).

One binary per role (`weave`, `weave-relay`, `weave-fleet`), one agent per node,
state replicated with Raft, all peer traffic mTLS through a cluster CA that is
born at `weave init`. No accounts, no control plane to sign up for.

> Status: working prototype. Claims below are limited to what the code does;
> see [Limits](#limits) and [docs/limits.md](docs/limits.md) before trusting it
> with anything important. Benchmarks are still being measured:
> [docs/benchmarks.md](docs/benchmarks.md) (currently PENDING).

## 5-minute quickstart

On the first machine (the head):

```sh
# 0. prerequisites: Go >= 1.24 and the DuckDB CLI staged (see install/)
./install/install.sh

# 1. create the cluster (generates the cluster CA + admin token in ~/.weave/)
weave init --name mycluster

# 2. start the agent; dashboard at http://127.0.0.1:8787/
weave serve
```

In another terminal on the same machine, check the pool:

```sh
weave status
```

On a second machine on the same LAN:

```sh
# 3. on the head, print a join token (single-use secret, safe to paste)
weave token

# 4. on the new machine, join (blocks until approved, then serves)
weave join <token>
```

Back on the head, approve the newcomer (or pass `--auto-approve` to `init`):

```sh
weave pending
weave approve <node-id>
```

Open the dashboard at `http://<head-ip>:8787/` — paste the **admin token**
(`admin_token` in the head's `~/.weave/config.json`; `?token=` in the URL works
too). From there you can approve nodes, pause/resume/remove them, watch jobs,
stop models, and inspect task-level job detail. Note: `weave token` prints a
*join* token for new nodes, not the dashboard admin token.

Run your first data job (from any machine with the head's config):

```sh
weave put sales.csv
weave run --map "SELECT region, sum(amount) AS total FROM input GROUP BY region" sales.csv
weave jobs
```

Serve your first model (GGUF file, e.g. a ~8B Q4 quant):

```sh
weave serve-model llama-3-8b.Q4_K_M.gguf --name llama
curl http://127.0.0.1:8787/v1/chat/completions \
  -H "Authorization: Bearer $(python3 -c "import json;print(json.load(open('$HOME/.weave/config.json'))['admin_token'])")" \
  -d '{"model":"llama","messages":[{"role":"user","content":"hi"}]}'
```

Remote nodes (different networks) need a relay — see
[docs/relay.md](docs/relay.md) — and throwaway cloud capacity is covered by
[docs/fleet.md](docs/fleet.md) (`weave-fleet`, Cloud Shell burst nodes).

## Architecture

```
                +------------------- HEAD (leader) -------------------+
                |  weave serve                                        |
                |                                                     |
  browser/CLI ->|  public API :8787  (/api/v1/*, /v1/*, / @ dashboard) |
                |        |                                            |
                |  api.Server ---- node.Agent ---- sched.Scheduler    |
                |        |              |               (placements,  |
                |        |              |                leases, ticks)|
                |        |         +----+-----+                       |
                |        |         | raftx    |  replicated state     |
                |        |         | (hashicorp raft, peer transport)  |
                +--------+---------+----------+-----------------------+
                         |         |          |
              mTLS peer mesh (TCP or relay WS -> TLS -> yamux) :8790
                         |         |          |
                +--------+---------+----------+-----------------------+
                |  worker node: node.Agent + engine.Runner (DuckDB)   |
                |               + model.Manager (llama-server / rpc)  |
                +-----------------------------------------------------+
                         ^
            relay :8795 (Go reference or Cloudflare worker in relay/):
            pairs nodes that cannot accept inbound connections,
            and proxies head HTTPS (/c/<cluster>/...) for dashboard
            + enrollment from anywhere.
```

Component map (all paths relative to repo root):

| Piece | Code | Role |
|---|---|---|
| CLI | `cmd/weave` | init/join/serve/status/nodes/pending/approve/token/put/run/jobs/cancel/serve-model/models/stop-model/relay/leave/recover |
| Agent | `internal/node` | serve loop, enrollment, heartbeats, task sandbox, model process mgmt |
| Public API | `internal/api` | state/pending/nodes/blobs/jobs/models + OpenAI proxy + single-file dashboard |
| Scheduler (leader) | `internal/sched` | chunking, placement, leases, cancel; health of models |
| Engine | `internal/engine` | DuckDB CLI wrapper (map/reduce SQL over `input` view) |
| Models | `internal/model` | placement planner (single/replicas/sharded) + llama.cpp processes |
| Transport | `internal/peer` | LAN/direct/relay path selection, mTLS, yamux streams, tunnels |
| Relay | `internal/relay` + `cmd/weave-relay` | rendezvous pairing + head HTTPS proxy |
| State | `internal/raftx` + `internal/state` | raft-replicated KV (nodes, jobs, models) + volatile runtime view |
| Identity | `internal/identity` | cluster CA, node certs, join tokens (join secret ≠ admin token) |
| Fleet | `cmd/weave-fleet` | Cloud Shell burst-node provisioning over SSH |
| Bits | `internal/cas` | content-addressed blob store (uploads, GGUF weights, outputs) |
| Discovery | `internal/discovery` | LAN addresses for seeds |

Ports (defaults, all configurable in `~/.weave/config.json`):

| Port | Use |
|---|---|
| 8787 | public API + dashboard (head; workers serve locally too) |
| 8788 | internal API (reserved) |
| 8790 | peer transport (TCP, mTLS) |
| 8791 | raft transport (over the peer mesh) |
| 8795 | relay rendezvous (only where you run `weave relay`) |

On-disk layout (`~/.weave/`): `config.json` (incl. `admin_token`),
`identity.json`, `ca.json` (head only), `blobs/`, `raft/`, `duckdb/` (CLI),
`llama/current/` (`llama-server`, `ggml-rpc-server`, `COMMIT`), `work/`,
`agent.log`, `fleet.json`.

More: [docs/architecture.md](docs/architecture.md), [docs/api.md](docs/api.md),
[docs/cli.md](docs/cli.md).

## Benchmarks

| Workload | Setup | Result |
|---|---|---|
| Data job throughput (rows/s, GB scanned) | PENDING — crew DATA has not landed `/tmp/weave-progress/DONE_DATA` | PENDING (reason: no measured runs yet) |
| Model serving (tok/s single / replica / sharded, TTFT) | PENDING — crew MODELS has not landed `/tmp/weave-progress/DONE_MODELS` | PENDING (reason: no measured runs yet) |
| Chaos / failover (leader loss, node loss, partition) | PENDING — crew CHAOS has not landed `/tmp/weave-progress/DONE_CHAOS` | PENDING (reason: no measured runs yet) |

Conservative planner baselines used *only* for placement warnings, **not**
promised performance (`internal/model/planner.go`): ~28 tok/s Metal, ~45 tok/s
CUDA, ~30 tok/s ROCm, ~9 tok/s CPU for a ~8B Q4 model. Real numbers go in
[docs/benchmarks.md](docs/benchmarks.md) when the crews report.

## Limits

- **No shared memory.** Data jobs are chunk-parallel SQL over uploaded blobs;
  there is no distributed join across nodes beyond map→reduce. If your query
  needs global state, it won't fit.
- **Sharding is network-bound.** The planner warns below ~200 Mbps links and
  expects crawl speeds below ~60 Mbps. Sharded inference across the open
  internet is a demo, not a deployment.
- **Ephemeral nodes vanish.** Cloud Shell / spot nodes take burst work but
  never vote or hold state; anything they held must be re-fetched when they go.
- **Cloud Shell constraints.** Shells sleep, `$HOME` fills up (use
  `weave-fleet add --home`), binaries are rebuilt per arch and re-uploaded —
  see [docs/fleet.md](docs/fleet.md).
- **Windows: untested.** Windows-specific code paths exist but no crew has
  validated them; `install/install.ps1` is header-labeled UNTESTED.
- **Relay trust model.** Peer traffic is end-to-end mTLS (opaque to the relay),
  but dashboard/API traffic through a relay's `/c/<cluster>/...` proxy —
  including your admin bearer token — passes through the relay operator.
  Run your own relay (`weave relay`) if that matters to you.
- **Single admin token.** Anyone with `admin_token` owns the cluster. Protect
  the head's `~/.weave` accordingly; there is no RBAC or rotation UI.
- **Quorum.** Only head-candidate nodes vote; losing quorum needs
  `weave recover` on one node (single-voter repair). Ephemeral/worker loss is
  routine; head loss without a surviving voter is not.

Full version: [docs/limits.md](docs/limits.md).

## Install / build

```sh
./install/install.sh            # macOS/Linux: Go check, go build ./..., DuckDB CLI
```

Windows: `install/install.ps1` (best effort, UNTESTED). llama.cpp
(`llama-server` + `ggml-rpc-server` at pinned commit `a386950…`) is a separate
source build — the installer prints the exact steps. Details:
[docs/models.md](docs/models.md).

## Docs

- [docs/quickstart.md](docs/quickstart.md) — LAN join, remote join via relay, first job, first model
- [docs/architecture.md](docs/architecture.md) — components, transports, state, ports
- [docs/cli.md](docs/cli.md) — every `weave` command and flag
- [docs/api.md](docs/api.md) — HTTP endpoints + auth + dashboard map
- [docs/data-jobs.md](docs/data-jobs.md) — the map/reduce SQL contract
- [docs/models.md](docs/models.md) — serving modes, planner, llama.cpp build
- [docs/fleet.md](docs/fleet.md) — Cloud Shell burst nodes
- [docs/relay.md](docs/relay.md) — running a relay, trust model
- [docs/limits.md](docs/limits.md) — honest limits
- [docs/benchmarks.md](docs/benchmarks.md) — measurements (PENDING until crews land)
