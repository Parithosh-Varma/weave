# Architecture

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

## Agents and roles

Every machine runs one `node.Agent` (`weave serve`). Role comes from join
time: `head-candidate` nodes may hold raft state and vote; plain and
`--ephemeral` joins are `worker`s (burst compute only). The leader runs the
`sched.Scheduler`: chunking, placement, leases, cancel, plus model health
checks. Followers forward mutating API calls to the leader over the peer mesh
(`X-Weave-Forwarded`).

## Transports (three tiers)

1. **LAN** — mDNS/seed discovery (`internal/discovery`), direct TCP.
2. **Direct** — configured/static peer addresses over the internet.
3. **Relay** — both sides dial out over WebSocket; the relay pairs them
   (`{"t":"paired"}`) and forwards opaque binary frames. A head also registers
   as `role=proxy` so the relay forwards plain HTTPS for `/c/<cluster>/...`
   (dashboard + enrollment from anywhere).

Every peer connection is: TCP-or-relay → TLS 1.3 with the cluster CA → yamux
session. Each stream starts with one byte: `H` (internal HTTP API) or `T`
(raw TCP tunnel, allowlisted to Weave's own ports only). Link quality
(RTT/Mbps per pair, probed every ~30s) feeds the model planner and shows up
on the dashboard.

## State

Durable facts (node records, approvals, jobs, model specs) live in a raft log
(hashicorp raft, persisted under `~/.weave/raft/`). Volatile runtime (loads,
leases, link measurements) is rebuilt from heartbeats on the leader.
`weave recover` forces single-voter mode — run once, on the freshest node,
after quorum loss.

## Data path

Uploads → content-addressed blobs (`internal/cas`, SHA-256) → scheduler splits
inputs into ~96 MB chunks → workers run DuckDB map SQL → reduce over map
outputs → result blob fetchable via `GET /api/v1/jobs/<id>/output`.
Weights for models travel the same blob path (peer fetch with head fallback).

## Identity

One ECDSA P-256 CA per cluster, created by `weave init`. Nodes hold a
CA-signed cert (CN = node id). Join tokens (`wv1_...`) carry the *join secret*;
the dashboard/CLI API uses the separate *admin token*. Losing the CA means
re-creating the cluster.

## Ports

8787 public API+dashboard · 8788 internal API (reserved) · 8790 peer mTLS ·
8791 raft (over peer mesh) · 8795 relay. All except the relay default are
per-node config (`~/.weave/config.json`).
