# Limits

Modest, verifiable, no marketing. Each item traces to code or to an explicit
lack of validation.

- **No shared memory.** Jobs are chunk-parallel map→reduce over uploaded
  blobs. There is no distributed shuffle, no cross-chunk join, no shared
  address space. (`internal/engine`, `internal/sched` chunking.)
- **Sharding is network-bound.** The planner's own heuristic: below ~150–200
  Mbps links sharded inference drops to single-digit tok/s; below ~60 Mbps it
  says so outright. Sharding across the internet proves the plumbing, not a
  serving strategy. (`internal/model/planner.go`.)
- **Ephemeral nodes are cattle.** They never vote, never hold state, and
  vanish (Cloud Shell sleep/recycle, spot reclaim). Work they held is
  re-fetched or recomputed. (`cmd/weave join --ephemeral`, `cmd/weave-fleet`.)
- **Cloud Shell constraints.** Small disk (use fleet `--home`), sleeping
  shells, per-arch binary rebuilds, no llama.cpp provisioning. See
  [fleet.md](fleet.md).
- **Windows: untested.** Windows-specific files exist (`internal/hw`,
  `findDuckDB` has a `windows-amd64` case) but no validation runs exist here;
  the agent even looks for a `duckdb` file name that on Windows would be
  `duckdb.exe`. `install/install.ps1` is labeled UNTESTED for exactly this
  reason.
- **Relay trust.** Peer mTLS is end-to-end (opaque relay), but head-proxy
  HTTPS through a relay is visible to the relay operator, admin token
  included. Run your own relay for sensitive use. See [relay.md](relay.md).
- **One admin token, no RBAC.** `admin_token` == full control (approve nodes,
  revoke, cancel, stop models, read all blobs). No roles, no rotation UI;
  protect the head's `~/.weave`.
- **Quorum is manual to repair.** Only head-candidates vote. Lose quorum and
  one owner runs `weave recover` on the freshest node — there is no automatic
  reconfiguration UI.
- **No promised performance.** Planner tok/s baselines are warning
  heuristics. Measured numbers live in [benchmarks.md](benchmarks.md), which
  is PENDING until the DATA/MODELS/CHAOS crews land.
