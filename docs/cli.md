# CLI reference

Global: `weave <command> [flags]`. `--head <url>` on most read/write commands
overrides the head URL from config. Source of truth is `weave --help` output
(`cmd/weave`); this page mirrors it.

| Command | What it does | Key flags |
|---|---|---|
| `weave init` | create a cluster on this machine (CA, ids, secrets) | `--name`, `--relay <url>`, `--auto-approve` |
| `weave token` | print a join token for a new node | `--lan-only` (omit relay URL) |
| `weave join <token>` | enroll, wait for approval, fetch cert, serve | `--ephemeral`, `--head-candidate`, `--no-start`, `--name`, `--public-port`, `--peer-port` |
| `weave serve` | run the agent (head or worker) | `--head <url>`, `--public-port`, `--peer-port` (`start` is an alias) |
| `weave status` | pool overview: nodes, jobs, models, pending | `--head` |
| `weave nodes` | list nodes with hardware | `--head` |
| `weave pending` | list join requests awaiting approval | `--head` |
| `weave approve <node...>` | approve pending node(s) (no args = list) | `--head` |
| `weave put <file...>` | upload files to the blob store (prints hash) | `--head` |
| `weave run` | submit a data job (uploads inputs first) | `--map SQL` (required), `--reduce SQL`, `--name`, `--chunk-mb 96`, `--head` |
| `weave jobs` / `weave job <id>` | list jobs / task + event detail | `--head` (`--output` hint printed when done) |
| `weave cancel <job-id>` | cancel a job | `--head` |
| `weave serve-model <file.gguf>` | upload weights, plan, start serving | `--name`, `--replicas N`, `--ctx 4096`, `--force`, `--head` |
| `weave models` | list deployments (mode, state, est tok/s) | `--head` |
| `weave stop-model <name>` | stop a deployment everywhere | `--head` |
| `weave relay` | run the reference rendezvous relay | `--port 8795` |
| `weave leave` | prints removal instructions (owner revokes via API) | — |
| `weave recover` | force raft to single-voter (quorum repair, one node only) | — |
| `weave version` | print version | — |

Related binaries:

- `weave-relay` — same relay server as `weave relay` (standalone).
- `weave-fleet add|ls|up|ssh|logs|down` — Cloud Shell burst nodes; see
  [fleet.md](fleet.md).
