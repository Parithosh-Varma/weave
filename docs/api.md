# HTTP API

Base: `http://<head>:8787`. Source of truth: `internal/api/*.go` routes.

## Auth

- Enrollment (`POST /api/v1/enroll`, `GET /api/v1/enroll/status`): join-secret
  header `X-Weave-Join-Secret`, no admin token.
- Everything else: `Authorization: Bearer <admin_token>` (or `?token=`).
  `admin_token` is in the head's `~/.weave/config.json`. It is **not** the
  `weave token` output (that is a join token for new nodes).
- 401 body: `{"error": ...}`. Follower heads forward mutating calls to the
  leader over the peer mesh.

## Endpoints

| Method + path | Auth | Notes |
|---|---|---|
| `GET /healthz` | none | `{ok, node, leader}` |
| `GET /` | none | single-file dashboard (`dashboard.html`) |
| `POST /api/v1/enroll` | join secret | body: node id, name, class, CSR, hw, addrs → `{status: approved\|pending\|denied, ...}` |
| `GET /api/v1/enroll/status?node=` | join secret | `{status: approved\|pending}` |
| `GET /api/v1/state` | admin | cluster, self, leader, nodes, jobs, models, pending count, now |
| `GET /api/v1/pending` | admin | join requests (id, name, fingerprint, CSR) |
| `POST /api/v1/nodes/<id>/approve` | admin, leader | issue cert |
| `POST /api/v1/nodes/<id>/pause` | admin, leader | stop scheduling onto node |
| `POST /api/v1/nodes/<id>/resume` | admin, leader | reverse of pause |
| `DELETE /api/v1/nodes/<id>` | admin, leader | revoke cert, drop node |
| `PUT /api/v1/blobs/<sha256>` | admin, leader | raw body upload |
| `GET /api/v1/blobs/<sha256>` | admin | download |
| `HEAD /api/v1/blobs/<sha256>` | admin | existence probe (used by `put` to skip re-upload) |
| `GET /api/v1/jobs` | admin | list |
| `POST /api/v1/jobs` | admin, leader | `{name, data:{inputs, map_sql, reduce_sql?, chunk_bytes?, output_format?}}` → 201 |
| `GET /api/v1/jobs/<id>` | admin | `{job, tasks}` |
| `POST /api/v1/jobs/<id>/cancel` | admin, leader | `{ok:true}` |
| `GET /api/v1/jobs/<id>/output` | admin | result parquet once `state==done` |
| `GET /api/v1/models` | admin | live `ModelStatus[]` |
| `POST /api/v1/models` | admin, leader | `{name, gguf, gguf_name, size_bytes, replicas?, context_len?, force?}` → 201, or 409 plan-warning |
| `GET /api/v1/models/<name>` | admin | one status |
| `DELETE /api/v1/models/<name>` | admin, leader | stop everywhere |
| `GET /v1/models` | admin | OpenAI-style list (ready/degraded only) |
| `POST /v1/chat/completions`, `POST /v1/completions` | admin | proxied to the serving node; `model` selects deployment |

Leader-only mutations on a follower return 503 (`no leader elected yet`) or
502 (`leader unreachable`) as JSON errors.

## Dashboard map

One file, no build step. Each control maps to exactly one endpoint above:

state → Nodes/Jobs/Models/Links cards · pending → Pending card ·
node pause/resume/remove → `POST/DELETE /api/v1/nodes/<id>/…` ·
job cancel/detail → `/api/v1/jobs/<id>[/cancel]` ·
model stop → `DELETE /api/v1/models/<name>`.
Token field stores to `localStorage`; `?token=` in the URL seeds it.
