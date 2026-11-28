# Quickstart

Prerequisites: Go ≥ 1.24 (`go version`), plus the installer:

```sh
./install/install.sh          # builds ./..., stages DuckDB CLI into ~/.weave/duckdb/
```

## 1. Create the cluster (head)

```sh
weave init --name mycluster   # add --relay <url> now if remote nodes will join, or later
weave serve                   # public API + dashboard on :8787
```

`init` writes `~/.weave/config.json`, the node identity, and `ca.json` — the
cluster CA. This is the one explicit "create a cluster" act; keep `~/.weave`
safe, it holds `admin_token`.

## 2. Join a second machine (same LAN)

On the head:

```sh
weave token                   # prints a wv1_ join token (join secret, NOT the admin token)
```

On the new machine (with `weave` built there, or copy the binary):

```sh
weave join <token>            # waits for approval, fetches its cert, then serves
```

Back on the head:

```sh
weave pending                 # list join requests (name, id, key fingerprint)
weave approve <node-id>       # or: weave init --auto-approve (anyone with a token joins silently)
```

Flags: `--ephemeral` (burst node, never votes), `--head-candidate` (this node
may hold raft state and vote; plain joins are workers), `--no-start` (fleet
mode: write config now, serve after approval), `--name`.

## 3. Look at it

- CLI: `weave status`, `weave nodes`
- Dashboard: `http://<head>:8787/` + admin token from the head's
  `~/.weave/config.json` (`?token=` URL param also works).

## 4. First data job

```sh
weave put sales.csv
weave run --map "SELECT region, sum(amount) AS total FROM input GROUP BY region" sales.csv
weave jobs                    # states; weave job <id> for task detail
weave cancel <job-id>         # if needed
```

Uploads are content-addressed (SHA-256); already-present blobs are skipped.
See [data-jobs.md](data-jobs.md) for the SQL contract.

## 5. First model

Build or fetch llama.cpp first ([models.md](models.md)), then:

```sh
weave serve-model model.gguf --name mymodel   # --replicas N, --ctx 4096, --force
weave models
curl http://127.0.0.1:8787/v1/chat/completions -H "Authorization: Bearer $ADMIN" \
  -d '{"model":"mymodel","messages":[{"role":"user","content":"hi"}]}'
weave stop-model mymodel
```

If the planner thinks the setup will be slow it aborts with HTTP 409 and a
plan; re-run with `--force` to serve anyway.

## Remote nodes / cloud burst

- Different networks: run a relay and re-issue tokens with `--relay`
  ([relay.md](relay.md)).
- Cloud Shell VMs: `weave-fleet add/ls/up/ssh/logs/down` ([fleet.md](fleet.md)).
