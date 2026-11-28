# Data jobs

`weave run` is chunk-parallel SQL: each map task runs your SQL against a local
`input` view over its chunk; an optional reduce runs over all map outputs.
Engines: the staged DuckDB CLI (`~/.weave/duckdb/`, see `internal/engine`).

## Contract

- `MapSQL` and `ReduceSQL` both read a view named **`input`**.
- Inputs: CSV (header + union-by-name), Parquet, or JSON/NDJSON (by extension).
- Output format is Parquet; row counts are reported per task.
- Default target chunk ~96 MB (`--chunk-mb`); empty reduce = concatenate map
  outputs.
- Result: `GET /api/v1/jobs/<id>/output` once `state == done`.

## Examples

```sh
weave put a.csv b.csv
# per-region totals, single concatenated output
weave run --map "SELECT region, sum(amount) AS total FROM input GROUP BY region" a.csv b.csv
# with a reduce over map outputs
weave run --map "SELECT region, amount FROM input WHERE amount > 100" \
          --reduce "SELECT region, sum(amount) AS big_total FROM input GROUP BY region" \
          a.csv b.csv
weave job <id>        # per-task rows/ms/errors + event log
```

## Limits (verified, not marketing)

- No cross-chunk state: a map task sees only its chunk. Anything needing a
  global shuffle must fit the map→reduce shape above.
- Inputs must be on the head first (`weave put` uploads them); workers fetch
  chunks peer-to-peer with head fallback.
- One DuckDB subprocess per phase with memory/thread caps; a 30-minute task
  timeout kills runaways (`internal/engine`).
