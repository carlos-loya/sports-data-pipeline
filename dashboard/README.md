# Soccer dashboard

League tables, results, form, scoring trends and data health for Premier League, La Liga and
Liga MX, read from the Gold DuckDB file.

```bash
# from the repo root, once: get the data (about 3 minutes the first time)
uv run python scripts/backfill.py --sport soccer

cd dashboard
npm ci
npm start            # http://127.0.0.1:8460
```

`npm run check` type-checks, `npm test` runs the tests. Settings: `DUCKDB_PATH`, `PORT`, `HOST`
(default `127.0.0.1`: there is no sign-in, so only this PC can reach it).

It queries a **copy** of the database, refreshed when the original changes, so it never blocks
the pipeline's writes.

## Why a custom app

Same stack as Master Control (Bun + Preact), with Observable Plot for charts and SQL in
`src/server/queries.ts`. What comes next (model probabilities beside market prices, a paper-trade
ledger) needs pages that take input and keep state, which the report-style tools are weak at.

| Option | Good at | Why not here |
|---|---|---|
| **Custom Bun + Preact** (chosen) | Anything; matches Master Control | More code to own; adds TypeScript to a Python repo |
| Evidence | SQL in markdown to a polished static report, DuckDB built in | Static: custom tools and anything that writes need a second app |
| Observable Framework | Excellent charts (Plot), static site | Same static limit |
| Grafana (on the cluster) | Time series, alerts | Weak at league tables and match cards; DuckDB needs a plugin; custom views mean writing plugins |
| Superset / Metabase | Ad-hoc SQL and charts with no code | Heavy for a 4 GB Pi; DuckDB via add-on drivers; hard to extend into our own tools |

Grafana stays the right place for alerting on a stale or failed pipeline.

## Deploying to the cluster later (not done)

1. Build `dashboard/Dockerfile` for arm64 and push to `192.168.1.126:30500/soccer-dashboard`.
2. In pi-cluster (`apps/airflow`), add a Deployment in namespace `sports-pipeline`, pinned to
   `iniesta` (the `airflow-data` volume lives there and is ReadWriteOnce), mounting that claim at
   `/data` with `readOnly: true`, with `ignoreDifferences` for `/spec/replicas` as other apps have.
   It needs roughly 200 MB of memory plus room in `/tmp` for the database copy (~100 MB today).
3. A NodePort Service annotated `master-control/name: Soccer data`, so it appears in Master Control.

The pipeline itself needs a **new image tag** (e.g. `sports-pipeline:0.4.0`) in `airflow.yaml`, in
all four places. Change it outside the 06:00 UTC run. No new secrets, variables or volumes. The
first run downloads about 56 files (~3 minutes).
