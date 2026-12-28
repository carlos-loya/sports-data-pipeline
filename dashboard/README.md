# Form Book (sports dashboard)

Soccer (Premier League, La Liga, Liga MX), NBA and NFL, read from the `app` tables in the Gold
DuckDB file. What each screen is for: [DESIGN.md](DESIGN.md).

```bash
# from the repo root: get the data and build the app tables
uv run python scripts/backfill.py --sport all
# later, to rebuild from files already downloaded, without fetching anything
uv run python scripts/backfill.py --sport soccer --skip-extract

cd dashboard
npm ci
npm start            # http://127.0.0.1:8460
```

`npm run check` type-checks, `npm test` runs the tests. Settings: `DUCKDB_PATH`, `PORT`, `HOST`
(default `127.0.0.1`: there is no sign-in, so only this PC can reach it).

It queries a **copy** of the database, refreshed when the original changes, so it never blocks
the pipeline's writes.

**Keep it private.** It shows football-data.co.uk data, collected for personal, non-commercial
learning (see the main README). Do not put it on a public address.

## Why a custom app

Same stack as Master Control (Bun + Preact), Observable Plot for charts, SQL in
`src/server/queries.ts`, and the measures themselves in Python where they are tested
(`src/sports_pipeline/insights/`). Report tools (Evidence, Observable Framework) are static, and
Grafana or Metabase are weak at match pages. Grafana stays the place for pipeline alerts.

## Deploying to the cluster later (not done)

1. Build `dashboard/Dockerfile` for arm64 and push to `192.168.1.126:30500/sports-dashboard`
   (the Dockerfile has not been built here).
2. In pi-cluster (`apps/airflow`), add a Deployment in namespace `sports-pipeline`, pinned to
   `iniesta` (the `airflow-data` volume lives there and is ReadWriteOnce), mounting that claim at
   `/data` with `readOnly: true`, with `ignoreDifferences` for `/spec/replicas` as other apps have.
   It needs roughly 300 MB of memory plus room in `/tmp` for the database copy.
3. A NodePort Service annotated `master-control/name: Sports data`, so it appears in Master Control.

The pipeline needs a **new image tag** in `airflow.yaml`, in all four places. Change it outside
the 06:00 UTC run. No new secrets, variables or volumes.
