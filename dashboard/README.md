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

## How it deploys

Live at `http://<any node>:30460` (home network only). Merging to `main` is the whole procedure:
GitHub Actions tests and builds, then publishes the `release` branch.

- **Dashboard:** Argo CD applies `deploy/` from `release`; the new pod is ready before the old one goes.
- **Pipeline code and DAGs:** a helper beside the Airflow scheduler follows `release`. It switches
  only when nothing is running, never between 05:45 and 06:10 UTC, and only to files that are on
  `main` and import cleanly. A refused release leaves its pod not ready.
- **New dependencies (`uv.lock`):** need a new image and tag, set in the `pi-cluster` repo.

`main` takes changes only through a pull request. To go back, revert the merge in a new one.
