# CLAUDE.md

## What this is
Medallion pipeline (Bronze → Silver → Gold) for soccer (Premier League, La Liga, Liga MX), NBA
and NFL: Python, Parquet, DuckDB, Airflow, plus a dashboard. A personal, non-commercial project
for learning data engineering and predictive models, and a resume piece. No plan to trade for
profit. The owner is learning, so explain as you build.

## Never without the user
- **Merge to `main`. A merge deploys to the home cluster by itself**, docs-only merges included.
- Commit raw or derived match data (this repo is public), or put the dashboard or its data on a
  public address (football-data.co.uk terms: private, non-commercial use only).
- Get around a source that blocks scripts: no stealth fetchers, fake browser headers or ignored
  robots rules. Sources, their terms and the rejected ones: [README.md](README.md#data-sources).
- Delete or rebuild the live data, or place a bet or trade on anything built from it.

## Where things live
| Path | What |
|---|---|
| `src/sports_pipeline/extractors/` | Sources to Bronze (`soccer/`, `nba/`, `nfl/`) |
| `src/sports_pipeline/soccer/` | Soccer parse, merge (Silver), Gold and quality checks |
| `src/sports_pipeline/transformers/`, `loaders/` | NBA/NFL Silver, DuckDB Gold and views |
| `src/sports_pipeline/insights/` | Builds the `app.*` tables the dashboard reads |
| `dags/` | `sports_data_pipeline` (daily 06:00 UTC), `maintenance_pipeline` (Sundays) |
| `dashboard/` | Bun + Preact app, SQL in `src/server/queries.ts`: [README](dashboard/README.md) |
| `config/` | `settings.yaml`, then `settings.<ENVIRONMENT>.yaml` on top |
| `deploy/` | Kubernetes manifest for the dashboard |

Walkthrough of one match: [docs/soccer-walkthrough.md](docs/soccer-walkthrough.md).

## Run and test
- `uv sync --extra dev`; `uv run pytest`; `uv run ruff check .`; `make init-db` (DuckDB schema)
- `uv run python scripts/backfill.py --sport all` downloads and builds. Add `--skip-extract` to
  rebuild from files already on disk without fetching.
- Dashboard: `cd dashboard && npm ci && npm start` (http://127.0.0.1:8460);
  `npm run check`, `npm test`, `npm run build`
- CI (`.github/workflows/ci.yml`) also imports every module and DAG, with the `airflow` extra.

## How it deploys
Green CI on `main` publishes the `release` branch. Argo CD applies `deploy/` from it (don't apply
by hand). A helper beside the Airflow scheduler switches DAGs and code, only when nothing is
running and not from 05:45 to 06:10 UTC. To go back, revert on `main`.

A changed `uv.lock` needs a new image and tag, set in the `pi-cluster` repo. Until then the helper
refuses the release and the pipeline stays on the old code, though the dashboard still updates.

## Traps
- A green run can hide NBA or NFL failures: `transform_and_load` catches and prints them. Check
  the logs or row counts. Soccer raises on a blocked source or bad data.
- Bronze keeps a file per extract date and the transforms read all of them, so keep
  deduplication in place (without it NBA player rows reached 1.79M).
- The cluster runs with `ENVIRONMENT=dev`, so `config/settings.dev.yaml` applies live.
- The DAG's season params (NBA `2024-25`, NFL `2024`) decide `gold.nba_games` and
  `gold.nfl_games`; the `app.*` tables hold more seasons.
- DuckDB takes one writer: keep the DAG's writing tasks in a chain.
- `app.games.p_model_home` is empty on purpose, reserved for the user's own model.

## Code style and docs
- ruff, line length 100, Python 3.11; type hints; Pydantic schemas; `datetime.now(UTC)`, not `utcnow()`.
- **Any change to tables, columns, sources or transformations must update
  [docs/data-dictionary.md](docs/data-dictionary.md).** This is a hard requirement.
