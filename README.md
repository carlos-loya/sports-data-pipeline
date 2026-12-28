# Sports Data Pipeline

Sports data collection and ETL pipeline with medallion architecture (Bronze → Silver → Gold).

## Data Sources

- **football-data.co.uk** — Soccer results, match stats and odds (Premier League, La Liga, Liga MX); personal use only
- **openfootball** — Soccer fixtures, stages and a score cross-check (public domain)
- **nba_api** — NBA game results, team stats, player stats
- **nflreadpy** — NFL game schedules/scores and player stats (passing, rushing, receiving)

## Architecture

```
soccer files / nba_api / nflreadpy  →  Bronze (raw)  →  Silver (cleaned)  →  Gold (DuckDB + feature tables)
```

- **Bronze**: Raw extracts stored as partitioned Parquet files
- **Silver**: Deduplicated, validated, and normalized data
- **Gold**: DuckDB analytical tables with rolling form, head-to-head, and team summary views

## Documentation

- **[One match, source to screen](docs/soccer-walkthrough.md)** — how the soccer pipeline works, in plain language
- **[Soccer dashboard](dashboard/README.md)** — `cd dashboard && npm ci && npm start`, then http://127.0.0.1:8460
- **[Data Dictionary](docs/data-dictionary.md)** — Complete reference for every table and column across Bronze, Silver, and Gold layers
- **[Power BI Guide](docs/powerbi-guide.md)** — How to import silver Parquet files into Power BI Desktop

## Quick Start

```bash
make install-dev   # Install with dev dependencies
make init-db       # Initialize DuckDB schema
make test          # Run tests
make lint          # Lint check
```

## Backfill

Run the backfill script to populate historical data outside of Airflow:

```bash
# Backfill all sports, all configured seasons
uv run python scripts/backfill.py

# Single sport
uv run python scripts/backfill.py --sport soccer

# Specific sport and season
uv run python scripts/backfill.py --sport football --season 2024

# Re-run transform/load on existing bronze data (skip extraction)
uv run python scripts/backfill.py --skip-extract

# Extract + transform only, skip gold feature building
uv run python scripts/backfill.py --skip-gold
```

Available sports: `soccer`, `basketball`, `football`, `all` (default).

## Airflow

Requires Airflow 3.1+ (runs via Docker Compose with PostgreSQL backend):

```bash
make airflow-up    # Start Airflow + Postgres
make airflow-down  # Stop services
```

Access the Airflow UI at `http://localhost:8080` (admin/admin).

DAGs:
- `sports_data_pipeline` — Daily ingestion at 06:00 UTC
- `maintenance_pipeline` — Weekly vacuum on Sundays

## Project Structure

```
src/sports_pipeline/
├── extractors/       # Data extraction (soccer files, NBA, NFL)
├── soccer/           # Soccer: parse, merge (Silver), Gold + quality checks
├── transformers/     # Bronze → Silver transforms
├── loaders/          # DuckDB loader, gold builder, views
├── models/           # Pydantic schemas (bronze/silver/gold)
├── storage/          # Parquet store + path utilities
├── quality/          # Data quality checks
├── utils/            # Logging, rate limiter, retry
├── config.py         # Settings from YAML + env
└── constants.py      # Project constants
```
