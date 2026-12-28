# Sports Data Pipeline

Sports data collection and ETL pipeline with medallion architecture (Bronze → Silver → Gold).

## Data Sources

**Purpose:** a personal, non-commercial project for learning to build predictive models, and a
portfolio piece. There is no plan to trade for profit. Raw data stays out of git and off public
pages.

| Source | Used for | How and on what terms |
|---|---|---|
| football-data.co.uk | Soccer results, match stats, closing odds | Plain CSV downloads (no scraping library needed). Its terms: "intended for private individuals only, NOT commerical or data training products using automated bots/scrapers/AI". Used on the personal, non-commercial basis above: honest user agent, slow, cached, finished seasons once |
| openfootball | Fixtures and results | Public domain text files |
| TheSportsDB | Liga MX fixtures and match stats | Free API with its published key, fetched through [Scrapling](https://github.com/D4Vinci/Scrapling) with `robots_txt_obey`. Terms allow the official API endpoints, not scraping the site |
| NBA.com stats (`nba_api`) | Games, box scores, schedule | |
| nflverse (`nflreadpy`) | NFL games, betting lines, weekly team stats | Open data |

Scrapling is used only to fetch politely (robots rules, fixed delay, one request at a time). Its
browser impersonation and fake headers are switched off, and its stealth fetchers are not used.
Sources that block scripts stay out. Looked at and not used: FBref (blocks scripts), Understat
(returned a holding page to every request, so neither data nor terms could be read), ligamx.net
(refused), ESPN, Flashscore and FotMob (their robots rules or terms restrict automated use),
fixturedownload.com and worldfootball.net (not needed; worldfootball challenges scripts).

Known gaps: Liga MX match stats are patchy (the free endpoint returns at most five statistics a
match and limits bursts); xG exists only for the current European season; no NBA odds; no
upcoming soccer odds until football-data publishes them.

## Architecture

```
soccer files / nba_api / nflreadpy  →  Bronze (raw)  →  Silver (cleaned)  →  Gold (DuckDB + feature tables)
```

- **Bronze**: Raw extracts stored as partitioned Parquet files
- **Silver**: Deduplicated, validated, and normalized data
- **Gold**: DuckDB analytical tables with rolling form, head-to-head, and team summary views

## Documentation

- **[One match, source to screen](docs/soccer-walkthrough.md)** — how the soccer pipeline works, in plain language
- **[Dashboard](dashboard/README.md)** — `cd dashboard && npm ci && npm start`, then http://127.0.0.1:8460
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
