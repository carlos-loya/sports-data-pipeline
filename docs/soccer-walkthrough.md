# One match, from the source to your screen

The match: **Arsenal 3-0 Coventry City**, 21 August 2026, the first game of the 2026-2027
Premier League. The pipeline has three layers, often called Bronze, Silver and Gold: keep the raw
thing, clean it, then shape it for questions.

## 0. The sources

Two free sites publish this match.

- football-data.co.uk, one line in a spreadsheet file (`E0.csv`, their code for the Premier League):
  `E0,21/08/2026,20:00,Arsenal,Coventry,3,0,H,...` then shots, corners, cards, xG and odds.
- openfootball, one line of text: `20:00  Arsenal FC  v Coventry City FC  3-0 (2-0)`

## 1. Extract into Bronze

`extractors/soccer/extract.py` downloads both files and saves them **unchanged** under
`data/bronze/soccer/`. If we later find a parsing bug, we fix the code and rerun; no new download.
It waits 3 seconds between requests, and if a site refuses, the run fails. (The old scraper's
site blocked it, the task quietly skipped, and Airflow showed green for months with zero soccer
matches. That is why failing loudly matters.)

## 2. Clean and merge into Silver

`soccer/parse.py` reads each file into a table. `soccer/silver.py` then makes one row out of two:

| Problem | What happens to this match |
|---|---|
| Different names | `Coventry` and `Coventry City FC` both become `Coventry City` (`config/soccer_teams.yaml`) |
| Different clocks | football-data's 20:00 is UK time (summer: UTC+1), stored as `19:00` UTC. The date is kept as the date in England |
| Is it the same match? | Same season, home and away, a few days apart at most: yes |
| Do they agree? | Both say 3-0, so `crosschecked = true`. A mismatch would be listed as a warning |

It gets a stable id, `617f3309cbc0`, built from the league, season and clubs (not the date, so a
postponed match keeps its id).

## 3. Load into Gold

`soccer/gold.py` first runs the quality checks (unknown club, duplicate, a club playing twice in
a day). If one fails, Gold is not touched. Otherwise the match is spread over tables in
`data/gold/sports_analytics.duckdb`, split by **when the fact was knowable**:

| Table | This match | Known |
|---|---|---|
| `soccer_matches` | 3-0, `H`, referee T Bramall | after the match |
| `soccer_match_stats` | half time 2-0, shots 20-4, xG 1.88-0.20 | after the match |
| `soccer_match_odds` | average home price 1.19 days before, 1.20 at kickoff | before / at kickoff |
| `v_soccer_pre_match` | Arsenal: 15 points from their last 5, 89 days' rest. Coventry: no history here (just promoted) | before the match |

That split matters for modelling. A model that predicts this match may only see the last row (and
earlier odds). If the 20 shots leaked into its inputs it would look brilliant in testing and fail
with real money. This is called **data leakage**, and a test checks that the pre-match view never
includes the match itself.

## 4. View

The dashboard (`dashboard/`) takes a private copy of the Gold file, asks it SQL questions
(`dashboard/src/server/queries.ts`) and draws the answers. This match adds 3 points to Arsenal's
row, a blue **W** to their form, the first step of their points line, and shows up under Results;
hover it for the stats and closing odds.

## Who runs it

Airflow runs the DAG `sports_data_pipeline` every day at 06:00 UTC: `extract_soccer` downloads,
`load_soccer` does steps 2 and 3. On your own PC: `uv run python scripts/backfill.py --sport soccer`.
