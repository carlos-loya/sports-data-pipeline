"""Build the ``app`` schema the dashboard reads.

    uv run python -m sports_pipeline.insights.build

Silver is written for NBA and NFL here (soccer's is written by the soccer pipeline).
"""

from __future__ import annotations

import json
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import duckdb
import pandas as pd

from sports_pipeline.config import PROJECT_ROOT, get_settings
from sports_pipeline.insights import analysis, sources
from sports_pipeline.insights.lineage import soccer_lineage
from sports_pipeline.storage.parquet_store import write_parquet
from sports_pipeline.utils.logging import get_logger

log = get_logger(__name__)

BRONZE_DIRS = {"soccer": "soccer", "nba": "basketball/nba_api", "nfl": "football/nflverse"}
STALE_AFTER_DAYS = 3


def coverage(games: pd.DataFrame, team_games: pd.DataFrame) -> pd.DataFrame:
    stats_column = {"soccer": "shots", "nba": "off_rtg", "nfl": "epa_play"}
    rows = []
    for (sport, league, season), block in games.groupby(["sport", "league", "season"]):
        played = block[block["status"] == "played"]
        sides = team_games[team_games["game_id"].isin(played["game_id"])]

        def with_value(column: str, frame: pd.DataFrame = sides) -> int:
            if column not in frame:
                return 0
            return int(frame.dropna(subset=[column])["game_id"].nunique())

        rows.append({
            "sport": sport, "league": league, "season": season,
            "played": len(played),
            "regular": int((played["stage"] == "regular").sum()),
            "upcoming": int((block["status"] == "scheduled").sum()),
            "with_odds": int(played["p_home"].notna().sum()),
            "with_stats": with_value(stats_column[sport]),
            "with_xg": with_value("xg"),
            "first": played["game_date"].min() if len(played) else None,
            "last": played["game_date"].max() if len(played) else None,
        })  # fmt: skip
    return pd.DataFrame(rows)


def issues(games: pd.DataFrame, freshness: pd.DataFrame, today: date) -> pd.DataFrame:
    """Only things that are wrong now. Permanent gaps belong in the coverage table."""
    rows = []
    for f in freshness.itertuples():
        age = (datetime.now(UTC).replace(tzinfo=None) - f.fetched_at).days
        if age > STALE_AFTER_DAYS:
            rows.append({"sport": f.sport, "severity": "warning", "count": 1,
                         "message": f"Newest download is {age} days old"})  # fmt: skip
    cutoff = today - timedelta(days=1)
    missing = games[
        (games["status"].isin(["awaiting", "scheduled"])) & (games["game_date"] < cutoff)
    ]
    for (sport, league), block in missing.groupby(["sport", "league"]):
        message = f"{league}: {len(block)} past games without a result yet"
        rows.append(
            {"sport": sport, "severity": "warning", "count": len(block), "message": message}
        )
    return pd.DataFrame(rows, columns=["sport", "severity", "count", "message"])


def build(
    bronze_dir: Path, silver_dir: Path, db_path: Path, today: date | None = None
) -> dict[str, int]:
    today = today or datetime.now(UTC).date()
    readers = {
        "soccer": lambda: sources.soccer(silver_dir),
        "nba": lambda: sources.nba(bronze_dir, today),
        "nfl": lambda: sources.nfl(bronze_dir, today),
    }
    games_by_sport, sides_by_sport, freshness = [], [], []
    for sport, read in readers.items():
        folder = bronze_dir / BRONZE_DIRS[sport]
        files = [p for p in folder.rglob("*") if p.is_file()] if folder.exists() else []
        if not files:
            log.warning("no_data_for_sport", sport=sport)
            continue
        games, box = read()
        if sport != "soccer":
            write_parquet(games, silver_dir / sport / "games.parquet")
            write_parquet(box, silver_dir / sport / "team_games.parquet")
        games_by_sport.append(games)
        sides_by_sport.append(analysis.enrich(games, box))
        newest = max(p.stat().st_mtime for p in files)
        freshness.append({
            "sport": sport,
            "fetched_at": datetime.fromtimestamp(newest, UTC).replace(tzinfo=None),
        })  # fmt: skip
    if not games_by_sport:
        raise ValueError(f"no data found under {bronze_dir}")

    games = pd.concat(games_by_sport, ignore_index=True)
    team_games = pd.concat(sides_by_sport, ignore_index=True)
    games["p_model_home"] = float("nan")  # reserved for the user's own model
    teams = analysis.team_seasons(team_games)
    bins, summary = analysis.calibration(games)
    fresh = pd.DataFrame(freshness)
    lineage = soccer_lineage(bronze_dir, silver_dir, games, team_games)
    tables = {
        "games": games,
        "team_games": team_games,
        "teams": teams,
        "flags": analysis.flags(games, team_games, teams, today),
        "calibration": bins,
        "calibration_summary": summary,
        "coverage": coverage(games, team_games),
        "freshness": fresh,
        "issues": issues(games, fresh, today),
        "lineage": pd.DataFrame({"json": [json.dumps(lineage)]}),
        "meta": pd.DataFrame({"built_at": [datetime.now(UTC).replace(tzinfo=None)],
                              "today": [today]}),  # fmt: skip
    }
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = duckdb.connect(str(db_path))
    try:
        conn.execute("CREATE SCHEMA IF NOT EXISTS app")
        conn.execute("BEGIN")
        for name, frame in tables.items():
            conn.register("incoming", frame)
            conn.execute(f"CREATE OR REPLACE TABLE app.{name} AS SELECT * FROM incoming")
            conn.unregister("incoming")
        conn.execute("COMMIT")
    finally:
        conn.close()
    counts = {name: len(frame) for name, frame in tables.items()}
    log.info("app_tables_built", **counts)
    return counts


def build_from_settings() -> dict[str, int]:
    storage = get_settings().storage
    return build(
        PROJECT_ROOT / storage.bronze_path,
        PROJECT_ROOT / storage.silver_path,
        PROJECT_ROOT / storage.duckdb_path,
    )


if __name__ == "__main__":
    print(build_from_settings())
