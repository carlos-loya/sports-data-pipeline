"""Write the soccer Silver data into the Gold DuckDB file, with quality and coverage tables."""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

import duckdb
import pandas as pd

from sports_pipeline.loaders.duckdb_loader import DuckDBLoader
from sports_pipeline.loaders.gold_builder import GoldBuilder
from sports_pipeline.loaders.views import init_schema
from sports_pipeline.soccer.silver import Silver

# Seasons complete when every club has met every other club twice.
EUROPEAN_SEASON_MATCHES = 380


def _replace(conn: duckdb.DuckDBPyConnection, table: str, frame: pd.DataFrame) -> None:
    conn.register("incoming", frame)
    conn.execute(f"CREATE OR REPLACE TABLE gold.{table} AS SELECT * FROM incoming")
    conn.unregister("incoming")


def quality_checks(silver: Silver) -> pd.DataFrame:
    """One row per problem found: check, severity, league, season, detail."""
    found: list[dict] = []

    def add(check: str, severity: str, league: str, season: str, detail: str) -> None:
        found.append(dict(
            check=check, severity=severity, league=league, season=season, detail=detail
        ))  # fmt: skip

    matches = silver.matches
    for league, name in silver.unmapped_teams:
        add("unmapped_team", "error", league, "", name)
    for _, row in matches[matches.match_id.duplicated(keep=False)].iterrows():
        add("duplicate_match", "error", row.league, row.season,
            f"{row.match_date} {row.home_team} v {row.away_team}")  # fmt: skip
    played = matches[matches.status == "played"]
    # A club cannot play twice on one day: the usual sign of a duplicate under two spellings.
    keys = ["league", "season", "match_date"]
    sides = pd.concat(
        played[[*keys, column]].rename(columns={column: "team"})
        for column in ("home_team", "away_team")
    )
    for _, row in sides[sides.duplicated(keep=False)].drop_duplicates().iterrows():
        add("team_twice_in_a_day", "error", row.league, row.season, f"{row.match_date} {row.team}")
    for _, row in matches[matches.status == "awaiting_result"].iterrows():
        add("missing_result", "warning", row.league, row.season,
            f"{row.match_date} {row.home_team} v {row.away_team}")  # fmt: skip
    for row in silver.disagreements.itertuples():
        add("score_disagreement", "warning", row.league, row.season, row.detail)

    regular = played[played.stage == "regular"]
    for (league, season, tournament), group in regular.groupby(["league", "season", "tournament"]):
        everyone = matches[(matches.league == league) & (matches.season == season)
                           & (matches.tournament == tournament)]  # fmt: skip
        teams = len(set(everyone.home_team) | set(everyone.away_team))
        expected = teams * (teams - 1) // (2 if tournament else 1)
        # A cancelled tournament (Liga MX, spring 2020) is short on purpose.
        unfinished = everyone.status.isin(["scheduled", "awaiting_result", "cancelled"]).any()
        current = season == matches[matches.league == league].season.max()
        if not tournament and expected != EUROPEAN_SEASON_MATCHES:
            # Too many clubs means one is in twice; too few means data is missing.
            severity = "error" if expected > EUROPEAN_SEASON_MATCHES else "warning"
            add("team_count", severity, league, season, f"{teams} clubs, expected 20")
        if not current and not unfinished and len(group) != expected:
            label = f"{tournament} " if tournament else ""
            add("incomplete_season", "warning", league, season,
                f"{label}{len(group)} of {expected} regular matches")  # fmt: skip
    return pd.DataFrame(found, columns=["check", "severity", "league", "season", "detail"])


def coverage(silver: Silver) -> pd.DataFrame:
    """How much we have per league, season and tournament."""
    matches = silver.matches.copy()
    played = matches.status == "played"
    matches["played"] = played
    matches["upcoming"] = matches.status == "scheduled"
    matches["missing"] = matches.status == "awaiting_result"
    matches["playoff"] = played & (matches.stage == "playoff")
    matches["with_stats"] = matches.match_id.isin(
        silver.stats.dropna(subset=["home_shots"]).match_id)  # fmt: skip
    matches["with_xg"] = matches.home_xg.notna()
    closing = silver.odds[silver.odds.timing == "closing"].match_id
    matches["with_closing_odds"] = played & matches.match_id.isin(closing)
    columns = ["played", "playoff", "upcoming", "missing", "with_stats", "with_xg",
               "with_closing_odds", "crosschecked"]  # fmt: skip
    return (
        matches.groupby(["league", "season", "tournament"], as_index=False)[columns]
        .sum()
        .sort_values(["league", "season", "tournament"])
    )


def load_gold(silver: Silver, db_path: Path | None = None) -> pd.DataFrame:
    """Replace the soccer tables. Returns the quality findings.

    Raises ``ValueError`` without touching Gold if a club name is unknown or a match is
    duplicated, because every table built on top would be wrong.
    """
    checks = quality_checks(silver)
    errors = checks[checks.severity == "error"]
    if not errors.empty:
        raise ValueError(f"soccer quality errors:\n{errors.head(30).to_string(index=False)}")

    matches = silver.matches
    loader = DuckDBLoader(db_path)
    conn = loader.get_connection()
    try:
        conn.execute("CREATE SCHEMA IF NOT EXISTS gold")
        conn.execute("BEGIN")
        _replace(conn, "soccer_matches", matches[matches.status == "played"])
        _replace(conn, "soccer_fixtures", matches[matches.status != "played"])
        _replace(conn, "soccer_match_stats", silver.stats)
        _replace(conn, "soccer_match_odds", silver.odds)
        _replace(conn, "soccer_sources", silver.sources.assign(
            fetched_at=silver.sources.fetched_at.dt.tz_localize(None)))  # fmt: skip
        _replace(conn, "soccer_quality", checks)
        _replace(conn, "soccer_coverage", coverage(silver))
        _replace(conn, "soccer_load", pd.DataFrame(
            {"loaded_at": [datetime.now(UTC).replace(tzinfo=None)]}))  # fmt: skip
        conn.execute("COMMIT")
    finally:
        conn.close()

    init_schema(loader)  # views
    builder = GoldBuilder(loader)
    builder.build_soccer_team_form()
    builder.build_soccer_h2h()
    return checks
