"""Follow one real match from Bronze to Silver to Gold, keeping its actual values."""

from __future__ import annotations

import csv
import json
from datetime import UTC, datetime
from pathlib import Path

import pandas as pd

BRONZE_FIELDS = [
    "Div", "Date", "Time", "HomeTeam", "AwayTeam", "FTHG", "FTAG", "FTR", "HS", "AS", "HST",
    "AST", "HxG", "AxG", "AvgH", "AvgD", "AvgA", "AvgCH", "AvgCD", "AvgCA",
]  # fmt: skip
PREFERRED = ("Premier League", "Arsenal", "Coventry City")


def _modified(path: Path) -> str:
    return datetime.fromtimestamp(path.stat().st_mtime, UTC).isoformat(timespec="seconds")


def _clean(record: dict) -> dict:
    return json.loads(pd.Series(record).to_json(date_format="iso"))


def soccer_lineage(
    bronze_dir: Path, silver_dir: Path, games: pd.DataFrame, team_games: pd.DataFrame
) -> dict | None:
    """The Bronze row, Silver rows and Gold rows of one Premier League match."""
    played = games[
        (games["sport"] == "soccer")
        & (games["league"] == "Premier League")
        & (games["status"] == "played")
        & games["p_home"].notna()
    ].sort_values("game_date")
    if played.empty:
        return None
    chosen = played[(played["home"] == PREFERRED[1]) & (played["away"] == PREFERRED[2])]
    game = (chosen if len(chosen) else played).iloc[-1]

    path = bronze_dir / "soccer" / "football_data" / "E0" / f"{game.season}.csv"
    if not path.exists():
        return None
    wanted = game.game_date.strftime("%d/%m/%Y")
    raw = None
    with open(path, encoding="utf-8-sig", errors="replace", newline="") as f:
        for row in csv.DictReader(f):
            # football-data spells clubs its own way; the date and score identify the match.
            if (
                row.get("Date") == wanted
                and row.get("HomeTeam", "")[:4] == game.home[:4]
                and row.get("AwayTeam", "")[:4] == game.away[:4]
            ):
                raw = {k: row[k] for k in BRONZE_FIELDS if row.get(k) not in (None, "")}
                columns = len(row)
    if raw is None:
        return None

    matches = pd.read_parquet(silver_dir / "soccer" / "matches.parquet")
    stats = pd.read_parquet(silver_dir / "soccer" / "match_stats.parquet")
    silver_match = matches[matches["match_id"] == game.game_id].iloc[0].to_dict()
    silver_stats = stats[stats["match_id"] == game.game_id]
    sides = team_games[team_games["game_id"] == game.game_id]
    return {
        "game_id": game.game_id,
        "home": game.home,
        "away": game.away,
        "layers": [
            {
                "layer": "Bronze",
                "what": "The file exactly as downloaded",
                "where": f"football_data/E0/{game.season}.csv",
                "ran_at": _modified(path),
                "columns": columns,
                "rows": [{"table": "one CSV line", "values": raw}],
            },
            {
                "layer": "Silver",
                "what": "Cleaned: one name per club, real dates, UTC kickoff, a stable id",
                "where": "silver/soccer/matches.parquet",
                "ran_at": _modified(silver_dir / "soccer" / "matches.parquet"),
                "rows": [{"table": "match", "values": _clean(silver_match)}]
                + [
                    {"table": "stats", "values": _clean(r)}
                    for r in silver_stats.to_dict("records")
                ],
            },
            {
                "layer": "Gold",
                "what": "Ready to question: margin removed, one row per team, rest days",
                "where": "app.games and app.team_games",
                "ran_at": datetime.now(UTC).isoformat(timespec="seconds"),
                "rows": [{"table": "game", "values": _clean(game.dropna().to_dict())}]
                + [
                    {"table": f"team: {r['team']}", "values": _clean(
                        {k: v for k, v in r.items() if pd.notna(v)})}
                    for r in sides.to_dict("records")
                ],
            },
        ],
    }  # fmt: skip
