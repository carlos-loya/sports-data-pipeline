"""Add TheSportsDB's Liga MX fixtures and match stats to the rows from the CSV sources.

Results and odds still come from football-data and openfootball. This source only fills gaps:
matches not yet on the fixture list, and stats where there are none. The free stats endpoint
returns at most five statistics a match, and which five varies, so coverage is patchy.
"""

from __future__ import annotations

import json
from datetime import UTC, date, datetime
from pathlib import Path
from zoneinfo import ZoneInfo

from sports_pipeline.soccer.teams import TeamNames

FOLDERS = {"Liga MX": "LigaMX"}
STATS = {
    "Total Shots": "shots",
    "Shots on Goal": "shots_on_target",
    "Corner Kicks": "corners",
    "Fouls": "fouls",
    "Yellow Cards": "yellows",
    "Red Cards": "reds",
    "expected_goals": "xg",
}
MATCH_WINDOW_DAYS = 3


def read_events(bronze: Path, league: str, tz: ZoneInfo, names: TeamNames) -> list[dict]:
    events = []
    base = bronze / "soccer" / "thesportsdb"
    for path in sorted(base.glob(f"{FOLDERS.get(league, '-')}/*/round_*.json")):
        for e in json.loads(path.read_text(encoding="utf-8")).get("events") or []:
            stamp = e.get("strTimestamp")
            kickoff = datetime.fromisoformat(stamp).replace(tzinfo=UTC) if stamp else None
            day = kickoff.astimezone(tz).date() if kickoff else date.fromisoformat(e["dateEvent"])
            events.append({
                "event_id": e["idEvent"], "season": path.parent.name, "match_date": day,
                "kickoff_utc": kickoff, "round": f"Matchday {e.get('intRound')}",
                "home_team": names.resolve(league, e["strHomeTeam"]),
                "away_team": names.resolve(league, e["strAwayTeam"]),
                "played": e.get("intHomeScore") not in (None, ""),
                "postponed": e.get("strPostponed") == "yes",
                "path": path,
            })  # fmt: skip
    return events


def read_stats(bronze: Path, event_id: str) -> dict[str, float]:
    path = bronze / "soccer" / "thesportsdb" / "stats" / f"{event_id}.json"
    if not path.exists():
        return {}
    out: dict[str, float] = {}
    rows = json.loads(path.read_text(encoding="utf-8")).get("eventstats") or []
    raw = {row.get("strStat", ""): row for row in rows}
    for side, key in (("home", "intHome"), ("away", "intAway")):

        def value(stat: str, key: str = key) -> float | None:
            found = raw.get(stat, {}).get(key)
            return None if found in (None, "") else float(found)

        for stat, name in STATS.items():
            if value(stat) is not None:
                out[f"{side}_{name}"] = value(stat)
        # Total shots is often left out while its two halves are present.
        inside, outside = value("Shots insidebox"), value("Shots outsidebox")
        if f"{side}_shots" not in out and inside is not None and outside is not None:
            out[f"{side}_shots"] = inside + outside
    return out


def add_thesportsdb(
    rows: list[dict],
    events: list[dict],
    bronze: Path,
    league: str,
    today: date,
    tournament_of,
) -> list[dict]:
    """``rows`` plus new fixtures, with stats filled in where a match had none."""
    by_pair: dict[tuple[str, str], list[dict]] = {}
    for row in rows:
        by_pair.setdefault((row["home_team"], row["away_team"]), []).append(row)

    for event in events:
        pair = (event["home_team"], event["away_team"])
        match = next(
            (
                r for r in by_pair.get(pair, [])
                if abs((r["match_date"] - event["match_date"]).days) <= MATCH_WINDOW_DAYS
            ),
            None,
        )  # fmt: skip
        if match is not None:
            # CSV rows carry every stat key, blank when the file has no such column.
            has_stats = any(v is not None for v in (match.get("stats") or {}).values())
            if match["home_goals"] is not None and not has_stats:
                match["stats"] = read_stats(bronze, event["event_id"])
            if match["home_goals"] is None and match.get("kickoff_utc") is None:
                match["kickoff_utc"] = event["kickoff_utc"]
            continue
        if event["played"] or event["postponed"] or event["match_date"] < today:
            continue  # results come only from the primary sources
        row = {
            "league": league, "season": event["season"],
            "tournament": tournament_of(event["match_date"]),
            "match_date": event["match_date"], "kickoff_utc": event["kickoff_utc"],
            "home_team": event["home_team"], "away_team": event["away_team"],
            "home_goals": None, "away_goals": None, "round": event["round"],
            "stats": {}, "odds": [], "source": "thesportsdb",
            "source_file": event["path"].relative_to(bronze / "soccer" / "thesportsdb").as_posix(),
        }  # fmt: skip
        rows.append(row)
        by_pair.setdefault(pair, []).append(row)
    return rows
