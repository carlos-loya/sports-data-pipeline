"""Merge the sources into one clean set of matches (Silver).

football-data.co.uk is the main source for results, stats and odds. openfootball supplies
the full fixture list, Liga MX stage labels and an independent check of the scores.
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import pandas as pd

from sports_pipeline.config import LeagueConfig
from sports_pipeline.extractors.soccer.extract import season_label, season_starts
from sports_pipeline.soccer.parse import (
    BOOKS,
    STAT_COLUMNS,
    parse_football_data,
    parse_openfootball,
    parse_uk_datetime,
)
from sports_pipeline.soccer.teams import TeamNames
from sports_pipeline.soccer.thesportsdb_parse import add_thesportsdb, read_events

UK = ZoneInfo("Europe/London")
NEW_LEAGUE_NAMES = {"MEX": ("Mexico", "Liga MX")}
# How far apart two sources may date the same match and still mean the same one.
SAME_MATCH_DAYS = 4


@dataclass
class Silver:
    matches: pd.DataFrame
    stats: pd.DataFrame
    odds: pd.DataFrame
    sources: pd.DataFrame
    disagreements: pd.DataFrame
    unmapped_teams: list[tuple[str, str]]


def _match_day(kickoff_utc: datetime | None, fallback: date, tz: ZoneInfo) -> date:
    return kickoff_utc.astimezone(tz).date() if kickoff_utc else fallback


def _tournament(league: LeagueConfig, day: date) -> str:
    if not league.split_season:
        return ""
    # An Apertura can start in late June; a Clausura final is over by early June.
    return "Apertura" if (day.month, day.day) >= (6, 15) else "Clausura"


def _season_of(day: date) -> str:
    return season_label(day.year if day.month >= 7 else day.year - 1)


def _number(value: object) -> float | None:
    number = pd.to_numeric(value, errors="coerce")
    return None if pd.isna(number) else float(number)


def _odds_rows(row: pd.Series) -> list[dict]:
    rows = []
    for book, prefix in BOOKS.items():
        for timing, mark in (("pre_closing", ""), ("closing", "C")):
            base = f"{prefix}{mark}"
            prices = [_number(row.get(f"{base}{side}")) for side in "HDA"]
            over, under = _number(row.get(f"{base}>2.5")), _number(row.get(f"{base}<2.5"))
            # A price of 1.0 or less is not a real price.
            if any(p is None or p <= 1 for p in prices):
                continue
            rows.append({
                "timing": timing, "book": book,
                "home_odds": prices[0], "draw_odds": prices[1], "away_odds": prices[2],
                "over25_odds": over, "under25_odds": under,
            })  # fmt: skip
    return rows


def _football_data_rows(
    league: LeagueConfig, bronze: Path, names: TeamNames, today: date
) -> list[dict]:
    """Every played match from football-data, plus its upcoming fixtures."""
    base = bronze / "soccer" / "football_data"
    code = league.football_data_code
    tz = ZoneInfo(league.timezone)
    wanted = {season_label(s) for s in season_starts(league, today)}
    frames: list[tuple[pd.DataFrame, str, bool]] = []
    if league.split_season:
        path = base / f"{code}.csv"
        if path.exists():
            frames.append((parse_football_data(path.read_bytes()), path.name, True))
        upcoming = base / "new_league_fixtures.csv"
    else:
        for path in sorted((base / code).glob("*.csv")):
            frames.append((parse_football_data(path.read_bytes()), f"{code}/{path.name}", True))
        upcoming = base / "fixtures.csv"
    if upcoming.exists():
        df = parse_football_data(upcoming.read_bytes())
        if league.split_season:
            country, competition = NEW_LEAGUE_NAMES[code]
            df = df[(df.get("Country") == country) & (df.get("League") == competition)]
        else:
            df = df[df.get("Div") == code]
        frames.append((df, upcoming.name, False))

    rows = []
    for df, source_file, has_results in frames:
        for _, row in df.iterrows():
            day, uk_time = parse_uk_datetime(row["Date"], row.get("Time"))
            kickoff = uk_time.replace(tzinfo=UK).astimezone(UTC) if uk_time else None
            day = _match_day(kickoff, day, tz)
            season = _season_of(day)
            if league.split_season and isinstance(row.get("Season"), str):
                season = row["Season"].replace("/", "-")
            elif not league.split_season and has_results:
                season = Path(source_file).stem  # a COVID season ran into July
            if season not in wanted:
                continue
            goals = [_number(row.get(c)) for c in ("FTHG", "FTAG")] if has_results else [None, None]
            if has_results and None in goals:
                continue
            rows.append({
                "league": league.name, "season": season,
                "tournament": _tournament(league, day),
                "match_date": day, "kickoff_utc": kickoff,
                "home_team": names.resolve(league.name, row["HomeTeam"]),
                "away_team": names.resolve(league.name, row["AwayTeam"]),
                "home_goals": goals[0], "away_goals": goals[1],
                "referee": row.get("Referee") if isinstance(row.get("Referee"), str) else None,
                "stats": {ours: _number(row.get(theirs)) for theirs, ours in STAT_COLUMNS.items()}
                if has_results else {},
                "odds": _odds_rows(row),
                "source": "football_data", "source_file": source_file,
            })  # fmt: skip
    return rows


def _openfootball_rows(
    league: LeagueConfig, bronze: Path, names: TeamNames, today: date
) -> list[dict]:
    tz = ZoneInfo(league.timezone)
    rows = []
    for start in season_starts(league, today):
        season = season_label(start)
        path = bronze / "soccer" / "openfootball" / league.football_data_code / f"{season}.txt"
        if not path.exists():
            continue
        for _, row in parse_openfootball(path.read_bytes()).iterrows():
            kickoff = None
            if isinstance(row["time"], str):
                hour, minute = map(int, row["time"].split(":"))
                day = row["match_date"]
                local = datetime(day.year, day.month, day.day, hour, minute, tzinfo=tz)
                kickoff = local.astimezone(UTC)
            heading = row["heading"]
            tournament = _tournament(league, row["match_date"])
            if heading.startswith(("Apertura", "Clausura")):
                tournament = heading.split()[0].rstrip(",")
            rows.append({
                "league": league.name, "season": season, "tournament": tournament,
                "match_date": row["match_date"], "kickoff_utc": kickoff,
                "home_team": names.resolve(league.name, row["home"]),
                "away_team": names.resolve(league.name, row["away"]),
                "home_goals": None if pd.isna(row["home_goals"]) else float(row["home_goals"]),
                "away_goals": None if pd.isna(row["away_goals"]) else float(row["away_goals"]),
                "stage": "playoff" if "Playoffs" in heading else "regular",
                "round": heading or None,
                "cancelled": bool(row["cancelled"]),
                "source": "openfootball",
                "source_file": f"{league.football_data_code}/{path.name}",
            })  # fmt: skip
    return rows


def _key(row: dict) -> tuple[str, str, str, str]:
    return row["season"], row["tournament"], row["home_team"], row["away_team"]


def _closest(row: dict, candidates: list[dict]) -> dict | None:
    limit = timedelta(days=SAME_MATCH_DAYS)
    near = [c for c in candidates if abs(c["match_date"] - row["match_date"]) <= limit]
    return min(near, key=lambda c: abs(c["match_date"] - row["match_date"]), default=None)


def _merge(primary: list[dict], other: list[dict], disagreements: list[dict]) -> list[dict]:
    """Attach openfootball labels to football-data matches and add what only it has."""
    by_key: dict[tuple, list[dict]] = {}
    merged: list[dict] = []
    # Played rows come first, so a stale upcoming-fixture row never duplicates a result.
    for row in sorted(primary, key=lambda r: r["home_goals"] is None):
        # Two results for a pairing on different days are two matches (a playoff leg can
        # follow the league meeting within days). Only fixtures and exact repeats collapse.
        near = _closest(row, by_key.get(_key(row), []))
        same_day = near is not None and near["match_date"] == row["match_date"]
        if near is None or (row["home_goals"] is not None and not same_day):
            by_key.setdefault(_key(row), []).append(row)
            merged.append(row)

    for row in other:
        match = _closest(row, by_key.get(_key(row), []))
        if match is None and row["stage"] == "regular" and not row["cancelled"]:
            # A league pairing happens once per season or tournament, so an unplayed
            # fixture and its result can be weeks apart (a postponement).
            same = by_key.get(_key(row), [])
            if len(same) == 1 and (row["home_goals"] is None or same[0]["home_goals"] is None):
                match = same[0]
        if match is None:
            by_key.setdefault(_key(row), []).append(row)
            merged.append(row)
            continue
        match["stage"], match["round"] = row["stage"], row["round"]
        match["crosschecked"] = row["home_goals"] is not None and match["home_goals"] is not None
        if match["crosschecked"]:
            theirs = (row["home_goals"], row["away_goals"])
            if theirs != (match["home_goals"], match["away_goals"]):
                disagreements.append({
                    "league": match["league"], "season": match["season"],
                    "detail": f"{match['match_date']} {match['home_team']} v {match['away_team']}: "
                    f"football-data {match['home_goals']:.0f}-{match['away_goals']:.0f}, "
                    f"openfootball {theirs[0]:.0f}-{theirs[1]:.0f}",
                })  # fmt: skip
        elif match["home_goals"] is None and row["home_goals"] is not None:
            match["home_goals"], match["away_goals"] = row["home_goals"], row["away_goals"]
            match["source"] = "openfootball"
    return merged


def _infer_stages(rows: list[dict]) -> None:
    """Label Liga MX playoffs where no source does.

    The regular phase is a single round robin: once a team has played (teams - 1) matches
    in a tournament, anything further is a playoff.
    """
    groups: dict[tuple[str, str], list[dict]] = {}
    for row in rows:
        groups.setdefault((row["season"], row["tournament"]), []).append(row)
    for group in groups.values():
        teams = {r["home_team"] for r in group} | {r["away_team"] for r in group}
        regular = len(teams) - 1
        played: dict[str, int] = {}
        for row in sorted(group, key=lambda r: r["match_date"]):
            home, away = row["home_team"], row["away_team"]
            done = played.get(home, 0) >= regular and played.get(away, 0) >= regular
            row.setdefault("stage", "playoff" if done else "regular")
            if not row.get("cancelled"):
                played[home] = played.get(home, 0) + 1
                played[away] = played.get(away, 0) + 1


def _match_id(row: dict) -> str:
    parts = [row["league"], *_key(row), row["stage"]]
    if row["stage"] == "playoff":  # the same pairing can recur in a playoff
        parts.append(row["match_date"].isoformat())
    return hashlib.md5("|".join(parts).encode()).hexdigest()[:12]


def build_silver(
    leagues: list[LeagueConfig], bronze_dir: Path, today: date | None = None
) -> Silver:
    today = today or datetime.now(UTC).date()
    names = TeamNames()
    disagreements: list[dict] = []
    matches, stats, odds, sources = [], [], [], []

    for league in leagues:
        primary = _football_data_rows(league, bronze_dir, names, today)
        other = _openfootball_rows(league, bronze_dir, names, today)
        rows = _merge(primary, other, disagreements)
        events = read_events(bronze_dir, league.name, ZoneInfo(league.timezone), names)
        rows = add_thesportsdb(
            rows, events, bronze_dir, league.name, today,
            lambda day, lg=league: _tournament(lg, day),
        )
        if league.split_season:
            _infer_stages(rows)

        for row in rows:
            row.setdefault("stage", "regular")
            played = row["home_goals"] is not None
            if played:
                status = "played"
            elif row.get("cancelled"):
                status = "cancelled"
            elif row["match_date"] < today:
                status = "awaiting_result"
            else:
                status = "scheduled"
            match_id = _match_id(row)
            result = None
            if played:
                diff = row["home_goals"] - row["away_goals"]
                result = "H" if diff > 0 else "A" if diff < 0 else "D"
            values = row.get("stats") or {}
            matches.append({
                "match_id": match_id,
                "season": row["season"], "league": row["league"],
                "match_date": row["match_date"],
                "home_team": row["home_team"], "away_team": row["away_team"],
                "home_goals": row["home_goals"], "away_goals": row["away_goals"],
                "home_xg": values.get("home_xg"), "away_xg": values.get("away_xg"),
                "result": result, "venue": None,
                "tournament": row["tournament"], "stage": row["stage"],
                "round": row.get("round"), "kickoff_utc": row["kickoff_utc"],
                "status": status, "referee": row.get("referee"),
                "source": row["source"], "crosschecked": row.get("crosschecked", False),
            })  # fmt: skip
            if played and any(v is not None for v in values.values()):
                stats.append({"match_id": match_id, **values})
            odds.extend({"match_id": match_id, **o} for o in row.get("odds", []))

        extra = [r for r in rows if r["source"] == "thesportsdb"]
        for path in sorted({r["source_file"] for r in primary + other + extra}):
            source = (
                "openfootball" if path.endswith(".txt")
                else "thesportsdb" if path.endswith(".json")
                else "football_data"
            )  # fmt: skip
            file = bronze_dir / "soccer" / source / path
            sources.append({
                "league": league.name, "source": source, "file": path,
                "fetched_at": datetime.fromtimestamp(file.stat().st_mtime, UTC),
                "rows": sum(r["source_file"] == path for r in primary + other + extra),
            })  # fmt: skip

    frame = pd.DataFrame(matches)
    for column in ("home_goals", "away_goals"):
        frame[column] = frame[column].astype("Int64")
    for column in ("home_xg", "away_xg"):
        frame[column] = frame[column].astype("float64")
    for column in ("venue", "referee", "round"):
        frame[column] = frame[column].astype("string")
    frame["kickoff_utc"] = pd.to_datetime(frame["kickoff_utc"], utc=True).dt.tz_localize(None)

    stats_frame = pd.DataFrame(stats, columns=["match_id", *STAT_COLUMNS.values()])
    for column in STAT_COLUMNS.values():
        kind = "float64" if column.endswith("xg") else "Int64"
        stats_frame[column] = stats_frame[column].astype("float64").astype(kind)

    return Silver(
        matches=frame,
        stats=stats_frame,
        odds=pd.DataFrame(
            odds,
            columns=[
                "match_id",
                "timing",
                "book",
                "home_odds",
                "draw_odds",
                "away_odds",
                "over25_odds",
                "under25_odds",
            ],
        ).astype({"over25_odds": "float64", "under25_odds": "float64"}),  # fmt: skip
        sources=pd.DataFrame(sources),
        disagreements=pd.DataFrame(disagreements, columns=["league", "season", "detail"]),
        unmapped_teams=sorted(names.unmapped),
    )
