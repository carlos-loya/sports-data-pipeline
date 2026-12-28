"""NBA Bronze: one raw file per season and kind, overwritten rather than stacked.

A finished season is downloaded once; the current one every run.
"""

from __future__ import annotations

import time
from collections.abc import Callable
from datetime import UTC, date, datetime
from pathlib import Path

import pandas as pd
from nba_api.stats.endpoints import LeagueGameLog, ScheduleLeagueV2

from sports_pipeline.utils.logging import get_logger

log = get_logger(__name__)

PAUSE_SECONDS = 3.0


def current_season_start(today: date) -> int:
    return today.year if today.month >= 10 else today.year - 1


def season_name(start: int) -> str:
    return f"{start}-{str(start + 1)[2:]}"


def folder(bronze_dir: Path, season: str) -> Path:
    return bronze_dir / "basketball" / "nba_api" / season


def _log(season: str, season_type: str, players: bool) -> pd.DataFrame:
    return LeagueGameLog(
        season=season,
        season_type_all_star=season_type,
        player_or_team_abbreviation="P" if players else "T",
        timeout=60,
    ).get_data_frames()[0]


def _schedule(season: str) -> pd.DataFrame:
    return ScheduleLeagueV2(season=season, timeout=60).get_data_frames()[0]


def extract_nba(
    bronze_dir: Path,
    first_season: int = 2022,
    today: date | None = None,
    fetch_log: Callable[[str, str, bool], pd.DataFrame] = _log,
    fetch_schedule: Callable[[str], pd.DataFrame] = _schedule,
    pause: float = PAUSE_SECONDS,
) -> int:
    """Download what is missing or can have changed. Returns the number of requests."""
    today = today or datetime.now(UTC).date()
    current = current_season_start(today)
    requests = 0
    for start in range(first_season, current + 1):
        season = season_name(start)
        jobs: list[tuple[str, Callable[[], pd.DataFrame]]] = [
            ("team_games", lambda s=season: fetch_log(s, "Regular Season", False)),
            ("player_games", lambda s=season: fetch_log(s, "Regular Season", True)),
        ]
        if start < current or today.month in (4, 5, 6):
            jobs.append(("playoff_team_games", lambda s=season: fetch_log(s, "Playoffs", False)))
        if start == current:
            jobs.append(("schedule", lambda s=season: fetch_schedule(s)))
        for kind, job in jobs:
            path = folder(bronze_dir, season) / f"{kind}.parquet"
            if path.exists() and start < current:
                continue
            if requests:
                time.sleep(pause)
            log.info("fetching_nba", season=season, kind=kind)
            frame = job()
            requests += 1
            path.parent.mkdir(parents=True, exist_ok=True)
            tmp = path.with_suffix(".tmp")
            frame.to_parquet(tmp, index=False)
            tmp.replace(path)
    return requests
