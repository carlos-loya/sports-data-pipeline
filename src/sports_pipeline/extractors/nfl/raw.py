"""NFL Bronze from nflverse (free, open): games with betting lines, team and player weeks."""

from __future__ import annotations

from datetime import UTC, date, datetime
from pathlib import Path

import nflreadpy

from sports_pipeline.utils.logging import get_logger

log = get_logger(__name__)


def current_season(today: date) -> int:
    return today.year if today.month >= 8 else today.year - 1


def folder(bronze_dir: Path) -> Path:
    return bronze_dir / "football" / "nflverse"


def extract_nfl(bronze_dir: Path, first_season: int = 2016, today: date | None = None) -> int:
    """One file for all games (one download), one per season for the weekly stats."""
    today = today or datetime.now(UTC).date()
    current = current_season(today)
    seasons = list(range(first_season, current + 1))
    target = folder(bronze_dir)
    target.mkdir(parents=True, exist_ok=True)
    downloads = 0

    def save(frame, path: Path) -> None:
        tmp = path.with_suffix(".tmp")
        frame.write_parquet(tmp)
        tmp.replace(path)

    # Not "games.parquet": the older NFL transform globs for that name across football/.
    save(nflreadpy.load_schedules(seasons=seasons), target / "schedule.parquet")
    downloads += 1
    for season in seasons:
        for kind, load in (
            ("team_weeks", nflreadpy.load_team_stats),
            ("player_weeks", nflreadpy.load_player_stats),
        ):
            path = target / f"{kind}_{season}.parquet"
            if path.exists() and season < current:
                continue
            save(load(seasons=[season]), path)
            downloads += 1
    log.info("nfl_extract_done", downloads=downloads)
    return downloads
