"""Download raw soccer files into Bronze, unchanged.

Layout: data/bronze/soccer/<source>/<name>. A finished season never changes, so it is
downloaded once; the current season and the upcoming-fixture files are downloaded every run.
"""

from __future__ import annotations

from datetime import UTC, date, datetime
from pathlib import Path

from sports_pipeline.config import LeagueConfig
from sports_pipeline.extractors.soccer.client import PoliteClient, SourceNotFoundError
from sports_pipeline.utils.logging import get_logger

log = get_logger(__name__)

FOOTBALL_DATA = "https://football-data.co.uk"
OPENFOOTBALL = "https://raw.githubusercontent.com/openfootball"


def current_season_start(today: date | None = None) -> int:
    """European and Liga MX seasons both start in July."""
    today = today or datetime.now(UTC).date()
    return today.year if today.month >= 7 else today.year - 1


def season_label(start_year: int) -> str:
    return f"{start_year}-{start_year + 1}"


def season_starts(league: LeagueConfig, today: date | None = None) -> list[int]:
    return list(range(league.first_season, current_season_start(today) + 1))


def _targets(leagues: list[LeagueConfig], today: date | None) -> list[tuple[str, Path, bool, bool]]:
    """(url, relative path, refresh every run, allowed to be missing)."""
    current = current_season_start(today)
    fd, of = Path("football_data"), Path("openfootball")
    targets = [
        (f"{FOOTBALL_DATA}/fixtures.csv", fd / "fixtures.csv", True, False),
        (f"{FOOTBALL_DATA}/new_league_fixtures.csv", fd / "new_league_fixtures.csv", True, False),
    ]
    for league in leagues:
        code = league.football_data_code
        if league.split_season:  # one file holds every season
            targets.append((f"{FOOTBALL_DATA}/new/{code}.csv", fd / f"{code}.csv", True, False))
        for start in season_starts(league, today):
            label, short = season_label(start), f"{start}-{str(start + 1)[2:]}"
            if not league.split_season:
                url = f"{FOOTBALL_DATA}/mmz4281/{str(start)[2:]}{str(start + 1)[2:]}/{code}.csv"
                # In July the new season has no file yet: that must not fail the run.
                targets.append(
                    (url, fd / code / f"{label}.csv", start == current, start == current)
                )
            path = league.openfootball_path.format(season=short)
            # openfootball is volunteer-run and lags for some leagues: a missing file is fine.
            targets.append(
                (f"{OPENFOOTBALL}/{path}", of / code / f"{label}.txt", start >= current, True)
            )
    return targets


def extract_soccer(
    leagues: list[LeagueConfig],
    bronze_dir: Path,
    client: PoliteClient | None = None,
    today: date | None = None,
) -> dict[str, int]:
    """Download what is missing or can have changed. Raises if a source blocks us."""
    client = client or PoliteClient()
    counts = {"downloaded": 0, "kept": 0, "missing": 0}
    for url, relative, refresh, optional in _targets(leagues, today):
        path = bronze_dir / "soccer" / relative
        if path.exists() and not refresh:
            counts["kept"] += 1
            continue
        try:
            body = client.get(url)
        except SourceNotFoundError:
            if not optional:
                raise
            counts["missing"] += 1
            log.info("source_file_not_published", url=url)
            continue
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_suffix(path.suffix + ".tmp")
        tmp.write_bytes(body)
        tmp.replace(path)
        counts["downloaded"] += 1
    log.info("soccer_extract_done", **counts)
    return counts
