"""The soccer pipeline in two steps, shared by the DAG and the backfill script."""

from __future__ import annotations

from datetime import UTC, datetime

from sports_pipeline.config import PROJECT_ROOT, get_settings
from sports_pipeline.extractors.soccer.client import SourceBlockedError
from sports_pipeline.extractors.soccer.extract import extract_soccer
from sports_pipeline.extractors.soccer.thesportsdb import extract_thesportsdb
from sports_pipeline.soccer.gold import load_gold
from sports_pipeline.soccer.silver import build_silver
from sports_pipeline.storage.parquet_store import write_parquet
from sports_pipeline.storage.paths import silver_path
from sports_pipeline.utils.logging import get_logger

log = get_logger(__name__)


def extract() -> dict[str, int]:
    settings = get_settings()
    bronze = PROJECT_ROOT / settings.storage.bronze_path
    counts = extract_soccer(settings.leagues.soccer, bronze)
    try:
        counts.update(extract_thesportsdb(bronze, datetime.now(UTC).date()))
    except SourceBlockedError as e:
        # It only fills gaps, so results and odds still load. It tries again next run.
        log.warning("thesportsdb_unavailable", error=str(e))
    return counts


def transform_and_load() -> int:
    """Bronze -> Silver -> Gold. Returns the number of matches."""
    settings = get_settings()
    silver = build_silver(settings.leagues.soccer, PROJECT_ROOT / settings.storage.bronze_path)
    write_parquet(silver.matches, silver_path("soccer", "matches"))
    write_parquet(silver.stats, silver_path("soccer", "match_stats"))
    write_parquet(silver.odds, silver_path("soccer", "match_odds"))
    checks = load_gold(silver)
    log.info("soccer_loaded", matches=len(silver.matches), warnings=len(checks))
    return len(silver.matches)
