"""Liga MX fixtures and match stats from TheSportsDB's free API, fetched with Scrapling.

Why this source: the CSV sources have no Liga MX match stats and no Liga MX fixtures ahead, and
TheSportsDB's terms allow use of its official API endpoints (not scraping its web pages).
The key "123" is its published free key; no account is involved.

Scrapling gives the crawl rules: obey robots.txt, a fixed delay, one request at a time.
Its browser-imitation defaults are switched OFF, so the site sees an honest script.
"""

from __future__ import annotations

import json
import time
from collections.abc import AsyncGenerator
from datetime import date, timedelta
from pathlib import Path

from scrapling.fetchers import FetcherSession
from scrapling.spiders import Request, Response, Spider

from sports_pipeline.extractors.soccer.client import USER_AGENT, SourceBlockedError
from sports_pipeline.utils.logging import get_logger

log = get_logger(__name__)

API = "https://www.thesportsdb.com/api/v1/json/123"
LIGA_MX = "4350"
ROUNDS = 17  # regular-phase rounds; each number covers both Apertura and Clausura
# The free tier is published as 30 requests a minute, but answered 429 at 18, so go slower.
DELAY_SECONDS = 5.0
COOL_OFF_SECONDS = 65.0  # their documented wait after a 429
REFRESH_AHEAD_DAYS = 8


def folder(bronze_dir: Path) -> Path:
    return bronze_dir / "soccer" / "thesportsdb"


class ApiSpider(Spider):
    """Download a list of JSON URLs to files, politely."""

    name = "thesportsdb"
    allowed_domains = {"www.thesportsdb.com"}
    robots_txt_obey = True
    concurrent_requests = 1
    download_delay = DELAY_SECONDS
    logging_level = 30  # warnings and worse

    def __init__(self, jobs: list[tuple[str, Path]], **kwargs) -> None:
        self.jobs = jobs
        self.saved = 0
        self.rate_limited = False
        self.problems: list[str] = []
        super().__init__(**kwargs)

    def configure_sessions(self, manager) -> None:
        manager.add(
            "api",
            FetcherSession(
                impersonate=None,  # do not pretend to be a browser
                stealthy_headers=False,  # no fake referer or browser headers
                headers={"User-Agent": USER_AGENT},
                retries=1,
            ),
        )

    async def start_requests(self) -> AsyncGenerator[Request, None]:
        for url, path in self.jobs:
            yield Request(url, sid="api", meta={"path": str(path)}, dont_filter=True)

    async def is_blocked(self, response: Response) -> bool:
        return False  # a refusal is recorded below; it is never retried around

    async def parse(self, response: Response):
        body = response.body
        if response.status != 200 or body.lstrip()[:1] != b"{":
            if response.status == 429:
                self.rate_limited = True
            else:
                self.problems.append(f"{response.status} from {response.url}")
            if response.status in (401, 403, 429):
                self.pause()  # stop at once: the source is telling us to
            return
        path = Path(response.meta["path"])
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_suffix(".tmp")
        tmp.write_bytes(body)
        tmp.replace(path)
        self.saved += 1
        if False:  # parse() must be an async generator
            yield


def crawl(
    jobs: list[tuple[str, Path]],
    spider: type[ApiSpider] = ApiSpider,
    cool_off: float = COOL_OFF_SECONDS,
) -> int:
    """Fetch the jobs. Returns how many files were saved.

    A 429 gets one documented wait; a second one ends the run, and the next run carries on
    from the files already saved. A refusal (401, 403, robots.txt) raises.
    """
    saved = 0
    remaining = list(jobs)
    for attempt in (1, 2):
        if not remaining:
            break
        runner = spider(remaining)
        result = runner.start()
        saved += runner.saved
        if runner.problems or result.stats.robots_disallowed_count:
            raise SourceBlockedError("; ".join(runner.problems[:3]) or "disallowed by robots.txt")
        if not runner.rate_limited:
            break
        remaining = [job for job in remaining if not job[1].exists()]
        log.warning("thesportsdb_rate_limited", attempt=attempt, left=len(remaining))
        if attempt == 1:
            time.sleep(cool_off)
    return saved


def _events(path: Path) -> list[dict]:
    return json.loads(path.read_text(encoding="utf-8")).get("events") or []


def _stale(path: Path, today: date) -> bool:
    """True if the round was never fetched or has a match that may now have a result."""
    if not path.exists():
        return True
    soon = (today + timedelta(days=REFRESH_AHEAD_DAYS)).isoformat()
    return any(
        e.get("intHomeScore") in (None, "")
        and e.get("strPostponed") != "yes"
        and (e.get("dateEvent") or "") <= soon
        for e in _events(path)
    )


def round_jobs(bronze_dir: Path, seasons: list[str], today: date) -> list[tuple[str, Path]]:
    """Only rounds that can have changed, to spend few requests."""
    jobs = []
    for season in seasons:
        for number in range(1, ROUNDS + 1):
            path = folder(bronze_dir) / "LigaMX" / season / f"round_{number:02d}.json"
            if _stale(path, today):
                jobs.append((f"{API}/eventsround.php?id={LIGA_MX}&r={number}&s={season}", path))
    return jobs


def stats_jobs(
    bronze_dir: Path, seasons: list[str], today: date, limit: int
) -> list[tuple[str, Path]]:
    """Stats for finished Liga MX matches we do not have yet, newest first."""
    wanted: list[tuple[str, str]] = []
    for season in seasons:
        for path in (folder(bronze_dir) / "LigaMX" / season).glob("round_*.json"):
            for event in _events(path):
                day = event.get("dateEvent") or ""
                if event.get("intHomeScore") not in (None, "") and day < today.isoformat():
                    wanted.append((day, event["idEvent"]))
    jobs = []
    for _, event_id in sorted(wanted, reverse=True):
        path = folder(bronze_dir) / "stats" / f"{event_id}.json"
        if not path.exists():
            jobs.append((f"{API}/lookupeventstats.php?id={event_id}", path))
    return jobs[:limit]


def seasons_for(today: date) -> list[str]:
    """This season and the one before, newest first."""
    start = today.year if today.month >= 7 else today.year - 1
    return [f"{start}-{start + 1}", f"{start - 1}-{start}"]


def extract_thesportsdb(bronze_dir: Path, today: date, stats_limit: int = 20) -> dict[str, int]:
    """Rounds that can have changed, then match stats still missing (a batch per run)."""
    seasons = seasons_for(today)
    rounds = crawl(round_jobs(bronze_dir, seasons, today))
    stats = crawl(stats_jobs(bronze_dir, seasons, today, stats_limit))
    log.info("thesportsdb_extract_done", rounds=rounds, stats=stats)
    return {"rounds": rounds, "stats": stats}
