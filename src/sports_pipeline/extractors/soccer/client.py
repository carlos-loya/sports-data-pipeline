"""Small, polite HTTP client for the soccer sources."""

from __future__ import annotations

import time

import requests
from tenacity import retry, retry_if_exception_type, stop_after_attempt, wait_exponential

from sports_pipeline.utils.logging import get_logger

log = get_logger(__name__)

# An honest name: sources can see it is a script and block it if they want to.
USER_AGENT = "sports-pipeline/0.1 (personal research)"


class SourceBlockedError(RuntimeError):
    """The source refused us. The run must fail, not quietly load nothing."""


class SourceNotFoundError(RuntimeError):
    """The source has no such file (e.g. a season it does not publish)."""


class PoliteClient:
    """GET with a fixed pause between requests."""

    def __init__(self, min_interval: float = 3.0, session: requests.Session | None = None) -> None:
        self._min_interval = min_interval
        self._last = 0.0
        self._session = session or requests.Session()
        self._session.headers.update({"User-Agent": USER_AGENT})

    @retry(
        retry=retry_if_exception_type((requests.ConnectionError, requests.Timeout)),
        wait=wait_exponential(multiplier=2, min=5, max=60),
        stop=stop_after_attempt(4),
        reraise=True,
    )
    def get(self, url: str) -> bytes:
        """Return the body of ``url``, or raise."""
        pause = self._min_interval - (time.monotonic() - self._last)
        if pause > 0:
            time.sleep(pause)
        log.info("fetching", url=url)
        response = self._session.get(url, timeout=30)
        self._last = time.monotonic()
        if response.status_code == 404:
            raise SourceNotFoundError(url)
        if response.status_code in (401, 403, 429):
            raise SourceBlockedError(f"{response.status_code} from {url}")
        response.raise_for_status()
        # A bot challenge or error page served with 200 is not data.
        if response.content.lstrip()[:1] == b"<":
            raise SourceBlockedError(f"HTML instead of data from {url}")
        return response.content
