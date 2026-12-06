"""One HTTP client for REST sources: rate limiting, retries, and keeping the key out of logs.

The API key travels in an `Authorization: Bearer` header, never in the URL, because:
- httpx logs full request URLs, and error messages quote them;
- pagination links (`next_url`) can then be followed exactly as the server sent them.
"""

import logging
import time
from collections import deque
from collections.abc import Callable
from types import TracebackType
from typing import Any, Self

import httpx
from pydantic import SecretStr

from market_data_etl.sources.base import AuthenticationError, DataNotAvailable, SourceError

logger = logging.getLogger(__name__)

RETRY_STATUSES = frozenset({429, 500, 502, 503, 504})
MAX_ATTEMPTS = 5
MAX_BACKOFF_SECONDS = 60.0
MAX_RETRY_AFTER_SECONDS = 300.0  # don't let a server stall a job for hours
BODY_PREVIEW_CHARS = 200

type Clock = Callable[[], float]
type Sleep = Callable[[float], None]


class RateLimiter:
    """Allows at most `calls` requests in any `period_seconds` window (sliding window).

    The clock and sleep are passed in so tests can run instantly with a fake clock.
    """

    def __init__(
        self,
        calls: int,
        period_seconds: float = 60.0,
        clock: Clock = time.monotonic,
        sleep: Sleep = time.sleep,
    ) -> None:
        self.calls = calls
        self.period_seconds = period_seconds
        self._clock = clock
        self._sleep = sleep
        self._recent: deque[float] = deque()  # start times of calls inside the window

    def wait(self) -> None:
        """Block until one more call is allowed, then count it."""
        now = self._clock()
        self._forget_before(now - self.period_seconds)
        if len(self._recent) >= self.calls:
            wait_seconds = self._recent[0] + self.period_seconds - now
            logger.debug("Rate limit reached; waiting %.1fs", wait_seconds)
            self._sleep(wait_seconds)
            now = self._clock()
            self._forget_before(now - self.period_seconds)
        self._recent.append(now)

    def _forget_before(self, cutoff: float) -> None:
        while self._recent and self._recent[0] <= cutoff:
            self._recent.popleft()


class HttpClient:
    """GETs JSON from one API, politely and without leaking its key."""

    def __init__(
        self,
        base_url: str,
        api_key: SecretStr,
        limiter: RateLimiter,
        *,
        transport: httpx.BaseTransport | None = None,  # tests pass httpx.MockTransport
        sleep: Sleep = time.sleep,
        max_attempts: int = MAX_ATTEMPTS,
        timeout_seconds: float = 30.0,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self._secret = api_key.get_secret_value()
        self._limiter = limiter
        self._sleep = sleep
        self._max_attempts = max_attempts
        self._client = httpx.Client(
            base_url=self.base_url,
            headers={"Authorization": f"Bearer {self._secret}"},
            transport=transport,
            timeout=timeout_seconds,
        )

    def get_json(self, url: str, params: dict[str, str | int] | None = None) -> dict[str, Any]:
        """GET a path (or a full URL on the same host) and return the JSON body.

        Leave `params` as None when following a `next_url`: passing params would
        replace the query string that carries the page cursor.
        """
        for attempt in range(1, self._max_attempts + 1):
            self._limiter.wait()
            try:
                if params is None:
                    response = self._client.get(url)
                else:
                    response = self._client.get(url, params=params)
            except httpx.TransportError as error:
                if attempt == self._max_attempts:
                    raise SourceError(self._redact(f"GET {url} failed: {error!r}")) from None
                delay = _backoff_seconds(attempt)
                logger.warning(
                    "%s", self._redact(f"GET {url}: {error!r}; retry {attempt} in {delay:.0f}s")
                )
                self._sleep(delay)
                continue

            status = response.status_code
            if status == 200:
                payload: dict[str, Any] = response.json()
                return payload
            where = self._redact(f"GET {response.request.url.path}")
            if status == 401:
                raise AuthenticationError(f"{where}: the API key was rejected (401)")
            if status == 403:
                raise DataNotAvailable(
                    f"{where}: not available on this plan (403): {self._preview(response)}"
                )
            if status in RETRY_STATUSES and attempt < self._max_attempts:
                delay = _retry_after_seconds(response) or _backoff_seconds(attempt)
                logger.warning("%s: HTTP %d; retry %d in %.0fs", where, status, attempt, delay)
                self._sleep(delay)
                continue
            raise SourceError(
                f"{where}: HTTP {status} after {attempt} attempt(s): {self._preview(response)}"
            )
        raise AssertionError("unreachable")  # the loop always returns or raises

    def close(self) -> None:
        self._client.close()

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        self.close()

    def _preview(self, response: httpx.Response) -> str:
        return self._redact(response.text[:BODY_PREVIEW_CHARS])

    def _redact(self, text: str) -> str:
        """Last line of defence: some servers echo the key back in error bodies."""
        return text.replace(self._secret, "***") if self._secret else text


def _backoff_seconds(attempt: int) -> float:
    return min(2.0**attempt, MAX_BACKOFF_SECONDS)  # 2, 4, 8, 16, ...


def _retry_after_seconds(response: httpx.Response) -> float | None:
    """Seconds from a numeric Retry-After header; None if missing or not a number."""
    value = response.headers.get("Retry-After")
    if value is None:
        return None
    try:
        seconds = float(value)
    except ValueError:
        return None  # the HTTP-date form is rare for APIs; fall back to backoff
    return min(max(seconds, 0.0), MAX_RETRY_AFTER_SECONDS)
