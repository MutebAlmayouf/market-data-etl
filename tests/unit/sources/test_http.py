import logging

import httpx
import pytest
from pydantic import SecretStr

from market_data_etl.sources.base import AuthenticationError, DataNotAvailable, SourceError
from market_data_etl.sources.http import HttpClient, RateLimiter

API_KEY = "test-key-SECRET123"
BASE_URL = "https://api.example.test"


class FakeClock:
    """Time that only moves when someone sleeps, so tests run instantly."""

    def __init__(self) -> None:
        self.now = 1000.0
        self.sleeps: list[float] = []

    def __call__(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += seconds


def make_client(
    handler: httpx.MockTransport | None = None,
    *responses: httpx.Response,
    clock: FakeClock | None = None,
) -> tuple[HttpClient, list[httpx.Request], FakeClock]:
    """A client whose server answers with `responses` in order and records each request."""
    clock = clock or FakeClock()
    requests: list[httpx.Request] = []
    queue = list(responses)

    def respond(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return queue.pop(0)

    transport = handler or httpx.MockTransport(respond)
    limiter = RateLimiter(calls=1000, clock=clock, sleep=clock.sleep)  # effectively unlimited
    client = HttpClient(
        BASE_URL, SecretStr(API_KEY), limiter, transport=transport, sleep=clock.sleep
    )
    return client, requests, clock


# --- RateLimiter ---------------------------------------------------------------


def test_limiter_lets_calls_through_until_the_limit() -> None:
    clock = FakeClock()
    limiter = RateLimiter(calls=5, period_seconds=60, clock=clock, sleep=clock.sleep)

    for _ in range(5):
        limiter.wait()

    assert clock.sleeps == []


def test_limiter_waits_for_the_oldest_call_to_leave_the_window() -> None:
    clock = FakeClock()
    limiter = RateLimiter(calls=5, period_seconds=60, clock=clock, sleep=clock.sleep)
    for _ in range(5):
        limiter.wait()
        clock.now += 1  # calls at t=0, 1, 2, 3, 4 (relative)

    limiter.wait()  # 6th call at t=5 must wait until the t=0 call is 60s old

    assert clock.sleeps == [55.0]


# --- HttpClient ----------------------------------------------------------------


def test_sends_key_as_bearer_header_not_in_url() -> None:
    client, requests, _ = make_client(None, httpx.Response(200, json={"ok": True}))

    assert client.get_json("/v1/things", params={"a": 1}) == {"ok": True}
    assert requests[0].headers["Authorization"] == f"Bearer {API_KEY}"
    assert API_KEY not in str(requests[0].url)


def test_retries_429_honouring_retry_after() -> None:
    client, requests, clock = make_client(
        None,
        httpx.Response(429, headers={"Retry-After": "12"}),
        httpx.Response(200, json={"ok": True}),
    )

    assert client.get_json("/v1/things") == {"ok": True}
    assert len(requests) == 2
    assert clock.sleeps == [12.0]


def test_retries_5xx_with_backoff_then_succeeds() -> None:
    client, requests, clock = make_client(
        None,
        httpx.Response(503),
        httpx.Response(502),
        httpx.Response(200, json={"ok": True}),
    )

    assert client.get_json("/v1/things") == {"ok": True}
    assert clock.sleeps == [2.0, 4.0]


def test_gives_up_after_max_attempts() -> None:
    client, requests, _ = make_client(None, *[httpx.Response(500, text="boom")] * 5)

    with pytest.raises(SourceError, match="HTTP 500 after 5 attempt"):
        client.get_json("/v1/things")
    assert len(requests) == 5


def test_401_is_a_hard_error_without_retry() -> None:
    client, requests, _ = make_client(None, httpx.Response(401))

    with pytest.raises(AuthenticationError, match="key was rejected"):
        client.get_json("/v1/things")
    assert len(requests) == 1


def test_403_means_not_available() -> None:
    client, requests, _ = make_client(None, httpx.Response(403, json={"status": "NOT_AUTHORIZED"}))

    with pytest.raises(DataNotAvailable, match="not available on this plan"):
        client.get_json("/v1/things")
    assert len(requests) == 1


def test_other_4xx_fails_without_retry() -> None:
    client, requests, _ = make_client(None, httpx.Response(400, text="bad date"))

    with pytest.raises(SourceError, match="HTTP 400"):
        client.get_json("/v1/things")
    assert len(requests) == 1


def test_network_errors_are_retried() -> None:
    attempts = 0

    def flaky(request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        if attempts < 3:
            raise httpx.ConnectError("connection refused", request=request)
        return httpx.Response(200, json={"ok": True})

    client, _, clock = make_client(httpx.MockTransport(flaky))

    assert client.get_json("/v1/things") == {"ok": True}
    assert clock.sleeps == [2.0, 4.0]


def test_key_never_appears_in_logs_or_errors(caplog: pytest.LogCaptureFixture) -> None:
    # A badly behaved server that echoes the Authorization header back in every error body.
    def echo_key(request: httpx.Request) -> httpx.Response:
        echoed = f"bad request, header was {request.headers['Authorization']}"
        status = {"/a": 500, "/b": 403, "/c": 401, "/d": 400}[request.url.path]
        return httpx.Response(status, text=echoed)

    client, _, _ = make_client(httpx.MockTransport(echo_key))
    caplog.set_level(logging.DEBUG)  # every logger, httpx included, at its chattiest

    messages = []
    for path in ("/a", "/b", "/c", "/d"):
        with pytest.raises(SourceError) as error:
            client.get_json(path)
        messages.append(str(error.value))

    assert API_KEY not in caplog.text
    assert all(API_KEY not in message for message in messages)
    assert "***" in messages[0]  # the echoed key was redacted, not just absent
