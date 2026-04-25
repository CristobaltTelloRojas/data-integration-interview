"""Tests for the retry-on-transient-failure logic in BanxicoAPI._get."""

from __future__ import annotations

from unittest.mock import patch

import httpx
import pytest

from vmetrix.banxico_api import (
    MAX_BACKOFF_SECONDS,
    RETRYABLE_STATUS,
    BanxicoAPI,
)


def _make_api(retries: int = 3, base_backoff: float = 0.0) -> BanxicoAPI:
    """API instance whose backoff is 0s so tests don't actually sleep."""
    return BanxicoAPI(token="t", retries=retries, base_backoff=base_backoff)


def _stub_responses(api: BanxicoAPI, statuses: list[int], body: dict | None = None):
    """Patch the underlying httpx.Client.get to yield *statuses* in order.

    Each call returns an httpx.Response with the given status code; the
    body is the JSON ``body`` dict when 2xx, otherwise an empty body.
    """
    body = body or {"ok": True}
    responses = [
        httpx.Response(
            status_code=s,
            json=body if 200 <= s < 300 else {"error": s},
            request=httpx.Request("GET", "https://www.banxico.org.mx/SieAPIRest/service/x"),
        )
        for s in statuses
    ]
    iterator = iter(responses)

    def _get(_path: str) -> httpx.Response:
        return next(iterator)

    return patch.object(api._client, "get", side_effect=_get)


@pytest.mark.parametrize("status", sorted(RETRYABLE_STATUS))
def test_retries_on_retryable_status_then_succeeds(status):
    api = _make_api(retries=3)
    with _stub_responses(api, [status, 200], body={"hi": 1}), \
         patch("vmetrix.banxico_api.time.sleep") as sleep:
        out = api._get("v1/series/SF43718")
    assert out == {"hi": 1}
    # One retry → one sleep.
    assert sleep.call_count == 1


def test_retries_exhausted_raises_http_error():
    api = _make_api(retries=2)
    # 3 calls = 1 initial + 2 retries, all 503.
    with _stub_responses(api, [503, 503, 503]), \
         patch("vmetrix.banxico_api.time.sleep") as sleep:
        with pytest.raises(httpx.HTTPStatusError):
            api._get("v1/series/SF43718")
    # 2 retries → 2 sleeps before giving up.
    assert sleep.call_count == 2


@pytest.mark.parametrize("status", [400, 401, 403, 404])
def test_non_retryable_4xx_raises_immediately(status):
    api = _make_api(retries=3)
    with _stub_responses(api, [status]), \
         patch("vmetrix.banxico_api.time.sleep") as sleep:
        with pytest.raises(httpx.HTTPStatusError):
            api._get("v1/series/SF43718")
    # No retries on non-retryable status.
    assert sleep.call_count == 0


def test_honors_retry_after_header_when_numeric():
    api = _make_api(retries=2, base_backoff=10.0)  # exp would otherwise be ~10s
    response_429 = httpx.Response(
        status_code=429,
        headers={"Retry-After": "2"},
        json={"error": 429},
        request=httpx.Request("GET", "https://x/x"),
    )
    response_200 = httpx.Response(
        status_code=200,
        json={"ok": True},
        request=httpx.Request("GET", "https://x/x"),
    )
    seq = iter([response_429, response_200])
    with patch.object(api._client, "get", side_effect=lambda _p: next(seq)), \
         patch("vmetrix.banxico_api.time.sleep") as sleep:
        api._get("v1/series/SF43718")
    # The single sleep call must use the Retry-After value, not exponential.
    assert sleep.call_args.args[0] == pytest.approx(2.0)


def test_retry_after_capped_by_max_backoff():
    api = _make_api(retries=1)
    response_429 = httpx.Response(
        status_code=429,
        headers={"Retry-After": "999999"},
        json={"error": 429},
        request=httpx.Request("GET", "https://x/x"),
    )
    response_200 = httpx.Response(
        status_code=200,
        json={"ok": True},
        request=httpx.Request("GET", "https://x/x"),
    )
    seq = iter([response_429, response_200])
    with patch.object(api._client, "get", side_effect=lambda _p: next(seq)), \
         patch("vmetrix.banxico_api.time.sleep") as sleep:
        api._get("v1/series/SF43718")
    # The huge Retry-After value must be capped, never make the pipeline
    # hang for a quarter-million seconds.
    assert sleep.call_args.args[0] <= MAX_BACKOFF_SECONDS
