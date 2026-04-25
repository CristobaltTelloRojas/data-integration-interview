"""HTTP client for the Banxico SIE REST API.

Resilience layer:

    * **Transport-level retries** (3, configured on ``httpx.HTTPTransport``) —
      handle TCP/TLS connection drops, DNS hiccups, etc.
    * **Status-level retries** (this module) — retry idempotent GETs
      that returned ``429`` (rate-limited) or ``5xx`` (transient
      server error). Honors the ``Retry-After`` response header when
      present, otherwise applies exponential backoff with jitter,
      capped at :data:`MAX_BACKOFF_SECONDS`.

Non-retryable status codes (``4xx`` other than ``429``) propagate
immediately as ``httpx.HTTPStatusError`` — those are bugs we want to
fix, not paper over.
"""

import logging
import random
import time
from typing import Any

import httpx

from vmetrix.config import get_config

logger = logging.getLogger(__name__)

DEFAULT_TIMEOUT = 15.0
DEFAULT_RETRIES = 3
DEFAULT_BASE_BACKOFF = 1.0
MAX_BACKOFF_SECONDS = 30.0

# HTTP status codes that warrant a retry. 429 = rate limited;
# 5xx = transient server error. Everything else propagates.
RETRYABLE_STATUS: frozenset[int] = frozenset({429, 500, 502, 503, 504})


class BanxicoAPI:
    """Client for the Banxico SIE REST API.

    Provides methods to query economic series metadata and data points
    from the Sistema de Informacion Economica (SIE) of Banco de Mexico.

    Uses a persistent ``httpx.Client`` so TCP/TLS connections are reused
    across calls. Safe to use as a context manager; otherwise call
    :meth:`close` when done.
    """

    BASE_URL = "https://www.banxico.org.mx/SieAPIRest/service"

    def __init__(
        self,
        token: str | None = None,
        timeout: float = DEFAULT_TIMEOUT,
        retries: int = DEFAULT_RETRIES,
        base_backoff: float = DEFAULT_BASE_BACKOFF,
    ):
        self._token = token or get_config().get("TOKEN_BANXICO")
        if not self._token:
            raise ValueError(
                "TOKEN_BANXICO is not set — add it to vmetrix/.env or pass token=..."
            )

        self._max_retries = retries
        self._base_backoff = base_backoff
        self._client = httpx.Client(
            base_url=self.BASE_URL,
            headers={"Bmx-Token": self._token},
            timeout=timeout,
            transport=httpx.HTTPTransport(retries=retries),
        )

    def __repr__(self) -> str:
        return f"BanxicoAPI(base_url={self.BASE_URL})"

    def __enter__(self) -> "BanxicoAPI":
        return self

    def __exit__(self, *exc: Any) -> None:
        self.close()

    def close(self) -> None:
        self._client.close()

    def _compute_backoff(self, response: httpx.Response, attempt: int) -> float:
        """Pick the wait time before the next retry.

        Honors ``Retry-After`` (RFC 7231) when the server sends it as
        a delta-seconds integer; otherwise falls back to exponential
        backoff with jitter, capped at :data:`MAX_BACKOFF_SECONDS`.
        """
        retry_after = response.headers.get("Retry-After")
        if retry_after is not None:
            try:
                return min(max(float(retry_after), 0.0), MAX_BACKOFF_SECONDS)
            except ValueError:
                # HTTP-date format is also valid for Retry-After but rare.
                # Fall through to exponential backoff.
                pass
        # Exponential with jitter: base * 2^attempt + uniform(0, 1).
        return min(
            self._base_backoff * (2 ** attempt) + random.random(),
            MAX_BACKOFF_SECONDS,
        )

    def _get(self, endpoint: str, raw_response: bool = False) -> Any:
        path = "/" + endpoint.lstrip("/")
        logger.debug("GET %s%s", self.BASE_URL, path)

        for attempt in range(self._max_retries + 1):
            response = self._client.get(path)
            status = response.status_code

            if status in RETRYABLE_STATUS and attempt < self._max_retries:
                wait = self._compute_backoff(response, attempt)
                logger.warning(
                    "GET %s%s -> HTTP %d (retryable). attempt %d/%d, sleeping %.2fs",
                    self.BASE_URL, path, status, attempt + 1, self._max_retries, wait,
                )
                time.sleep(wait)
                continue

            # Either success, non-retryable error, or out of retries.
            response.raise_for_status()
            logger.info(
                "GET %s%s -> HTTP: %d", self.BASE_URL, path, status,
            )
            if raw_response:
                return f"{status}: {response.text}"
            return response.json()

        # Unreachable: the loop either returns or raise_for_status raises.
        raise RuntimeError("retry loop exited without returning a value")

    def get_metadata(self, series: str, raw_response: bool = False) -> Any:
        """Retrieve metadata for the given series (comma-separated IDs).

        The API supports up to ~20 series IDs separated by commas.
        """
        return self._get(f"v1/series/{series}", raw_response=raw_response)

    def get_last_value(self, series: str, raw_response: bool = False) -> Any:
        """Retrieve the most recent data point for the given series.

        Comma-separated series IDs are batched in a single HTTP call.
        """
        return self._get(
            f"v1/series/{series}/datos/oportuno", raw_response=raw_response
        )

    def get_values_between(
        self,
        series: str,
        start_date: str,
        end_date: str,
        raw_response: bool = False,
    ) -> Any:
        """Retrieve data points for the given series within ``[start, end]``.

        Dates must be in ``YYYY-MM-DD`` format. Comma-separated series
        IDs are batched in a single HTTP call.
        """
        return self._get(
            f"v1/series/{series}/datos/{start_date}/{end_date}",
            raw_response=raw_response,
        )


def get_banxico_api() -> BanxicoAPI:
    """Create and return a new BanxicoAPI instance."""
    return BanxicoAPI()
