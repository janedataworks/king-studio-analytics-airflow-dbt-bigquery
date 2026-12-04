"""HTTP client with throttling, retry and backoff for the marketing source APIs.

Shared by the meta, tiktok and google packages. Rules (docs/source-api-notes.md):
- 60 requests per rolling 60 seconds per token per platform -> client-side throttle.
- Rate-limit responses -> wait (platform-specific) and retry the same request.
- Network errors / HTTP 5xx -> exponential backoff 1, 2, 4, 8 s.
- Anything else (bad params, bad token, no access) -> ApiError, never retried.
"""
from __future__ import annotations

import logging
import time
from typing import Any, Callable, Mapping, Optional
from urllib.parse import urlsplit

import requests

log = logging.getLogger(__name__)


class ApiError(RuntimeError):
    """Request failed in a way that retrying will not fix."""


class DataNotReadyError(RuntimeError):
    """The requested report date is not published by the API yet."""


# classify(status, payload, headers) -> None on success, or seconds to wait before retrying.
# Raises ApiError for non-retryable errors.
Classifier = Callable[[int, Any, Mapping[str, str]], Optional[float]]


class ApiClient:
    def __init__(
        self,
        platform: str,
        classify: Classifier,
        *,
        min_interval: float = 1.1,  # ~55 requests/minute, under the 60/minute limit
        max_attempts: int = 5,
        timeout: float = 60,
        session: requests.Session | None = None,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        self.platform = platform
        self.classify = classify
        self.min_interval = min_interval
        self.max_attempts = max_attempts
        self.timeout = timeout
        self.session = session or requests.Session()
        self._sleep = sleep
        self._last_request = 0.0
        self.request_count = 0

    def _throttle(self) -> None:
        wait = self._last_request + self.min_interval - time.monotonic()
        if wait > 0:
            self._sleep(wait)
        self._last_request = time.monotonic()

    def request(
        self,
        method: str,
        url: str,
        *,
        headers: Mapping[str, str] | None = None,
        params: Mapping[str, Any] | None = None,
        json_body: Any = None,
    ) -> Any:
        # Only the path is ever logged: Meta paging URLs carry the access token in the query string.
        path = urlsplit(url).path
        for attempt in range(1, self.max_attempts + 1):
            self._throttle()
            self.request_count += 1
            try:
                resp = self.session.request(
                    method, url, headers=headers, params=params, json=json_body, timeout=self.timeout
                )
            except (requests.ConnectionError, requests.Timeout) as exc:
                wait = 2 ** (attempt - 1)
                log.warning("%s %s %s, attempt %d/%d, retry in %ss",
                            self.platform, path, type(exc).__name__, attempt, self.max_attempts, wait)
                self._sleep(wait)
                continue

            if resp.status_code >= 500:
                wait = 2 ** (attempt - 1)
                log.warning("%s %s HTTP %d, attempt %d/%d, retry in %ss",
                            self.platform, path, resp.status_code, attempt, self.max_attempts, wait)
                self._sleep(wait)
                continue

            try:
                payload = resp.json()
            except ValueError:
                raise ApiError(f"{self.platform} {path}: HTTP {resp.status_code}, response is not JSON") from None

            wait = self.classify(resp.status_code, payload, resp.headers)
            if wait is None:
                return payload
            log.warning("%s %s rate limited, attempt %d/%d, retry in %ss",
                        self.platform, path, attempt, self.max_attempts, wait)
            self._sleep(wait)

        raise ApiError(f"{self.platform} {path}: gave up after {self.max_attempts} attempts")
