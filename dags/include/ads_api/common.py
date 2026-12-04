"""Shared by meta.py, tiktok.py, google.py: HTTP client with throttle, retry and backoff.

- 60 requests / 60 s per token per platform -> wait ~1.1 s between requests.
- Rate limited -> wait (seconds given by the platform's classify function) and retry.
- Network error / HTTP 5xx -> retry after 1, 2, 4, 8 s.
- Anything else (bad token, bad params) -> ApiError, never retried.
"""
from __future__ import annotations

import logging
import os
import time
from dataclasses import dataclass, field
from datetime import date
from urllib.parse import urlsplit

import requests

log = logging.getLogger(__name__)


class ApiError(RuntimeError):
    """Request failed in a way that retrying will not fix."""


class DataNotReadyError(RuntimeError):
    """The requested date is not published yet."""


@dataclass
class FetchResult:
    rows: list = field(default_factory=list)       # {"report_date", "account_id", "payload"}
    reference: dict = field(default_factory=dict)  # table name -> [{"id", "payload"}]


def env(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        raise RuntimeError(f"Environment variable {name} is not set")
    return value


def latest_report_date(health_url: str) -> date:
    """Latest published report date from a platform /health endpoint (no token needed)."""
    resp = requests.get(health_url, timeout=30)
    resp.raise_for_status()
    return date.fromisoformat(resp.json()["latest_report_date"])


class ApiClient:
    def __init__(self, platform: str, classify, min_interval: float = 1.1, max_attempts: int = 5):
        self.platform = platform
        self.classify = classify  # (status, payload, headers) -> None if OK, else seconds to wait
        self.min_interval = min_interval
        self.max_attempts = max_attempts
        self.session = requests.Session()
        self.request_count = 0
        self._last = 0.0

    def request(self, method: str, url: str, headers=None, params=None, json_body=None):
        path = urlsplit(url).path  # never log the query string: Meta paging URLs contain the token
        for attempt in range(1, self.max_attempts + 1):
            time.sleep(max(0.0, self._last + self.min_interval - time.monotonic()))
            self._last = time.monotonic()
            self.request_count += 1

            try:
                resp = self.session.request(method, url, headers=headers, params=params, json=json_body, timeout=60)
            except (requests.ConnectionError, requests.Timeout) as exc:
                wait = 2 ** (attempt - 1)
                log.warning("%s %s %s, retry in %ss", self.platform, path, type(exc).__name__, wait)
                time.sleep(wait)
                continue

            if resp.status_code >= 500:
                wait = 2 ** (attempt - 1)
                log.warning("%s %s HTTP %d, retry in %ss", self.platform, path, resp.status_code, wait)
                time.sleep(wait)
                continue

            try:
                payload = resp.json()
            except ValueError:
                raise ApiError(f"{self.platform} {path}: HTTP {resp.status_code}, not JSON") from None

            wait = self.classify(resp.status_code, payload, resp.headers)
            if wait is None:
                return payload
            log.warning("%s %s rate limited, retry in %ss", self.platform, path, wait)
            time.sleep(wait)

        raise ApiError(f"{self.platform} {path}: gave up after {self.max_attempts} attempts")
