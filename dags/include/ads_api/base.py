"""Shared pieces for the 3 ad platform packages: result type, env vars, /health."""
from __future__ import annotations

import os
from dataclasses import dataclass, field
from datetime import date
from typing import Any

import requests


@dataclass
class FetchResult:
    """What every platform extract returns.

    rows:      raw report records, unchanged:
               {"report_date": "YYYY-MM-DD", "account_id": "<platform account id>", "payload": <record>}
    reference: raw reference records per bronze table name:
               {"id": "<key>", "payload": <record>}
    """

    rows: list[dict[str, Any]] = field(default_factory=list)
    reference: dict[str, list[dict[str, Any]]] = field(default_factory=dict)


def require_env(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        raise RuntimeError(f"Environment variable {name} is not set")
    return value


def latest_report_date(health_url: str) -> date:
    """Latest published report date from a platform /health endpoint (no token, not rate limited)."""
    resp = requests.get(health_url, timeout=30)
    resp.raise_for_status()
    return date.fromisoformat(resp.json()["latest_report_date"])
