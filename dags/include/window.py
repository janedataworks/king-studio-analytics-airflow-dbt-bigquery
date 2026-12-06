"""Run window shared by the daily DAGs: the dates ingest loads and dbt re-builds.

Scheduled run: the LOOKBACK_DAYS dates before the run date (ads numbers keep changing for 3 days,
GA4 adds late events for ~72 hours), never before the first available date.
Backfill: params start / end (YYYY-MM-DD) of a manual trigger.
"""
from __future__ import annotations

from datetime import date, datetime, timedelta, timezone

LOOKBACK_DAYS = 3


class WindowError(ValueError):
    """Bad params: retrying cannot fix it."""


def resolve_window(params: dict, run_after: datetime, first_date: date) -> dict[str, str]:
    """Return {"start": "YYYY-MM-DD", "end": "YYYY-MM-DD"} for this run."""
    if params.get("start") or params.get("end"):
        if not (params.get("start") and params.get("end")):
            raise WindowError("Params start and end must be given together")
        start, end = date.fromisoformat(params["start"]), date.fromisoformat(params["end"])
        if start > end or start < first_date:
            raise WindowError(f"Invalid window {start} .. {end} (data starts {first_date})")
    else:
        end = run_after.astimezone(timezone.utc).date() - timedelta(days=1)
        start = max(end - timedelta(days=LOOKBACK_DAYS - 1), first_date)
    return {"start": start.isoformat(), "end": end.isoformat()}


def window_dates(window: dict[str, str]) -> list[date]:
    """Every date of the window, in order."""
    start, end = date.fromisoformat(window["start"]), date.fromisoformat(window["end"])
    return [start + timedelta(days=i) for i in range((end - start).days + 1)]
