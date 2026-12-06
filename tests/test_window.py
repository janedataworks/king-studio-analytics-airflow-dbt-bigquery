"""Unit tests for the run window (dags/include/window.py): the dates ingest loads and dbt re-builds."""
from __future__ import annotations

from datetime import UTC, date, datetime, timedelta, timezone

import pytest

from include.window import LOOKBACK_DAYS, WindowError, resolve_window, window_dates

FIRST = date(2026, 11, 5)
RUN_AFTER = datetime(2026, 12, 6, 1, 0, tzinfo=UTC)  # scheduled run at 01:00 UTC


def test_scheduled_run_takes_the_3_days_before_the_run_date():
    assert LOOKBACK_DAYS == 3
    assert resolve_window({}, RUN_AFTER, FIRST) == {"start": "2026-12-03", "end": "2026-12-05"}


def test_empty_params_count_as_scheduled():
    assert resolve_window({"start": None, "end": None}, RUN_AFTER, FIRST)["end"] == "2026-12-05"


def test_run_date_is_taken_in_utc():
    # 06:30 on Dec 6 in Vietnam (UTC+7) is still Dec 5 in UTC
    vietnam = datetime(2026, 12, 6, 6, 30, tzinfo=timezone(timedelta(hours=7)))
    assert resolve_window({}, vietnam, FIRST) == {"start": "2026-12-02", "end": "2026-12-04"}


def test_scheduled_window_never_starts_before_the_first_date():
    assert resolve_window({}, datetime(2026, 11, 7, 1, tzinfo=UTC), FIRST) == {
        "start": "2026-11-05",
        "end": "2026-11-06",
    }


def test_backfill_params_are_used_as_given():
    params = {"start": "2026-11-10", "end": "2026-11-30"}
    assert resolve_window(params, RUN_AFTER, FIRST) == params


@pytest.mark.parametrize(
    "params",
    [
        {"start": "2026-11-10"},                          # end missing
        {"end": "2026-11-10"},                            # start missing
        {"start": "2026-11-20", "end": "2026-11-10"},     # start after end
        {"start": "2026-11-01", "end": "2026-11-10"},     # before the first date
    ],
)
def test_bad_backfill_params_are_rejected(params):
    with pytest.raises(WindowError):
        resolve_window(params, RUN_AFTER, FIRST)


def test_window_dates_lists_every_day_in_order():
    assert window_dates({"start": "2026-11-29", "end": "2026-12-01"}) == [
        date(2026, 11, 29),
        date(2026, 11, 30),
        date(2026, 12, 1),
    ]
