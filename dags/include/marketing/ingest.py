"""Pull marketing ad reports from the source APIs into BigQuery bronze.

Each run re-pulls the last 3 report dates (installs/purchases keep changing for
3 days, attribution window) and overwrites one partition per date.

Run by hand inside the Airflow container:
    docker compose exec airflow-scheduler bash -c \
        "cd /opt/airflow/dags && python -m include.marketing.ingest --platform all"
Options: --run-date YYYY-MM-DD (window = run_date-3 .. run_date-1),
         --start/--end YYYY-MM-DD (explicit window, e.g. backfill), --dry-run (fetch only).
"""
from __future__ import annotations

import argparse
import logging
import sys
from collections import defaultdict
from datetime import date, datetime, timedelta, timezone

from .http_client import DataNotReadyError
from .sources import FETCHERS, HEALTH_URLS, latest_report_date

log = logging.getLogger(__name__)

PLATFORMS = ("meta", "tiktok", "google")
LOOKBACK_DAYS = 3
EARLIEST_REPORT_DATE = date(2026, 6, 30)  # API silently drops earlier dates


def report_window(run_date: date, lookback_days: int = LOOKBACK_DAYS) -> tuple[date, date]:
    """Report dates to pull for a run on run_date: the `lookback_days` days before it."""
    end = run_date - timedelta(days=1)
    start = end - timedelta(days=lookback_days - 1)
    return start, end


def _date_range(start: date, end: date) -> list[date]:
    return [start + timedelta(days=i) for i in range((end - start).days + 1)]


def check_freshness(platform: str, end: date) -> None:
    """Raise DataNotReadyError if `end` is later than the latest published report date."""
    if platform in HEALTH_URLS:
        latest = latest_report_date(platform)
    else:
        # TikTok has no /health: use the other platforms (same nightly load job)
        dates = [d for d in (latest_report_date(p) for p in HEALTH_URLS) if d is not None]
        latest = min(dates) if dates else None
    if latest is not None and end > latest:
        raise DataNotReadyError(f"{platform}: requested {end}, latest published report date is {latest}")


def ingest_platform(platform: str, start: date, end: date, *, dry_run: bool = False, client=None) -> dict[date, int]:
    """Fetch [start, end] for one platform and overwrite those partitions in bronze. Returns rows per date."""
    if platform not in FETCHERS:
        raise ValueError(f"Unknown platform {platform!r}, expected one of {PLATFORMS}")
    if start > end:
        raise ValueError(f"start {start} is after end {end}")
    if start < EARLIEST_REPORT_DATE:
        raise ValueError(f"start {start} is before the earliest available report date {EARLIEST_REPORT_DATE}")

    check_freshness(platform, end)
    rows = FETCHERS[platform](start, end)

    by_date: dict[date, list[dict]] = defaultdict(list)
    for row in rows:
        d = date.fromisoformat(row["report_date"])
        if not start <= d <= end:
            raise RuntimeError(f"{platform}: API returned report_date {d} outside requested {start}..{end}")
        by_date[d].append(row)

    counts = {d: len(by_date[d]) for d in _date_range(start, end)}
    if dry_run:
        log.info("%s dry run, nothing written: %s", platform, {str(d): n for d, n in counts.items()})
        return counts

    from .bronze import ensure_table, get_client, overwrite_partition  # BigQuery only needed when writing

    client = client or get_client()
    table = ensure_table(client, platform)
    loaded_at = datetime.now(timezone.utc)
    for d in _date_range(start, end):
        overwrite_partition(client, table, platform, d, by_date[d], loaded_at)
    return counts


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Ingest marketing API data into BigQuery bronze")
    parser.add_argument("--platform", choices=[*PLATFORMS, "all"], default="all")
    parser.add_argument("--run-date", type=date.fromisoformat, help="window = run_date-3 .. run_date-1 (default: today UTC)")
    parser.add_argument("--start", type=date.fromisoformat)
    parser.add_argument("--end", type=date.fromisoformat)
    parser.add_argument("--dry-run", action="store_true", help="fetch and count only, do not write to BigQuery")
    args = parser.parse_args(argv)

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")

    if args.start or args.end:
        if not (args.start and args.end):
            parser.error("--start and --end must be given together")
        start, end = args.start, args.end
    else:
        start, end = report_window(args.run_date or datetime.now(timezone.utc).date())

    platforms = PLATFORMS if args.platform == "all" else (args.platform,)
    log.info("Window %s .. %s, platforms %s", start, end, ", ".join(platforms))
    for p in platforms:
        counts = ingest_platform(p, start, end, dry_run=args.dry_run)
        print(f"{p:7s} " + "  ".join(f"{d}: {n}" for d, n in counts.items()))
    return 0


if __name__ == "__main__":
    sys.exit(main())
