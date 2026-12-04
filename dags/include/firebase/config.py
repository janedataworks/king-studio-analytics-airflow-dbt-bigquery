"""Firebase / GA4 event export (Product Analytics source) settings.

The mentor's GA4 export (project sound-machine-513207-u6, dataset candycrushsaga) is copied
into our project by a BigQuery Data Transfer, one sharded table per day:
    <GCP_PROJECT_ID>.raw_zone.events_intraday_YYYYMMDD
Day D's table appears at ~21:00 UTC on D. GA4 can still add late events to a day for
~72 hours, so the pipeline re-loads the last 3 days on every run.
"""

SOURCE_DATASET = "raw_zone"
SOURCE_TABLE_PREFIX = "events_intraday_"

GAME = "Candy Crush Saga"  # the only game with product events
EARLIEST_EVENT_DATE = "2026-11-05"  # first shard copied by the transfer
