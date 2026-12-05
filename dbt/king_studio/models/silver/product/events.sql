-- All Firebase events, flat and de-duplicated (GA4 sometimes sends an event twice).
-- Incremental: each run re-writes its window (default the 3 days before today), so events that
-- GA4 delivers up to 72 hours late are picked up when bronze re-loads those days.
-- Rebuild everything: dbt build --select events+ --full-refresh
{{ config(
    partition_by={'field': 'event_date', 'data_type': 'date', 'granularity': 'day'},
    cluster_by=['event_name', 'user_pseudo_id'],
) }}

select *
from {{ ref('stg_firebase__events') }}
{% if is_incremental() %}
where {{ run_window('_shard_date') }}   -- filter on bronze's partition column: only those days are read
{% endif %}
qualify row_number() over (partition by event_key order by _loaded_at desc) = 1
