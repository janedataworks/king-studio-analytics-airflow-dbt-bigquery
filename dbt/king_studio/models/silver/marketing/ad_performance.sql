-- Meta, TikTok and Google Ads in one table. Grain: report_date x platform x ad x country.
-- Incremental: each run re-writes the partitions of its window (insert_overwrite), so numbers that
-- change during the 3-day attribution window are replaced, never duplicated.
-- Rebuild everything: dbt build --select ad_performance --full-refresh
{{ config(
    partition_by={'field': 'report_date', 'data_type': 'date', 'granularity': 'day'},
    cluster_by=['platform', 'game_code'],
) }}

with unioned as (
    select * from {{ ref('stg_meta__ad_insights') }}
    union all
    select * from {{ ref('stg_tiktok__ad_report') }}
    union all
    select * from {{ ref('stg_google__ad_report') }}
)

select *
from unioned
{% if is_incremental() %}
where {{ run_window('report_date') }}
{% endif %}
-- safety net: one row per grain even if a source ever repeats a record (newest load wins)
qualify row_number() over (
    partition by report_date, platform, ad_id, country_code
    order by _loaded_at desc
) = 1
