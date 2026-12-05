-- Marketing fact. Grain: day x ad x country (ad = creative; campaign, game and platform are
-- reachable through their keys). Only additive numbers: CPI, CTR, ROAS are DAX measures in Power BI.
-- Incremental like silver: the run window's partitions are re-written.
-- Rebuild everything: dbt build --select fct_ad_performance_daily --full-refresh
{{ config(
    materialized='incremental',
    incremental_strategy='insert_overwrite',
    partition_by={'field': 'report_date', 'data_type': 'date', 'granularity': 'day'},
    cluster_by=['game_key', 'platform_key'],
) }}

select
    cast(format_date('%Y%m%d', report_date) as int64)                    as date_key,
    {{ dbt_utils.generate_surrogate_key(['game_code']) }}                 as game_key,
    {{ dbt_utils.generate_surrogate_key(['platform']) }}                  as platform_key,
    {{ dbt_utils.generate_surrogate_key(['platform', 'campaign_id']) }}   as campaign_key,
    {{ dbt_utils.generate_surrogate_key(['platform', 'ad_id']) }}         as ad_key,
    {{ dbt_utils.generate_surrogate_key(['country_code']) }}              as country_key,
    report_date,      -- partition column (hide in Power BI, use dim_date)
    spend_usd,
    impressions,
    clicks,
    installs,
    purchases,
    purchase_value_usd
from {{ ref('ad_performance') }}
{% if is_incremental() %}
where {{ run_window('report_date') }}
{% endif %}
