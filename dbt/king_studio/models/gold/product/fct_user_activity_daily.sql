-- Product fact. Grain: day x player. Additive numbers only:
-- DAU = DISTINCTCOUNT(user_key), new users = SUM(new_users), ARPDAU, win rate ... are DAX measures.
-- Rebuild everything: dbt build --select fct_user_activity_daily --full-refresh
{{ config(
    materialized='incremental',
    incremental_strategy='insert_overwrite',
    partition_by={'field': 'event_date', 'data_type': 'date', 'granularity': 'day'},
    cluster_by=['game_key'],
) }}

select
    cast(format_date('%Y%m%d', event_date) as int64)                as date_key,
    {{ dbt_utils.generate_surrogate_key(['game_code']) }}            as game_key,
    {{ dbt_utils.generate_surrogate_key(['user_pseudo_id']) }}       as user_key,
    {{ dbt_utils.generate_surrogate_key(['country_code']) }}         as country_key,
    event_date,       -- partition column (hide in Power BI, use dim_date)
    if(is_new_user, 1, 0)                                           as new_users,
    events,
    sessions,
    engagement_time_sec,
    levels_started,
    levels_ended,
    levels_won,
    levels_lost,
    ad_impressions,
    ad_revenue_usd,
    iap_purchases,
    iap_revenue_usd
from {{ ref('user_daily') }}
{% if is_incremental() %}
where {{ run_window('event_date') }}
{% endif %}
