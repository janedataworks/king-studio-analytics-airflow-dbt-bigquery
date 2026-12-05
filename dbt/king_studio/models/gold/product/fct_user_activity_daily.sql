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
    cast(format_date('%Y%m%d', d.event_date) as int64)              as date_key,
    {{ dbt_utils.generate_surrogate_key(['d.game_code']) }}          as game_key,
    {{ dbt_utils.generate_surrogate_key(['d.user_pseudo_id']) }}     as user_key,
    {{ dbt_utils.generate_surrogate_key(['d.country_code']) }}       as country_key,
    d.event_date,     -- partition column (hide in Power BI, use dim_date)
    -- 0 = install day, 1 = next day ...: D1 / D7 retention and cohort heatmaps filter on this
    date_diff(d.event_date, u.install_date, day)                    as days_since_install,
    if(d.is_new_user, 1, 0)                                         as new_users,
    d.events,
    d.sessions,
    d.engagement_time_sec,
    d.levels_started,
    d.levels_ended,
    d.levels_won,
    d.levels_lost,
    d.ad_impressions,
    d.ad_revenue_usd,
    d.iap_purchases,
    d.iap_revenue_usd
from {{ ref('user_daily') }} as d
left join {{ ref('dim_user') }} as u
    on u.user_pseudo_id = d.user_pseudo_id
{% if is_incremental() %}
where {{ run_window('d.event_date') }}
{% endif %}
