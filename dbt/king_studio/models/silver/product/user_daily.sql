-- One row per player per day: what they did. Source of fct_user_activity_daily.
-- IAP revenue = in_app_purchase.event_value_in_usd (GA4 converts to USD; iap_purchase mixes USD/EUR).
-- Ad revenue  = ad_impression.value (USD).
{{ config(
    partition_by={'field': 'event_date', 'data_type': 'date', 'granularity': 'day'},
    cluster_by=['game_code'],
) }}

select
    event_date,
    user_pseudo_id,
    any_value(game_code)                                                            as game_code,
    -- attributes at the player's last event of the day
    array_agg(country_code ignore nulls order by event_ts desc limit 1)[safe_offset(0)] as country_code,
    array_agg(platform ignore nulls order by event_ts desc limit 1)[safe_offset(0)]     as platform,
    array_agg(app_version ignore nulls order by event_ts desc limit 1)[safe_offset(0)]  as app_version,
    max(up_level)                                                                   as max_level,

    logical_or(event_name = 'first_open')                                           as is_new_user,
    count(*)                                                                        as events,
    count(distinct ga_session_id)                                                   as sessions,
    cast(round(coalesce(sum(engagement_time_msec), 0) / 1000) as int64)             as engagement_time_sec,
    countif(event_name = 'level_start')                                             as levels_started,
    countif(event_name = 'level_end')                                               as levels_ended,
    countif(event_name = 'level_end' and result = 'win')                            as levels_won,
    countif(event_name = 'level_end' and result = 'lose')                           as levels_lost,
    countif(event_name = 'ad_impression')                                           as ad_impressions,
    cast(coalesce(sum(if(event_name = 'ad_impression', value, null)), 0) as numeric) as ad_revenue_usd,
    countif(event_name = 'in_app_purchase')                                         as iap_purchases,
    coalesce(sum(if(event_name = 'in_app_purchase', event_value_in_usd, null)), 0)  as iap_revenue_usd
from {{ ref('events') }}
{% if is_incremental() %}
where {{ run_window('event_date') }}
{% endif %}
group by event_date, user_pseudo_id
