-- One row per player (user_pseudo_id): install date, first-seen attributes and latest state.
-- installed_before_tracking: the player's early days are not in the data (events start 2026-11-05),
-- filter them out of cohort / retention visuals.
select
    {{ dbt_utils.generate_surrogate_key(['user_pseudo_id']) }}                               as user_key,
    user_pseudo_id,
    array_agg(user_id ignore nulls order by event_ts desc limit 1)[safe_offset(0)]           as user_id,
    min(event_date)                                                                          as first_seen_date,
    max(event_date)                                                                          as last_seen_date,
    min(first_touch_ts)                                                                      as first_touch_ts,
    -- install date: earliest GA4 first_touch of the player (= first_open day for 94% of players,
    -- also known for players who installed before tracking started)
    date(min(first_touch_ts))                                                                as install_date,
    date(min(first_touch_ts)) < date '2026-11-05'                                            as installed_before_tracking,
    -- at install (first event)
    array_agg(country_name ignore nulls order by event_ts limit 1)[safe_offset(0)]           as install_country,
    array_agg(platform ignore nulls order by event_ts limit 1)[safe_offset(0)]               as install_platform,
    array_agg(traffic_source ignore nulls order by event_ts limit 1)[safe_offset(0)]         as install_source,
    array_agg(traffic_source_medium ignore nulls order by event_ts limit 1)[safe_offset(0)]  as install_medium,
    array_agg(traffic_source_name ignore nulls order by event_ts limit 1)[safe_offset(0)]    as install_campaign,
    array_agg(up_ua_network ignore nulls order by event_ts limit 1)[safe_offset(0)]          as ua_network,
    -- latest
    array_agg(mobile_brand_name ignore nulls order by event_ts desc limit 1)[safe_offset(0)] as device_brand,
    array_agg(mobile_model_name ignore nulls order by event_ts desc limit 1)[safe_offset(0)] as device_model,
    array_agg(app_version ignore nulls order by event_ts desc limit 1)[safe_offset(0)]       as app_version,
    array_agg(up_level ignore nulls order by event_ts desc limit 1)[safe_offset(0)]          as current_level,
    array_agg(up_segment ignore nulls order by event_ts desc limit 1)[safe_offset(0)]        as segment,
    array_agg(up_skill ignore nulls order by event_ts desc limit 1)[safe_offset(0)]          as skill,
    array_agg(user_ltv_usd ignore nulls order by event_ts desc limit 1)[safe_offset(0)]      as ltv_usd
from {{ ref('events') }}
group by user_pseudo_id
