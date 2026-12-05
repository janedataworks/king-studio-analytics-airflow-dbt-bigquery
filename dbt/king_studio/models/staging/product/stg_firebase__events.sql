-- Firebase / GA4 events of Candy Crush Saga, flattened: one row per event, one column per
-- device / geo / app field, user property (up_*) and event parameter.
-- Replaces the flat_event SQL: parameters are named once (mode, level, ...) instead of per event
-- (ad_complete_mode, level_end_mode, ...); a column is NULL on events that do not send it.
-- The 25-event config lives in seeds firebase_events / firebase_event_params.

{#- event_params: name -> kind (see macros/ga4_param.sql). Types checked against the data. -#}
{%- set event_params = {
    'ga_session_id': 'int', 'ga_session_number': 'int', 'engagement_time_msec': 'int',
    'session_engaged': 'int', 'previous_first_open_count': 'int',
    'mode': 'string', 'level': 'int', 'placement': 'string',
    'ad_network': 'string', 'ad_platform': 'string', 'ad_format': 'string', 'ad_source': 'string',
    'ad_unit_name': 'string', 'ad_unit_code': 'string', 'ad_duration': 'float', 'end_type': 'string',
    'is_show': 'int', 'is_load': 'int', 'load_time': 'int', 'reward_type': 'string', 'reward_value': 'int',
    'value': 'num', 'currency': 'string', 'price': 'num', 'product_id': 'string', 'quantity': 'int',
    'pack_name': 'string', 'show_type': 'string', 'first_payment': 'string',
    'reason': 'string', 'resource_name': 'string', 'resource_amount': 'int_str', 'resource_balance': 'int_str',
    'island': 'string', 'rarity': 'string', 'option_choose': 'string', 'spin_by': 'string',
    'result': 'string', 'position': 'int_str', 'stage': 'int',
    'race_number': 'any', 'event_day': 'any',
    'play_type': 'string', 'play_index': 'int', 'lose_by': 'string', 'lose_index': 'int', 'exit_index': 'int',
    'cleared_items': 'int', 'total_items': 'int', 'total_duration_start': 'int', 'total_duration_end': 'int',
    'play_duration': 'int', 'remain_duration': 'int',
    'use_unlimited_ticket': 'int', 'use_get_more_time': 'int', 'use_prebooster_timer': 'int',
    'use_booster_freeze': 'int', 'use_infitity_time': 'int',
    'segment_before': 'string', 'segment_after': 'string',
    'unlock_by': 'any', 'type': 'any', 'detail': 'any',
} -%}

{#- user_properties: column -> (key, kind) -#}
{%- set user_properties = {
    'up_level': ('level', 'int_str'),
    'up_win_streak': ('win_streak', 'int_str'),
    'up_segment': ('Segment', 'string'),
    'up_skill': ('Skill', 'string'),
    'up_ua_network': ('ua_network', 'string'),
    'up_attribution_id': ('attribution_id', 'string'),
    'up_campaign': ('campaign', 'string'),
    'up_island_race': ('island_race', 'string'),
    'up_sky_race': ('sky_race', 'string'),
} %}

select
    {{ dbt_utils.generate_surrogate_key([
        'e.user_pseudo_id', 'e.event_timestamp', 'e.event_name',
        'e.batch_event_index', 'e.batch_page_id', 'e.batch_ordering_id'
    ]) }}                                                       as event_key,
    parse_date('%Y%m%d', e.event_date)                          as event_date,
    timestamp_micros(e.event_timestamp)                         as event_ts,
    e.event_name,
    coalesce(ev.event_label, initcap(replace(e.event_name, '_', ' '))) as event_label,
    coalesce(ev.event_group, 'Other')                           as event_group,
    coalesce(ev.is_tracked, false)                              as is_tracked_event,
    g.game_code,

    -- user
    e.user_pseudo_id,
    e.user_id,
    timestamp_micros(e.user_first_touch_timestamp)              as first_touch_ts,
    e.is_active_user,
    cast(e.user_ltv.revenue as numeric)                         as user_ltv_usd,
    {% for column, (key, kind) in user_properties.items() -%}
    {{ ga4_param(key, kind, 'e.user_properties') }} as {{ column }},
    {% endfor -%}
    timestamp_millis({{ ga4_param('first_open_time', 'int', 'e.user_properties') }}) as up_first_open_ts,

    -- device / app
    case e.platform when 'ANDROID' then 'Android' when 'IOS' then 'iOS' else e.platform end as platform,
    e.device.category                                           as device_category,
    e.device.mobile_brand_name,
    e.device.mobile_model_name,
    e.device.mobile_marketing_name,
    e.device.operating_system,
    e.device.operating_system_version,
    e.device.language,
    e.device.advertising_id,
    e.device.vendor_id,
    e.app_info.id                                               as app_id,
    e.app_info.version                                          as app_version,
    e.app_info.install_source,

    -- geo (GA4 gives the country name; the ISO code comes from seed countries)
    e.geo.country                                               as country_name,
    c.country_code,
    e.geo.region,
    e.geo.city,
    e.geo.continent,

    -- acquisition
    e.traffic_source.name                                       as traffic_source_name,
    e.traffic_source.medium                                     as traffic_source_medium,
    e.traffic_source.source                                     as traffic_source,

    -- event parameters
    cast(e.event_value_in_usd as numeric)                       as event_value_in_usd,
    {% for key, kind in event_params.items() -%}
    {{ ga4_param(key, kind, 'e.event_params') }} as {{ key }},
    {% endfor %}
    e._shard_date,
    e._loaded_at
from {{ source('bronze_product', 'ga4_events') }} as e
left join {{ ref('firebase_events') }} as ev
    on ev.event_name = e.event_name
left join {{ ref('games') }} as g
    on g.store_app_id = e.app_info.id
left join {{ ref('countries') }} as c
    on c.country_name = e.geo.country
