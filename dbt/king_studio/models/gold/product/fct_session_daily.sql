-- Session fact. Grain: day x player x GA4 session (a session that crosses midnight has one row per day,
-- as in fct_user_activity_daily.sessions). Events without a session id are left out.
-- Median playtime = MEDIAN(engagement_time_sec), levels per session = AVERAGE(levels_played),
-- gameplay participation rate = share of rows with levels_played > 0 ... are DAX measures.
-- Rebuild everything: dbt build --select fct_session_daily --full-refresh
{{ config(
    materialized='incremental',
    incremental_strategy='insert_overwrite',
    partition_by={'field': 'event_date', 'data_type': 'date', 'granularity': 'day'},
    cluster_by=['game_key'],
) }}

with sessions as (
    select
        event_date,
        user_pseudo_id,
        ga_session_id,
        any_value(game_code)                                                as game_code,
        cast(round(sum(engagement_time_msec) / 1000) as int64)              as engagement_time_sec,
        count(distinct if(event_name in ('level_start', 'level_end'), level, null)) as levels_played
    from {{ ref('events') }}
    where ga_session_id is not null
    {% if is_incremental() %}
      and {{ run_window('event_date') }}
    {% endif %}
    group by event_date, user_pseudo_id, ga_session_id
)

select
    cast(format_date('%Y%m%d', event_date) as int64)            as date_key,
    {{ dbt_utils.generate_surrogate_key(['game_code']) }}        as game_key,
    {{ dbt_utils.generate_surrogate_key(['user_pseudo_id']) }}   as user_key,
    ga_session_id                                               as session_id,   -- unique per player only
    event_date,       -- partition column (hide in Power BI, use dim_date)
    engagement_time_sec,  -- null = GA4 sent no play time for the session (most of these have gameplay), not 0
    levels_played     -- different levels started or ended; 0 = no gameplay
from sessions
