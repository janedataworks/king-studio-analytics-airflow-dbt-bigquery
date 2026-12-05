-- Level difficulty fact. Grain: day x player x level x difficulty (mode).
-- Built from the level_* events of silver events. Additive numbers only:
-- players on a level = DISTINCTCOUNT(user_key), win rate = SUM(wins) / SUM(completions),
-- avg attempts per player, boosters per completion ... are DAX measures.
-- play_duration arrives in milliseconds and has broken values (negative, hours long): only
-- 0 - 60 min attempts count towards play time.
-- Rebuild everything: dbt build --select fct_level_daily --full-refresh
{{ config(
    materialized='incremental',
    incremental_strategy='insert_overwrite',
    partition_by={'field': 'event_date', 'data_type': 'date', 'granularity': 'day'},
    cluster_by=['level'],
) }}

with level_events as (
    select
        event_date,
        game_code,
        user_pseudo_id,
        level,
        mode                                                        as level_difficulty,
        event_name,
        result,
        lose_by,
        if(play_duration between 0 and 3600000, play_duration, null) as play_duration_ms,
        coalesce(use_unlimited_ticket, 0) + coalesce(use_get_more_time, 0) + coalesce(use_prebooster_timer, 0)
          + coalesce(use_booster_freeze, 0) + coalesce(use_infitity_time, 0) as boosters_used,
        coalesce(use_get_more_time, 0)                              as extra_time_used
    from {{ ref('events') }}
    where event_name in ('level_start', 'level_end', 'level_exit', 'level_reopen')
      and level is not null
    {% if is_incremental() %}
      and {{ run_window('event_date') }}
    {% endif %}
)

select
    cast(format_date('%Y%m%d', event_date) as int64)                    as date_key,
    {{ dbt_utils.generate_surrogate_key(['game_code']) }}                as game_key,
    {{ dbt_utils.generate_surrogate_key(['user_pseudo_id']) }}           as user_key,
    level,                                                              -- degenerate dimension
    coalesce(level_difficulty, 'Unknown')                               as level_difficulty,
    event_date,       -- partition column (hide in Power BI, use dim_date)

    countif(event_name = 'level_start')                                 as attempts,
    countif(event_name = 'level_end')                                   as completions,
    countif(event_name = 'level_end' and result = 'win')                as wins,
    countif(event_name = 'level_end' and result = 'lose')               as losses,
    countif(event_name = 'level_end' and result in ('quit', 'exit'))    as quits,
    countif(event_name = 'level_end' and lose_by = 'out_of_time')       as losses_out_of_time,
    countif(event_name = 'level_end' and lose_by = 'bomb')              as losses_bomb,
    countif(event_name = 'level_exit')                                  as exits,
    countif(event_name = 'level_reopen')                                as reopens,
    cast(round(coalesce(sum(if(event_name in ('level_end', 'level_exit'), play_duration_ms, null)), 0) / 1000) as int64)
                                                                        as play_time_sec,
    sum(if(event_name = 'level_end', boosters_used, 0))                 as boosters_used,
    sum(if(event_name = 'level_end', extra_time_used, 0))               as extra_time_used
from level_events
group by event_date, game_code, user_pseudo_id, level, level_difficulty
