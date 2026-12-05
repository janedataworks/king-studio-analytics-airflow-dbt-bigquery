-- fct_level_daily must count every level event of silver: per day the same level_start and
-- level_end totals. Returns the days that differ (0 rows = pass).
{{ config(tags=['product']) }}

with silver as (
    select event_date,
           countif(event_name = 'level_start') as attempts,
           countif(event_name = 'level_end') as completions
    from {{ ref('events') }}
    where event_name in ('level_start', 'level_end') and level is not null
    group by event_date
),

gold as (
    select event_date, sum(attempts) as attempts, sum(completions) as completions
    from {{ ref('fct_level_daily') }}
    group by event_date
)

select event_date, s.attempts as silver_attempts, g.attempts as gold_attempts
from silver as s
full outer join gold as g using (event_date)
where s.event_date is null or g.event_date is null
   or s.attempts != g.attempts or s.completions != g.completions
