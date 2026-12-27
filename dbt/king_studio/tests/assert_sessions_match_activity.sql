-- fct_session_daily must hold exactly the sessions counted in fct_user_activity_daily, per day.
-- Returns the days that differ (0 rows = pass).
{{ config(tags=['product']) }}

with session_rows as (
    select event_date, count(*) as sessions
    from {{ ref('fct_session_daily') }}
    group by event_date
),

activity as (
    select event_date, sum(sessions) as sessions
    from {{ ref('fct_user_activity_daily') }}
    group by event_date
)

select event_date, s.sessions as session_rows, a.sessions as activity_sessions
from session_rows as s
full outer join activity as a using (event_date)
where coalesce(s.sessions, 0) != coalesce(a.sessions, 0)
