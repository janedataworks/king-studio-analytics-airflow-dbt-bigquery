-- One row per day from the first report date (2026-06-30) to the end of 2027.
-- Mark as Date table in Power BI (column date).
with days as (
    {{ dbt_utils.date_spine(
        datepart="day",
        start_date="date '2026-06-30'",
        end_date="date '2028-01-01'"
    ) }}
)

select
    cast(format_date('%Y%m%d', date_day) as int64)     as date_key,
    date(date_day)                                      as date,
    extract(year from date_day)                         as year,
    extract(quarter from date_day)                      as quarter,
    concat('Q', extract(quarter from date_day))         as quarter_name,
    extract(month from date_day)                        as month,
    format_date('%B', date_day)                         as month_name,       -- December
    format_date('%Y-%m', date_day)                      as year_month,
    extract(isoweek from date_day)                      as iso_week,
    extract(dayofweek from date_day)                    as day_of_week,      -- 1 = Sunday
    format_date('%A', date_day)                         as day_name,         -- Monday
    extract(dayofweek from date_day) in (1, 7)          as is_weekend
from days
