-- Gold must carry exactly the silver numbers: same spend, installs and revenue per report date.
-- Returns the dates that differ (0 rows = pass).
{{ config(tags=['marketing']) }}

with silver as (
    select report_date, sum(spend_usd) as spend, sum(installs) as installs, sum(purchase_value_usd) as revenue
    from {{ ref('ad_performance') }}
    group by report_date
),

gold as (
    select report_date, sum(spend_usd) as spend, sum(installs) as installs, sum(purchase_value_usd) as revenue
    from {{ ref('fct_ad_performance_daily') }}
    group by report_date
)

select report_date, s.spend as silver_spend, g.spend as gold_spend
from silver as s
full outer join gold as g using (report_date)
where s.report_date is null or g.report_date is null
   or s.spend != g.spend or s.installs != g.installs or s.revenue != g.revenue
