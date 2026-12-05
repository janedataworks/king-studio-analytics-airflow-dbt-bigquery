-- Gold must carry exactly the silver events: per day the same event count, IAP revenue and ad revenue.
-- Returns the days that differ (0 rows = pass).
{{ config(tags=['product']) }}

with silver as (
    select event_date,
           count(*) as events,
           coalesce(sum(if(event_name = 'in_app_purchase', event_value_in_usd, null)), 0) as iap_revenue,
           cast(coalesce(sum(if(event_name = 'ad_impression', value, null)), 0) as numeric) as ad_revenue
    from {{ ref('events') }}
    group by event_date
),

gold as (
    select event_date, sum(events) as events, sum(iap_revenue_usd) as iap_revenue, sum(ad_revenue_usd) as ad_revenue
    from {{ ref('fct_user_activity_daily') }}
    group by event_date
)

select event_date, s.events as silver_events, g.events as gold_events
from silver as s
full outer join gold as g using (event_date)
where s.event_date is null or g.event_date is null
   or s.events != g.events or s.iap_revenue != g.iap_revenue
   or abs(s.ad_revenue - g.ad_revenue) > 0.01   -- ad revenue is summed from floats per player first
