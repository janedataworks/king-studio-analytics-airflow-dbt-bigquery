-- Staging must keep every bronze row exactly once: same row count, spend, impressions and clicks
-- per platform. Returns the platforms that differ (0 rows = pass).
{{ config(tags=['marketing']) }}

with bronze as (
    select 'Meta' as platform, count(*) as n,
           sum(cast(json_value(payload, '$.spend') as numeric)) as spend,
           sum(cast(json_value(payload, '$.impressions') as int64)) as impressions,
           sum(cast(json_value(payload, '$.clicks') as int64)) as clicks
    from {{ source('bronze_marketing', 'meta_ad_insights') }}
    union all
    select 'TikTok', count(*),
           sum(cast(json_value(payload, '$.metrics.spend') as numeric)),
           sum(cast(json_value(payload, '$.metrics.impressions') as int64)),
           sum(cast(json_value(payload, '$.metrics.clicks') as int64))
    from {{ source('bronze_marketing', 'tiktok_ad_report') }}
    union all
    select 'Google Ads', count(*),
           sum(cast(json_value(payload, '$.metrics.costMicros') as numeric)) / 1000000,
           sum(cast(json_value(payload, '$.metrics.impressions') as int64)),
           sum(cast(json_value(payload, '$.metrics.clicks') as int64))
    from {{ source('bronze_marketing', 'google_ads_ad_report') }}
),

staging as (
    select platform, count(*) as n, sum(spend_usd) as spend, sum(impressions) as impressions, sum(clicks) as clicks
    from (
        select platform, spend_usd, impressions, clicks from {{ ref('stg_meta__ad_insights') }}
        union all
        select platform, spend_usd, impressions, clicks from {{ ref('stg_tiktok__ad_report') }}
        union all
        select platform, spend_usd, impressions, clicks from {{ ref('stg_google__ad_report') }}
    )
    group by platform
)

select b.platform, b.n as bronze_rows, s.n as staging_rows, b.spend as bronze_spend, s.spend as staging_spend
from bronze as b
full outer join staging as s using (platform)
where s.platform is null or b.platform is null
   or b.n != s.n or b.spend != s.spend or b.impressions != s.impressions or b.clicks != s.clicks
