-- TikTok ad x country x day. Grouping columns sit under dimensions, everything else under metrics;
-- all values are strings. conversion = installs, purchase = purchases.
with parsed as (
    select
        r.report_date,
        'TikTok'                                                            as platform,
        r.account_id,
        a.account_name,
        json_value(r.payload, '$.metrics.campaign_id')                      as campaign_id,
        json_value(r.payload, '$.metrics.campaign_name')                    as campaign_name,
        json_value(r.payload, '$.metrics.adgroup_id')                       as adgroup_id,
        json_value(r.payload, '$.metrics.adgroup_name')                     as adgroup_name,
        json_value(r.payload, '$.dimensions.ad_id')                         as ad_id,
        json_value(r.payload, '$.metrics.ad_name')                          as ad_name,
        json_value(r.payload, '$.dimensions.country_code')                  as country_code,
        coalesce(safe_cast(json_value(r.payload, '$.metrics.spend') as numeric), 0)                as spend_usd,
        coalesce(safe_cast(json_value(r.payload, '$.metrics.impressions') as int64), 0)            as impressions,
        coalesce(safe_cast(json_value(r.payload, '$.metrics.clicks') as int64), 0)                 as clicks,
        coalesce(safe_cast(json_value(r.payload, '$.metrics.conversion') as int64), 0)             as installs,
        coalesce(safe_cast(json_value(r.payload, '$.metrics.purchase') as int64), 0)               as purchases,
        coalesce(safe_cast(json_value(r.payload, '$.metrics.total_purchase_value') as numeric), 0) as purchase_value_usd,
        r._loaded_at
    from {{ source('bronze_marketing', 'tiktok_ad_report') }} as r
    left join {{ ref('stg_tiktok__advertisers') }} as a
        on a.account_id = r.account_id
)

{{ enrich_ad_report('parsed') }}
