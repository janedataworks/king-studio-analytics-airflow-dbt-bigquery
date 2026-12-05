-- Google Ads ad x country x day. Cost is in micros (1 USD = 1,000,000), conversions are doubles,
-- purchases = allConversions - conversions, conversionsValue is already USD.
-- Country arrives as "geoTargetConstants/<id>" and is mapped to ISO-2 with stg_google__geo.
with parsed as (
    select
        r.report_date,
        'Google Ads'                                                        as platform,
        r.account_id,
        cu.account_name,
        json_value(r.payload, '$.campaign.id')                              as campaign_id,
        json_value(r.payload, '$.campaign.name')                            as campaign_name,
        json_value(r.payload, '$.adGroup.id')                               as adgroup_id,
        json_value(r.payload, '$.adGroup.name')                             as adgroup_name,
        json_value(r.payload, '$.adGroupAd.ad.id')                          as ad_id,
        json_value(r.payload, '$.adGroupAd.ad.name')                        as ad_name,
        geo.country_code,
        coalesce(safe_cast(json_value(r.payload, '$.metrics.costMicros') as numeric), 0) / 1000000  as spend_usd,
        coalesce(safe_cast(json_value(r.payload, '$.metrics.impressions') as int64), 0)             as impressions,
        coalesce(safe_cast(json_value(r.payload, '$.metrics.clicks') as int64), 0)                  as clicks,
        cast(round(coalesce(safe_cast(json_value(r.payload, '$.metrics.conversions') as float64), 0)) as int64) as installs,
        cast(round(
            coalesce(safe_cast(json_value(r.payload, '$.metrics.allConversions') as float64), 0)
          - coalesce(safe_cast(json_value(r.payload, '$.metrics.conversions') as float64), 0)
        ) as int64)                                                                                 as purchases,
        coalesce(safe_cast(json_value(r.payload, '$.metrics.conversionsValue') as numeric), 0)      as purchase_value_usd,
        r._loaded_at
    from {{ source('bronze_marketing', 'google_ads_ad_report') }} as r
    left join {{ ref('stg_google__customers') }} as cu
        on cu.account_id = r.account_id
    left join {{ ref('stg_google__geo') }} as geo
        on geo.geo_id = regexp_extract(json_value(r.payload, '$.segments.geoTargetCountry'), r'(\d+)$')
)

{{ enrich_ad_report('parsed') }}
