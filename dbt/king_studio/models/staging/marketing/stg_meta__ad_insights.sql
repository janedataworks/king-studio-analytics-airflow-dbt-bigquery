-- Meta ad x country x day. All numbers arrive as strings; installs / purchases / revenue are
-- picked from the actions arrays (fb_mobile_purchase only: omni_purchase is a roll-up of it).
with parsed as (
    select
        report_date,
        'Meta'                                                      as platform,
        account_id,
        json_value(payload, '$.account_name')                       as account_name,
        json_value(payload, '$.campaign_id')                        as campaign_id,
        json_value(payload, '$.campaign_name')                      as campaign_name,
        json_value(payload, '$.adset_id')                           as adgroup_id,
        json_value(payload, '$.adset_name')                         as adgroup_name,
        json_value(payload, '$.ad_id')                              as ad_id,
        json_value(payload, '$.ad_name')                            as ad_name,
        json_value(payload, '$.country')                            as country_code,
        coalesce(safe_cast(json_value(payload, '$.spend') as numeric), 0)       as spend_usd,
        coalesce(safe_cast(json_value(payload, '$.impressions') as int64), 0)   as impressions,
        coalesce(safe_cast(json_value(payload, '$.clicks') as int64), 0)        as clicks,
        cast({{ meta_action('$.actions', 'mobile_app_install') }} as int64)                  as installs,
        cast({{ meta_action('$.actions', 'app_custom_event.fb_mobile_purchase') }} as int64) as purchases,
        {{ meta_action('$.action_values', 'app_custom_event.fb_mobile_purchase') }}          as purchase_value_usd,
        _loaded_at
    from {{ source('bronze_marketing', 'meta_ad_insights') }}
)

{{ enrich_ad_report('parsed') }}
