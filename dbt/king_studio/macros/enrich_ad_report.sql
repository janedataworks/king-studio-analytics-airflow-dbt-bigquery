{#
  Final select shared by the three ad report staging models.
  Input CTE: report_date, platform, account_id, account_name, campaign/adgroup/ad id+name,
             country_code, the 6 metrics, _loaded_at.
  Adds: game_code (seed game_accounts), country_name (seed countries) and the parts of the
  campaign name {GAME}_{FB|TT|GG}_{OS}_{GEO}_{OBJECTIVE}_{YYYYMM}.
#}
{% macro enrich_ad_report(cte) %}
select
    p.report_date,
    p.platform,
    g.game_code,
    p.account_id,
    p.account_name,
    p.campaign_id,
    p.campaign_name,
    case split(p.campaign_name, '_')[safe_offset(2)]
        when 'AND' then 'Android'
        when 'IOS' then 'iOS'
    end                                                             as campaign_os,
    split(p.campaign_name, '_')[safe_offset(3)]                     as campaign_geo,        -- T1, SEA, LATAM, EA
    initcap(split(p.campaign_name, '_')[safe_offset(4)])            as campaign_objective,  -- Install, Value
    safe.parse_date('%Y%m', split(p.campaign_name, '_')[safe_offset(5)]) as campaign_launch_month,
    p.adgroup_id,
    p.adgroup_name,
    p.ad_id,
    p.ad_name,
    p.country_code,
    c.country_name,
    p.spend_usd,
    p.impressions,
    p.clicks,
    p.installs,
    p.purchases,
    p.purchase_value_usd,
    p._loaded_at
from {{ cte }} as p
left join {{ ref('game_accounts') }} as g
    on g.platform = p.platform and g.account_id = p.account_id
left join {{ ref('countries') }} as c
    on c.country_code = p.country_code
{% endmacro %}
