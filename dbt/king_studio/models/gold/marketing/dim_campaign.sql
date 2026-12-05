-- One row per campaign (platform + campaign_id), attributes from its most recent report day.
select
    {{ dbt_utils.generate_surrogate_key(['platform', 'campaign_id']) }}  as campaign_key,
    platform,
    campaign_id,
    campaign_name,
    game_code,
    account_id,
    account_name,
    campaign_os,
    campaign_geo,
    campaign_objective,
    campaign_launch_month
from {{ ref('ad_performance') }}
qualify row_number() over (partition by platform, campaign_id order by report_date desc) = 1
