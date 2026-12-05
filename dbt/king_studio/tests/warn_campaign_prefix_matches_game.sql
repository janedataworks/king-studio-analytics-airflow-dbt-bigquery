-- The game code at the start of the campaign name (CCS_FB_...) should match the game of the
-- ad account. A mismatch means a campaign is booked on the wrong account: warn, don't stop.
{{ config(severity='warn', tags=['marketing']) }}

select platform, account_id, game_code, campaign_name
from (
    select platform, account_id, game_code, campaign_name from {{ ref('stg_meta__ad_insights') }}
    union distinct
    select platform, account_id, game_code, campaign_name from {{ ref('stg_tiktok__ad_report') }}
    union distinct
    select platform, account_id, game_code, campaign_name from {{ ref('stg_google__ad_report') }}
)
where split(campaign_name, '_')[safe_offset(0)] != game_code
