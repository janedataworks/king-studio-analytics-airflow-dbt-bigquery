-- The 3 ads platforms.
select distinct
    {{ dbt_utils.generate_surrogate_key(['platform']) }}  as platform_key,
    platform                                              as platform_name,
    case platform
        when 'Meta' then 'FB'
        when 'TikTok' then 'TT'
        when 'Google Ads' then 'GG'
    end                                                   as platform_code   -- code used in campaign names
from {{ ref('ad_performance') }}
