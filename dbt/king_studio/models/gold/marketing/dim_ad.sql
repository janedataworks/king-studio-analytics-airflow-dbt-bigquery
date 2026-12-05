-- One row per ad (creative): platform + ad_id, attributes from its most recent report day.
-- Ad names follow {FORMAT}_{Concept}_v{N}, e.g. VID_FailCompilation_v2.
select
    {{ dbt_utils.generate_surrogate_key(['platform', 'ad_id']) }}  as ad_key,
    platform,
    ad_id,
    ad_name,
    case split(ad_name, '_')[safe_offset(0)]
        when 'VID' then 'Video'
        when 'IMG' then 'Image'
        when 'PLAY' then 'Playable'
    end                                                                         as creative_format,
    -- FailCompilation -> Fail Compilation, Gameplay30s -> Gameplay 30s
    regexp_replace(split(ad_name, '_')[safe_offset(1)], r'([a-z])([A-Z0-9])', r'\1 \2') as creative_concept,
    split(ad_name, '_')[safe_offset(2)]                                         as creative_version,
    adgroup_id,
    adgroup_name,
    campaign_id
from {{ ref('ad_performance') }}
qualify row_number() over (partition by platform, ad_id order by report_date desc) = 1
