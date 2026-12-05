-- Google reports country as "geoTargetConstants/<id>": this lookup turns the id into ISO-2
select
    id                                                      as geo_id,
    json_value(payload, '$.geoTargetConstant.countryCode')  as country_code,
    json_value(payload, '$.geoTargetConstant.name')         as country_name
from {{ source('bronze_marketing', 'google_geo_target_constants') }}
