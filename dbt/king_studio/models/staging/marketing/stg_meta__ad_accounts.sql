select
    id                                          as account_id,
    json_value(payload, '$.name')               as account_name,
    json_value(payload, '$.currency')           as currency,
    json_value(payload, '$.timezone_name')      as time_zone,
    _loaded_at
from {{ source('bronze_marketing', 'meta_ad_accounts') }}
