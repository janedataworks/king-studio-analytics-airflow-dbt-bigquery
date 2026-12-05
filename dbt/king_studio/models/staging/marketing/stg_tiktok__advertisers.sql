select
    id                                          as account_id,
    json_value(payload, '$.advertiser_name')    as account_name,
    _loaded_at
from {{ source('bronze_marketing', 'tiktok_advertisers') }}
