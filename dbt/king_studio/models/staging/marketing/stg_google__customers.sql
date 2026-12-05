select
    id                                                  as account_id,
    json_value(payload, '$.customer.descriptiveName')   as account_name,
    json_value(payload, '$.customer.currencyCode')      as currency,
    json_value(payload, '$.customer.timeZone')          as time_zone,
    _loaded_at
from {{ source('bronze_marketing', 'google_customers') }}
