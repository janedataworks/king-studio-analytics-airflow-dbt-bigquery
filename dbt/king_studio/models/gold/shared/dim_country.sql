-- ISO-2 countries (seed countries). Conformed dimension for both pipelines.
select
    {{ dbt_utils.generate_surrogate_key(['country_code']) }}  as country_key,
    country_code,
    country_name
from {{ ref('countries') }}
