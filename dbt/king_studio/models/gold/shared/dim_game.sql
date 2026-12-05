-- The 10 games (seed games). Conformed dimension: used by the Marketing and the Product star.
select
    {{ dbt_utils.generate_surrogate_key(['game_code']) }}  as game_key,
    game_code,
    game_name,
    os,
    store_app_id
from {{ ref('games') }}
