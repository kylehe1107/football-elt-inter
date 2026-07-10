with venues as (
    select distinct
        city,
        country
    from {{ ref('stg_results') }}
)

select
    to_hex(md5(concat(coalesce(city, ''), '|', coalesce(country, '')))) as venue_key,
    city,
    country
from venues
