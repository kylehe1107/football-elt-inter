with source as (
    select * from {{ source('raw', 'raw_shootouts') }}
),

renamed as (
    select
        match_id,
        date as match_date,
        home_team,
        away_team,
        winner as winning_team,
        first_shooter
    from source
    -- the 2011 Saare County vs Åland Islands shootout has no matching row
    -- in results.csv (a known gap in the upstream Kaggle dataset), so it
    -- can never carry a match_id — drop it here rather than downstream.
    where match_id is not null
)

select * from renamed
