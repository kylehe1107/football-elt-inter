with source as (
    select * from {{ source('raw', 'raw_results') }}
),

renamed as (
    select
        match_id,
        date as match_date,
        home_team,
        away_team,
        home_score,
        away_score,
        tournament,
        city,
        country,
        neutral as is_neutral_venue
    from source
)

select * from renamed
