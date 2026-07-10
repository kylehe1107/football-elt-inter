with source as (
    select * from {{ source('raw', 'raw_goalscorers') }}
),

renamed as (
    select
        match_id,
        date as match_date,
        team as scoring_team,
        scorer,
        minute,
        own_goal as is_own_goal,
        penalty as is_penalty
    from source
    where match_id is not null
)

select * from renamed
