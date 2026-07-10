{#
    The source data is one row per match (home_team, away_team, home_score,
    away_score). Almost every team-level question — win %, goal difference,
    home-advantage trends, head-to-head — is much easier to answer from one
    row per team per match instead. This model unpivots each match into two
    rows: one from the home team's perspective, one from the away team's.
#}

with results as (
    select * from {{ ref('stg_results') }}
),

home_perspective as (
    select
        match_id,
        match_date,
        home_team as team,
        away_team as opponent,
        true as is_home,
        home_score as goals_for,
        away_score as goals_against,
        tournament,
        city,
        country,
        is_neutral_venue
    from results
),

away_perspective as (
    select
        match_id,
        match_date,
        away_team as team,
        home_team as opponent,
        false as is_home,
        away_score as goals_for,
        home_score as goals_against,
        tournament,
        city,
        country,
        is_neutral_venue
    from results
),

unioned as (
    select * from home_perspective
    union all
    select * from away_perspective
)

select
    match_id,
    match_date,
    team,
    opponent,
    is_home,
    goals_for,
    goals_against,
    goals_for - goals_against as goal_difference,
    case
        when goals_for > goals_against then 'win'
        when goals_for < goals_against then 'loss'
        else 'draw'
    end as result,
    tournament,
    city,
    country,
    is_neutral_venue
from unioned
