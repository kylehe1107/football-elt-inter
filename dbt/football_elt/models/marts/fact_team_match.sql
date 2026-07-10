{#
    Grain: one row per team per match (persists int_team_matches as a mart
    table). Powers rankings, home-advantage-by-decade, and the head-to-head
    explorer without re-unpivoting matches in every dashboard query.
#}

with team_matches as (
    select * from {{ ref('int_team_matches') }}
)

select
    match_id,
    match_date,
    cast(floor(extract(year from match_date) / 10) * 10 as int64) as decade,
    team,
    opponent,
    is_home,
    goals_for,
    goals_against,
    goal_difference,
    result,
    tournament,
    to_hex(md5(concat(coalesce(city, ''), '|', coalesce(country, '')))) as venue_key,
    is_neutral_venue
from team_matches
