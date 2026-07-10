{#
    Grain: one row per team per shootout (unpivoted inline here rather than
    as its own intermediate model — at 682 source rows it doesn't earn a
    separate layer the way the match-results unpivot does).
#}

with shootouts as (
    select * from {{ ref('stg_shootouts') }}
),

home_perspective as (
    select
        match_id,
        match_date,
        home_team as team,
        away_team as opponent,
        winning_team = home_team as is_winner,
        first_shooter
    from shootouts
),

away_perspective as (
    select
        match_id,
        match_date,
        away_team as team,
        home_team as opponent,
        winning_team = away_team as is_winner,
        first_shooter
    from shootouts
)

select * from home_perspective
union all
select * from away_perspective
