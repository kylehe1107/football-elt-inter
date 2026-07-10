{#
    Grain: one row per match. This is the natural grain for match-level
    questions (goals-per-match trends, World Cup vs Friendly intensity,
    biggest blowouts). Team-level questions belong in fact_team_match instead.
#}

with results as (
    select * from {{ ref('stg_results') }}
),

shootouts as (
    select match_id, winning_team from {{ ref('stg_shootouts') }}
),

joined as (
    select
        r.match_id,
        r.match_date,
        cast(floor(extract(year from r.match_date) / 10) * 10 as int64) as decade,
        r.home_team,
        r.away_team,
        r.home_score,
        r.away_score,
        r.home_score + r.away_score as total_goals,
        abs(r.home_score - r.away_score) as goal_difference,
        case
            when r.home_score > r.away_score then 'home_win'
            when r.home_score < r.away_score then 'away_win'
            else 'draw'
        end as result_type,
        r.tournament,
        to_hex(md5(concat(coalesce(r.city, ''), '|', coalesce(r.country, '')))) as venue_key,
        r.is_neutral_venue,
        s.match_id is not null as had_shootout,
        s.winning_team as shootout_winner
    from results r
    left join shootouts s on r.match_id = s.match_id
)

select * from joined
