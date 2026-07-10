{#
    The source has 200+ ad hoc tournament names (regional cups, one-off
    friendlies tournaments, defunct competitions). Rather than hand-maintain
    a lookup table for the long tail, tournament_category buckets them with
    pattern-matching rules — enough resolution for "World Cup vs Friendlies"
    style comparisons without chasing every obscure cup.
#}

with tournaments as (
    select distinct tournament as tournament_name
    from {{ ref('stg_results') }}
)

select
    tournament_name,
    case
        when tournament_name = 'FIFA World Cup' then 'World Cup'
        when tournament_name like '%World Cup qualification%' then 'World Cup Qualifier'
        when tournament_name = 'Friendly' then 'Friendly'
        when tournament_name like '%qualification%' then 'Other Qualifier'
        else 'Cup / Championship'
    end as tournament_category
from tournaments
