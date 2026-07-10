{#
    Team names are a stable, low-cardinality natural key here — adding a
    surrogate integer key would just add a join hop with no real benefit,
    so team_name is the primary key of this dimension.
#}

with teams as (
    select distinct team as team_name
    from {{ ref('int_team_matches') }}
)

select team_name
from teams
