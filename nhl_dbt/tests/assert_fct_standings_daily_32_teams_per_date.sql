-- Fails if any standings date is missing teams (or has extra ones).
-- The NHL has 32 teams.
select
    standings_date,
    count(*) as teams
from {{ ref('fct_standings_daily') }}
group by standings_date
having count(*) != 32
