-- Fails if deduplication left more than one row for a team on a date.
select
    standings_date,
    team_abbrev,
    count(*) as rows_per_team
from {{ ref('fct_standings_daily') }}
group by standings_date, team_abbrev
having count(*) > 1
