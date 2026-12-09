-- Fails if any team appears more than once in the same standings pull.
select
    source_file,
    team_abbrev,
    count(*) as rows_per_team
from {{ ref('stg_standings') }}
group by source_file, team_abbrev
having count(*) > 1
