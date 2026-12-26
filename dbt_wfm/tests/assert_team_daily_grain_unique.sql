select
    local_date,
    site,
    team,
    count(*) as row_count
from {{ ref('fct_team_daily') }}
group by local_date, site, team
having
    count(*) > 1
    or local_date is null
    or site is null
    or team is null
