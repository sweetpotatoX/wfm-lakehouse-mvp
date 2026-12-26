select
    cast(agent_id as bigint) as agent_id,
    cast(name as varchar) as name,
    cast(team as varchar) as team,
    cast(site as varchar) as site,
    cast(skill as varchar) as skill,
    cast(updated_at as timestamptz) as updated_at
from {{ source('bronze', 'agents_changelog') }}
