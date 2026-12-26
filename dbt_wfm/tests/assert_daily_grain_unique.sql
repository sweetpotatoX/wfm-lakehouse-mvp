select
    agent_id,
    local_date,
    count(*) as row_count
from {{ ref('fct_agent_adherence') }}
group by agent_id, local_date
having
    count(*) > 1
    or agent_id is null
    or local_date is null
