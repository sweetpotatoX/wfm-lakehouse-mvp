select
    agent_id,
    interval_date,
    count(*) as row_count
from {{ ref('fct_agent_adherence') }}
group by agent_id, interval_date
having
    count(*) > 1
    or agent_id is null
    or interval_date is null
