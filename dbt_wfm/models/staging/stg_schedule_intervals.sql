select
    cast(agent_id as bigint) as agent_id,
    cast(interval_start as timestamptz) as interval_start,
    cast(interval_date as date) as interval_date,
    cast(activity as varchar) as activity,
    cast(seconds as bigint) as seconds
from {{ source('silver', 'schedule_intervals') }}
