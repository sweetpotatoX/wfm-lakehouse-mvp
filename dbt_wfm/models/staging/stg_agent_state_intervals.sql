-- shortcut: full rebuild is seconds at 2M rows; switch to incremental delete+insert on interval_date past ~50M rows
select
    cast(agent_id as bigint) as agent_id,
    cast(interval_start as timestamptz) as interval_start,
    cast(interval_date as date) as interval_date,
    cast(state as varchar) as state,
    cast(seconds as bigint) as seconds,
    cast(is_inferred_end as boolean) as is_inferred_end,
    cast(event_id as varchar) as event_id
from {{ source('silver', 'agent_state_intervals') }}
