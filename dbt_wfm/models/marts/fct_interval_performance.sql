-- shortcut: full rebuild is seconds at 2M rows; switch to incremental delete+insert on interval_date past ~50M rows
with first_ver as (
    select
        agent_id,
        min_by(agent_sk, valid_from) as agent_sk
    from {{ ref('dim_agent_scd2') }}
    group by agent_id
)

select
    coalesce(d.agent_sk, first_ver.agent_sk) as agent_sk,
    i.agent_id,
    i.interval_start,
    i.interval_date,
    i.scheduled_activity,
    i.scheduled_seconds,
    i.in_adherence_seconds,
    i.available_seconds,
    i.on_call_seconds,
    i.acw_seconds,
    i.break_seconds,
    i.lunch_seconds,
    i.training_seconds,
    i.offline_seconds,
    i.worked_seconds,
    i.total_state_seconds,
    i.handle_seconds,
    round(
        100.0 * i.in_adherence_seconds / nullif(i.scheduled_seconds, 0),
        4
    ) as adherence_pct,
    round(
        100.0 * i.worked_seconds / nullif(i.scheduled_seconds, 0),
        4
    ) as conformance_pct,
    round(
        100.0 * i.handle_seconds / nullif(i.handle_seconds + i.available_seconds, 0),
        4
    ) as occupancy_pct
from {{ ref('int_agent_interval_adherence') }} as i
left join {{ ref('dim_agent_scd2') }} as d
    on
        i.agent_id = d.agent_id
        and i.interval_start >= d.valid_from
        and (d.valid_to is null or i.interval_start < d.valid_to)
left join first_ver
    on i.agent_id = first_ver.agent_id
