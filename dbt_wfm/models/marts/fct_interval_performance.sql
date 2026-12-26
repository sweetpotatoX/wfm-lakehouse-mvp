-- shortcut: full rebuild is seconds at 2M rows; switch to incremental delete+insert on interval_date past ~50M rows
with first_ver as (
    select
        agent_id,
        min_by(agent_sk, valid_from) as agent_sk,
        min_by(site, valid_from) as site,
        min_by(team, valid_from) as team
    from {{ ref('dim_agent_scd2') }}
    group by agent_id
),

enriched as (
    select
        coalesce(d.agent_sk, first_ver.agent_sk) as agent_sk,
        coalesce(d.site, first_ver.site) as site,
        coalesce(d.team, first_ver.team) as team,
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
        i.handle_seconds
    from {{ ref('int_agent_interval_adherence') }} as i
    left join {{ ref('dim_agent_scd2') }} as d
        on
            i.agent_id = d.agent_id
            and i.interval_start >= d.valid_from
            and (d.valid_to is null or i.interval_start < d.valid_to)
    left join first_ver
        on i.agent_id = first_ver.agent_id
)

select
    e.agent_sk,
    e.agent_id,
    e.site,
    e.team,
    e.interval_start,
    e.interval_date,
    timezone(s.timezone, e.interval_start) as local_interval_start,
    cast(timezone(s.timezone, e.interval_start) as date) as local_date,
    e.scheduled_activity,
    e.scheduled_seconds,
    e.in_adherence_seconds,
    e.available_seconds,
    e.on_call_seconds,
    e.acw_seconds,
    e.break_seconds,
    e.lunch_seconds,
    e.training_seconds,
    e.offline_seconds,
    e.worked_seconds,
    e.total_state_seconds,
    e.handle_seconds,
    round(
        100.0 * e.in_adherence_seconds / nullif(e.scheduled_seconds, 0),
        4
    ) as adherence_pct,
    round(
        100.0 * e.worked_seconds / nullif(e.scheduled_seconds, 0),
        4
    ) as conformance_pct,
    round(
        100.0 * e.handle_seconds / nullif(e.handle_seconds + e.available_seconds, 0),
        4
    ) as occupancy_pct
from enriched as e
left join {{ ref('sites') }} as s
    on e.site = s.site
