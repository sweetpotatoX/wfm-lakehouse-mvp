-- shortcut: full rebuild is seconds at 2M rows; switch to incremental delete+insert on interval_date past ~50M rows
with daily_totals as (
    select
        agent_id,
        local_date,
        max_by(agent_sk, interval_start) as agent_sk,
        max_by(site, interval_start) as site,
        max_by(team, interval_start) as team,
        cast(sum(scheduled_seconds) as bigint) as scheduled_seconds,
        cast(sum(in_adherence_seconds) as bigint) as in_adherence_seconds,
        cast(sum(worked_seconds) as bigint) as worked_seconds,
        cast(sum(offline_seconds) as bigint) as offline_seconds,
        cast(sum(total_state_seconds) as bigint) as total_state_seconds,
        cast(sum(handle_seconds) as bigint) as handle_seconds,
        cast(sum(available_seconds) as bigint) as available_seconds
    from {{ ref('fct_interval_performance') }}
    group by agent_id, local_date
)

select
    agent_sk,
    agent_id,
    local_date,
    site,
    team,
    scheduled_seconds,
    in_adherence_seconds,
    worked_seconds,
    offline_seconds,
    total_state_seconds,
    handle_seconds,
    available_seconds,
    round(
        100.0 * in_adherence_seconds / nullif(scheduled_seconds, 0),
        4
    ) as adherence_pct,
    round(
        100.0 * worked_seconds / nullif(scheduled_seconds, 0),
        4
    ) as conformance_pct,
    round(
        100.0 * handle_seconds / nullif(handle_seconds + available_seconds, 0),
        4
    ) as occupancy_pct
from daily_totals
