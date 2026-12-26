with team_totals as (
    select
        local_date,
        site,
        team,
        cast(sum(scheduled_seconds) as bigint) as scheduled_seconds,
        cast(sum(in_adherence_seconds) as bigint) as in_adherence_seconds,
        cast(sum(worked_seconds) as bigint) as worked_seconds,
        cast(sum(handle_seconds) as bigint) as handle_seconds,
        cast(sum(available_seconds) as bigint) as available_seconds,
        cast(sum(total_state_seconds) as bigint) as total_state_seconds,
        cast(count(*) as bigint) as agent_days,
        cast(
            count(*) filter (where scheduled_seconds > 0 and worked_seconds = 0)
            as bigint
        ) as absent_agent_days,
        cast(
            coalesce(
                sum(scheduled_seconds) filter (where scheduled_seconds > 0 and worked_seconds = 0),
                0
            )
            as bigint
        ) as absent_scheduled_seconds
    from {{ ref('fct_agent_adherence') }}
    group by local_date, site, team
)

select
    local_date,
    site,
    team,
    scheduled_seconds,
    in_adherence_seconds,
    worked_seconds,
    handle_seconds,
    available_seconds,
    total_state_seconds,
    agent_days,
    absent_agent_days,
    absent_scheduled_seconds,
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
    ) as occupancy_pct,
    round(
        100.0 * absent_scheduled_seconds / nullif(scheduled_seconds, 0),
        4
    ) as absence_shrinkage_pct
from team_totals
