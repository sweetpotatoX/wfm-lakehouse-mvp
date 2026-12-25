with interval_checks as (
    select
        agent_id,
        interval_start,
        scheduled_seconds,
        in_adherence_seconds,
        worked_seconds,
        offline_seconds,
        total_state_seconds,
        count(*) over (
            partition by agent_id, interval_start
        ) as grain_row_count
    from {{ ref('fct_interval_performance') }}
)

select
    agent_id,
    interval_start,
    scheduled_seconds,
    in_adherence_seconds,
    worked_seconds,
    offline_seconds,
    total_state_seconds,
    grain_row_count
from interval_checks
where
    total_state_seconds > 900
    or scheduled_seconds > 900
    or in_adherence_seconds > scheduled_seconds
    or (worked_seconds + offline_seconds) is distinct from total_state_seconds
    or grain_row_count > 1
    or agent_id is null
    or interval_start is null
