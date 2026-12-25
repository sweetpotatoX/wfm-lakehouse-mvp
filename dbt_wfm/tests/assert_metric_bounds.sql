with all_metrics as (
    select
        'fct_interval_performance' as model_name,
        agent_id,
        cast(interval_start as varchar) as grain_key,
        false as is_daily_rollup,
        scheduled_seconds,
        in_adherence_seconds,
        worked_seconds,
        handle_seconds,
        available_seconds,
        adherence_pct,
        conformance_pct,
        occupancy_pct
    from {{ ref('fct_interval_performance') }}

    union all

    select
        'fct_agent_adherence' as model_name,
        agent_id,
        cast(interval_date as varchar) as grain_key,
        true as is_daily_rollup,
        scheduled_seconds,
        in_adherence_seconds,
        worked_seconds,
        handle_seconds,
        available_seconds,
        adherence_pct,
        conformance_pct,
        occupancy_pct
    from {{ ref('fct_agent_adherence') }}
)

select
    model_name,
    agent_id,
    grain_key,
    scheduled_seconds,
    in_adherence_seconds,
    worked_seconds,
    handle_seconds,
    available_seconds,
    adherence_pct,
    conformance_pct,
    occupancy_pct
from all_metrics
where
    (adherence_pct is not null and (adherence_pct < 0 or adherence_pct > 100))
    or (occupancy_pct is not null and (occupancy_pct < 0 or occupancy_pct > 100))
    or (conformance_pct is not null and conformance_pct < 0)
    or (scheduled_seconds = 0 and adherence_pct is not null)
    or (scheduled_seconds = 0 and conformance_pct is not null)
    or ((handle_seconds + available_seconds) = 0 and occupancy_pct is not null)
    or (scheduled_seconds > 0 and adherence_pct is null)
    or (scheduled_seconds > 0 and conformance_pct is null)
    or ((handle_seconds + available_seconds) > 0 and occupancy_pct is null)
    or (
        is_daily_rollup
        and (
            adherence_pct is distinct from round(
                100.0 * in_adherence_seconds / nullif(scheduled_seconds, 0),
                4
            )
            or conformance_pct is distinct from round(
                100.0 * worked_seconds / nullif(scheduled_seconds, 0),
                4
            )
            or occupancy_pct is distinct from round(
                100.0 * handle_seconds / nullif(handle_seconds + available_seconds, 0),
                4
            )
        )
    )
