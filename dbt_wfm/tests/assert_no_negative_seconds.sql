with all_seconds as (
    select
        'fct_interval_performance' as model_name,
        agent_id,
        cast(interval_start as varchar) as grain_key,
        scheduled_seconds,
        in_adherence_seconds,
        worked_seconds,
        offline_seconds,
        total_state_seconds,
        handle_seconds,
        available_seconds
    from {{ ref('fct_interval_performance') }}

    union all

    select
        'fct_agent_adherence' as model_name,
        agent_id,
        cast(interval_date as varchar) as grain_key,
        scheduled_seconds,
        in_adherence_seconds,
        worked_seconds,
        offline_seconds,
        total_state_seconds,
        handle_seconds,
        available_seconds
    from {{ ref('fct_agent_adherence') }}
)

select
    model_name,
    agent_id,
    grain_key,
    scheduled_seconds,
    in_adherence_seconds,
    worked_seconds,
    offline_seconds,
    total_state_seconds,
    handle_seconds,
    available_seconds
from all_seconds
where
    scheduled_seconds is null
    or scheduled_seconds < 0
    or in_adherence_seconds is null
    or in_adherence_seconds < 0
    or worked_seconds is null
    or worked_seconds < 0
    or offline_seconds is null
    or offline_seconds < 0
    or total_state_seconds is null
    or total_state_seconds < 0
    or handle_seconds is null
    or handle_seconds < 0
    or available_seconds is null
    or available_seconds < 0
