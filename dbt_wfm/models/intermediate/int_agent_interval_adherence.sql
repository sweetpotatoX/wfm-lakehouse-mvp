-- shortcut: full rebuild is seconds at 2M rows; switch to incremental delete+insert on interval_date past ~50M rows
with state_pivoted as (
    select
        agent_id,
        interval_start,
        interval_date,
        cast(coalesce(sum(case when state = 'Available' then seconds else 0 end), 0) as bigint) as available_seconds,
        cast(coalesce(sum(case when state = 'On-Call' then seconds else 0 end), 0) as bigint) as on_call_seconds,
        cast(coalesce(sum(case when state = 'ACW' then seconds else 0 end), 0) as bigint) as acw_seconds,
        cast(coalesce(sum(case when state = 'Break' then seconds else 0 end), 0) as bigint) as break_seconds,
        cast(coalesce(sum(case when state = 'Lunch' then seconds else 0 end), 0) as bigint) as lunch_seconds,
        cast(coalesce(sum(case when state = 'Training' then seconds else 0 end), 0) as bigint) as training_seconds,
        cast(coalesce(sum(case when state = 'Offline' then seconds else 0 end), 0) as bigint) as offline_seconds
    from {{ ref('stg_agent_state_intervals') }}
    group by agent_id, interval_start, interval_date
),

schedule_agg as (
    select
        agent_id,
        interval_start,
        min(interval_date) as interval_date,
        coalesce(
            max_by(
                activity,
                case when activity = 'Off' then -1 else seconds end
            ),
            'Off'
        ) as activity,
        cast(
            coalesce(sum(case when activity = 'Off' then 0 else seconds end), 0)
            as bigint
        ) as seconds
    from {{ ref('stg_schedule_intervals') }}
    group by agent_id, interval_start
),

joined as (
    select
        coalesce(st.agent_id, sc.agent_id) as agent_id,
        coalesce(st.interval_start, sc.interval_start) as interval_start,
        coalesce(st.interval_date, sc.interval_date) as interval_date,
        coalesce(sc.activity, 'Off') as scheduled_activity,
        case
            when coalesce(sc.activity, 'Off') = 'Off' then cast(0 as bigint)
            else cast(coalesce(sc.seconds, 0) as bigint)
        end as scheduled_seconds,
        cast(coalesce(st.available_seconds, 0) as bigint) as available_seconds,
        cast(coalesce(st.on_call_seconds, 0) as bigint) as on_call_seconds,
        cast(coalesce(st.acw_seconds, 0) as bigint) as acw_seconds,
        cast(coalesce(st.break_seconds, 0) as bigint) as break_seconds,
        cast(coalesce(st.lunch_seconds, 0) as bigint) as lunch_seconds,
        cast(coalesce(st.training_seconds, 0) as bigint) as training_seconds,
        cast(coalesce(st.offline_seconds, 0) as bigint) as offline_seconds
    from state_pivoted as st
    full outer join schedule_agg as sc
        on
            st.agent_id = sc.agent_id
            and st.interval_start = sc.interval_start
)

select
    agent_id,
    interval_start,
    interval_date,
    scheduled_activity,
    scheduled_seconds,
    case
        when scheduled_activity = 'Open'
            then least(scheduled_seconds, available_seconds + on_call_seconds + acw_seconds)
        when scheduled_activity = 'Break'
            then least(scheduled_seconds, break_seconds)
        when scheduled_activity = 'Lunch'
            then least(scheduled_seconds, lunch_seconds)
        when scheduled_activity = 'Training'
            then least(scheduled_seconds, training_seconds)
        else cast(0 as bigint)
    end as in_adherence_seconds,
    available_seconds,
    on_call_seconds,
    acw_seconds,
    break_seconds,
    lunch_seconds,
    training_seconds,
    offline_seconds,
    available_seconds
    + on_call_seconds
    + acw_seconds
    + break_seconds
    + lunch_seconds
    + training_seconds as worked_seconds,
    available_seconds
    + on_call_seconds
    + acw_seconds
    + break_seconds
    + lunch_seconds
    + training_seconds
    + offline_seconds as total_state_seconds,
    on_call_seconds + acw_seconds as handle_seconds
from joined
