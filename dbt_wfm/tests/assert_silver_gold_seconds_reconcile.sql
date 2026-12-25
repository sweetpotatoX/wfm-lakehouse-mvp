with silver_by_date as (
    select
        interval_date,
        coalesce(sum(seconds), 0) as silver_seconds
    from {{ ref('stg_agent_state_intervals') }}
    group by interval_date
),

interval_gold_by_date as (
    select
        interval_date,
        coalesce(sum(total_state_seconds), 0) as interval_gold_seconds
    from {{ ref('fct_interval_performance') }}
    group by interval_date
),

daily_gold_by_date as (
    select
        interval_date,
        coalesce(sum(total_state_seconds), 0) as daily_gold_seconds
    from {{ ref('fct_agent_adherence') }}
    group by interval_date
),

all_dates as (
    select interval_date from silver_by_date
    union
    select interval_date from interval_gold_by_date
    union
    select interval_date from daily_gold_by_date
),

per_date_reconcile as (
    select
        'per_date' as check_scope,
        cast(ad.interval_date as varchar) as interval_date_key,
        coalesce(s.silver_seconds, 0) as silver_seconds,
        coalesce(i.interval_gold_seconds, 0) as interval_gold_seconds,
        coalesce(d.daily_gold_seconds, 0) as daily_gold_seconds
    from all_dates as ad
    left join silver_by_date as s
        on ad.interval_date is not distinct from s.interval_date
    left join interval_gold_by_date as i
        on ad.interval_date is not distinct from i.interval_date
    left join daily_gold_by_date as d
        on ad.interval_date is not distinct from d.interval_date
),

global_reconcile as (
    select
        'global' as check_scope,
        'ALL' as interval_date_key,
        (
            select coalesce(sum(seconds), 0)
            from {{ ref('stg_agent_state_intervals') }}
        ) as silver_seconds,
        (
            select coalesce(sum(total_state_seconds), 0)
            from {{ ref('fct_interval_performance') }}
        ) as interval_gold_seconds,
        (
            select coalesce(sum(total_state_seconds), 0)
            from {{ ref('fct_agent_adherence') }}
        ) as daily_gold_seconds
),

combined as (
    select
        check_scope,
        interval_date_key,
        silver_seconds,
        interval_gold_seconds,
        daily_gold_seconds
    from global_reconcile

    union all

    select
        check_scope,
        interval_date_key,
        silver_seconds,
        interval_gold_seconds,
        daily_gold_seconds
    from per_date_reconcile
)

select
    check_scope,
    interval_date_key,
    silver_seconds,
    interval_gold_seconds,
    daily_gold_seconds
from combined
where
    silver_seconds != interval_gold_seconds
    or silver_seconds != daily_gold_seconds
