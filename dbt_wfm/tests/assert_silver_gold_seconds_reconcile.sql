with silver_by_utc_date as (
    select
        interval_date,
        coalesce(sum(seconds), 0) as silver_seconds
    from {{ ref('stg_agent_state_intervals') }}
    group by interval_date
),

interval_gold_by_utc_date as (
    select
        interval_date,
        coalesce(sum(total_state_seconds), 0) as interval_gold_seconds
    from {{ ref('fct_interval_performance') }}
    group by interval_date
),

all_utc_dates as (
    select interval_date from silver_by_utc_date
    union
    select interval_date from interval_gold_by_utc_date
),

per_utc_date_reconcile as (
    select
        'per_utc_date' as check_scope,
        cast(ad.interval_date as varchar) as date_key,
        coalesce(s.silver_seconds, 0) as lhs_seconds,
        coalesce(i.interval_gold_seconds, 0) as rhs_seconds
    from all_utc_dates as ad
    left join silver_by_utc_date as s
        on ad.interval_date is not distinct from s.interval_date
    left join interval_gold_by_utc_date as i
        on ad.interval_date is not distinct from i.interval_date
),

interval_gold_by_local_date as (
    select
        local_date,
        coalesce(sum(total_state_seconds), 0) as interval_gold_seconds
    from {{ ref('fct_interval_performance') }}
    group by local_date
),

daily_gold_by_local_date as (
    select
        local_date,
        coalesce(sum(total_state_seconds), 0) as daily_gold_seconds
    from {{ ref('fct_agent_adherence') }}
    group by local_date
),

team_gold_by_local_date as (
    select
        local_date,
        coalesce(sum(total_state_seconds), 0) as team_gold_seconds
    from {{ ref('fct_team_daily') }}
    group by local_date
),

all_local_dates as (
    select local_date from interval_gold_by_local_date
    union
    select local_date from daily_gold_by_local_date
    union
    select local_date from team_gold_by_local_date
),

per_local_date_daily_reconcile as (
    select
        'per_local_date_agent' as check_scope,
        cast(ad.local_date as varchar) as date_key,
        coalesce(i.interval_gold_seconds, 0) as lhs_seconds,
        coalesce(d.daily_gold_seconds, 0) as rhs_seconds
    from all_local_dates as ad
    left join interval_gold_by_local_date as i
        on ad.local_date is not distinct from i.local_date
    left join daily_gold_by_local_date as d
        on ad.local_date is not distinct from d.local_date
),

per_local_date_team_reconcile as (
    select
        'per_local_date_team' as check_scope,
        cast(ad.local_date as varchar) as date_key,
        coalesce(i.interval_gold_seconds, 0) as lhs_seconds,
        coalesce(t.team_gold_seconds, 0) as rhs_seconds
    from all_local_dates as ad
    left join interval_gold_by_local_date as i
        on ad.local_date is not distinct from i.local_date
    left join team_gold_by_local_date as t
        on ad.local_date is not distinct from t.local_date
),

global_totals as (
    select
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
        ) as daily_gold_seconds,
        (
            select coalesce(sum(total_state_seconds), 0)
            from {{ ref('fct_team_daily') }}
        ) as team_gold_seconds
),

global_reconcile as (
    select
        'global_silver_interval' as check_scope,
        'ALL' as date_key,
        silver_seconds as lhs_seconds,
        interval_gold_seconds as rhs_seconds
    from global_totals

    union all

    select
        'global_silver_agent_daily' as check_scope,
        'ALL' as date_key,
        silver_seconds as lhs_seconds,
        daily_gold_seconds as rhs_seconds
    from global_totals

    union all

    select
        'global_silver_team_daily' as check_scope,
        'ALL' as date_key,
        silver_seconds as lhs_seconds,
        team_gold_seconds as rhs_seconds
    from global_totals
),

combined as (
    select
        check_scope,
        date_key,
        lhs_seconds,
        rhs_seconds
    from global_reconcile

    union all

    select
        check_scope,
        date_key,
        lhs_seconds,
        rhs_seconds
    from per_utc_date_reconcile

    union all

    select
        check_scope,
        date_key,
        lhs_seconds,
        rhs_seconds
    from per_local_date_daily_reconcile

    union all

    select
        check_scope,
        date_key,
        lhs_seconds,
        rhs_seconds
    from per_local_date_team_reconcile
)

select
    check_scope,
    date_key,
    lhs_seconds,
    rhs_seconds
from combined
where lhs_seconds != rhs_seconds
