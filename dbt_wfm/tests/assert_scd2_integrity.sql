with all_agents as (
    select distinct agent_id
    from {{ ref('stg_agents_changelog') }}

    union

    select distinct agent_id
    from {{ ref('dim_agent_scd2') }}
),

numbered_scd2 as (
    select
        agent_id,
        valid_from,
        valid_to,
        is_current,
        row_number() over (
            partition by agent_id
            order by valid_from, valid_to nulls last
        ) as rn
    from {{ ref('dim_agent_scd2') }}
),

current_flag_count_violations as (
    select
        'current_flag_count_mismatch' as violation_type,
        a.agent_id,
        cast(coalesce(count_if(d.is_current), 0) as varchar) as violation_detail
    from all_agents as a
    left join {{ ref('dim_agent_scd2') }} as d
        on a.agent_id is not distinct from d.agent_id
    group by a.agent_id
    having coalesce(count_if(d.is_current), 0) != 1
),

is_current_null_mismatch_violations as (
    select
        'is_current_valid_to_mismatch' as violation_type,
        agent_id,
        concat(
            'is_current=', coalesce(cast(is_current as varchar), 'NULL'),
            ', valid_to=', coalesce(cast(valid_to as varchar), 'NULL')
        ) as violation_detail
    from {{ ref('dim_agent_scd2') }}
    where is_current is distinct from (valid_to is null)
),

invalid_validity_range_violations as (
    select
        'invalid_validity_range' as violation_type,
        agent_id,
        concat(
            'valid_from=', coalesce(cast(valid_from as varchar), 'NULL'),
            ', valid_to=', coalesce(cast(valid_to as varchar), 'NULL')
        ) as violation_detail
    from {{ ref('dim_agent_scd2') }}
    where
        valid_from is null
        or (valid_to is not null and valid_from >= valid_to)
),

overlapping_interval_violations as (
    select
        'overlapping_validity_intervals' as violation_type,
        a.agent_id,
        concat(
            '[', cast(a.valid_from as varchar), ', ', coalesce(cast(a.valid_to as varchar), 'inf'), ') overlaps ',
            '[', cast(b.valid_from as varchar), ', ', coalesce(cast(b.valid_to as varchar), 'inf'), ')'
        ) as violation_detail
    from numbered_scd2 as a
    inner join numbered_scd2 as b
        on
            a.agent_id = b.agent_id
            and a.rn < b.rn
    where
        (b.valid_to is null or a.valid_from < b.valid_to)
        and (a.valid_to is null or b.valid_from < a.valid_to)
)

select
    violation_type,
    agent_id,
    violation_detail
from current_flag_count_violations

union all

select
    violation_type,
    agent_id,
    violation_detail
from is_current_null_mismatch_violations

union all

select
    violation_type,
    agent_id,
    violation_detail
from invalid_validity_range_violations

union all

select
    violation_type,
    agent_id,
    violation_detail
from overlapping_interval_violations
