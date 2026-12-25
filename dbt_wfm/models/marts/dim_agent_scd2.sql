-- shortcut: full rebuild is seconds at 2M rows; switch to incremental delete+insert on interval_date past ~50M rows
with deduplicated as (
    select
        agent_id,
        name,
        team,
        site,
        skill,
        updated_at
    from {{ ref('stg_agents_changelog') }}
    qualify row_number() over (
        partition by agent_id, updated_at
        order by name nulls last, team nulls last, site nulls last, skill nulls last
    ) = 1
),

windowed as (
    select
        md5(
            cast(agent_id as varchar)
            || '|'
            || cast(epoch_us(updated_at) as varchar)
        ) as agent_sk,
        agent_id,
        name,
        team,
        site,
        skill,
        updated_at as valid_from,
        lead(updated_at) over (
            partition by agent_id
            order by updated_at
        ) as valid_to
    from deduplicated
)

select
    agent_sk,
    agent_id,
    name,
    team,
    site,
    skill,
    valid_from,
    valid_to,
    valid_to is null as is_current
from windowed
