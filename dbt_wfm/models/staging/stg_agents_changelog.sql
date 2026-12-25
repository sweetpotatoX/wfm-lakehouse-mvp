-- shortcut: full rebuild is seconds at 2M rows; switch to incremental delete+insert on interval_date past ~50M rows
{% set bronze_root = var('bronze_root', 's3://bronze' if target.name == 'dev' else './data/bronze') %}

select
    cast(agent_id as bigint) as agent_id,
    cast(name as varchar) as name,
    cast(team as varchar) as team,
    cast(site as varchar) as site,
    cast(skill as varchar) as skill,
    cast(updated_at as timestamptz) as updated_at
from read_parquet('{{ bronze_root }}/agents/agents_changelog.parquet')
