-- shortcut: full rebuild is seconds at 2M rows; switch to incremental delete+insert on interval_date past ~50M rows
{% set silver_root = var('silver_root', 's3://silver' if target.name == 'dev' else './data/silver') %}

select
    cast(agent_id as bigint) as agent_id,
    cast(interval_start as timestamptz) as interval_start,
    cast(interval_date as date) as interval_date,
    cast(activity as varchar) as activity,
    cast(seconds as bigint) as seconds
from read_parquet('{{ silver_root }}/schedule_intervals/*/*.parquet', hive_partitioning = true)
