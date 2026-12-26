# Operations & Runbook

> **Notice**: This document describes production-style patterns on synthetic data.

## Local Development (Container-free)
- Run container-free local development commands (ensure clearing `data/{bronze,silver,dlq,wfm_ci.duckdb*}` before regenerating smaller fixtures).

## Docker Stack Startup
- `make env`
- `docker compose up -d --build`

## Backfill & Rerun Commands
- **Backfill Command**: 
  `airflow backfill create --dag-id wfm_daily --from-date 2026-11-01 --to-date 2026-11-30 --max-active-runs 1`
  *(Explicit warning: `--max-active-runs 1` is required to prevent concurrent runs from contending on DuckDB's single-writer file lock).*
- **Single-Day Rerun / Failure Demo**: 
  `airflow tasks test wfm_daily check_bronze_partition 2026-12-01 --conf '{"ds": "2026-12-01"}'`

## Maintenance & Dashboards
- **Freshness Check**: `uv run dbt source freshness --project-dir dbt_wfm --profiles-dir dbt_wfm --target ci`
- **Dashboard Export & Run**: `make export-dashboard` & local Streamlit run (`uv run --extra dashboard streamlit run dashboard/app.py`).
