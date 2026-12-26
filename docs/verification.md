# Verification & Test Results

> **Notice**: This document describes production-style patterns on synthetic data.

## Local-Date Metrics Verification (30-day × 200-agent, `data/wfm_30d.duckdb`, `2026-11-01`..`2026-12-01`)
- **Row Counts**: `dim_agent_scd2` 220, `fct_interval_performance` 203,193, `fct_agent_adherence` 6,028, `fct_team_daily` 764.
- **Reconciled Totals Across All 3 Facts**: 
  - `scheduled_seconds = 132,768,000`
  - `in_adherence_seconds = 116,790,260`
  - `worked_seconds = 122,341,917`
  - `total_state_seconds = 175,291,344`
- **Fleet KPIs**: Adherence **87.97%**, Conformance **92.15%**, Occupancy **71.32%**, Absence Shrinkage **2.54%** (`3,366,000 s` absent scheduled).
- **Agent-Days** (`scheduled_seconds > 0`, n=4,535): Median adherence **89.96%**, `conformance > 100%` share **6.97%**, Absent **158 (3.48%)**.
- **Team Adherence / Shrinkage / Absent Agent-Days**: 
  - Enterprise: `92.48%` / `1.81%` / 18
  - Support-Tier2: `90.17%` / `1.77%` / 27
  - Retention: `87.31%` / `2.62%` / 27
  - Support-Tier1: `84.83%` / `2.51%` / 35
  - Billing: `84.78%` / `3.98%` / 51 *(Spread **7.70 pp**)*.

## Airflow & Infrastructure Verification
- **Airflow `3.0.6`**: `30/30` daily runs `success` (`--max-active-runs 1`), import errors empty.
- **Measured RAM (`docker stats --no-stream`)**: `airflow` `2.086 GiB / 2.5 GiB`, `minio` `445.6 MiB / 512 MiB`, `postgres` `61.08 MiB / 512 MiB` (total `~2.58 GiB`).
- **Exact Sample `[WFM_RUN_METRICS]` (`2026-11-15`)**:
  `{"date": "2026-11-15", "input_lines": 17133, "valid": 16958, "dedup_dropped": 1672, "dlq": 177, "silver_state_rows": 21723, "silver_schedule_rows": 6686, "dlq_rate": 0.010331, "valid_events": 16958, "deduped_events": 32314, "resolved_events": 32309, "dlq_rows": 177, "state_intervals": 21723, "schedule_intervals": 6686}`
- **Exact Airflow `3.0.6` `[WFM_ALERT]` Failure Demo Line**:
  `{"dag_id": "wfm_daily", "task_id": "check_bronze_partition", "ds": "2026-12-01", "logical_date": "2026-11-29T14:00:00+00:00", "try_number": 3, "exception": "FileNotFoundError: Missing bronze partition files for 2026-12-01: ['bronze/agent_states/dt=2026-12-01/events.jsonl', 'bronze/schedules/dt=2026-12-01/schedules.parquet']", "reason": null}`
- **CI Checks**: `ci` (ruff, pytest 84, sqlfluff, dbt build 104 incl. 5 unit tests), `integration` (MinIO S3 `dbt build --target dev`), `dag-import` (Airflow 3.0.6 DagBag), and `docs.yml` (dbt docs Pages).
