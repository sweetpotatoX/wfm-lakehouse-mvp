# Verification & Test Results

> **Notice**: This document describes production-style patterns on synthetic data.

## Local-Date Metrics Verification (`v1.2.1`, 30-day × 200-agent, `data/wfm_30d.duckdb`)

### Overall (`2026-11-01`..`2026-12-01`, incl. partial `2026-12-01` with 28 agent-days)
- **Row Counts**: `dim_agent_scd2` 220, `fct_interval_performance` 205,024, `fct_agent_adherence` 6,028, `fct_team_daily` 764.
- **Reconciled Totals Across All 3 Facts**:
  - `scheduled_seconds = 132,768,000`
  - `in_adherence_seconds = 116,603,129`
  - `worked_seconds = 126,639,716`
  - `total_state_seconds = 177,859,964`

### Default 30 Complete Local Days (`2026-11-01`..`2026-11-30`)
- **Volume**: 6,000 agent-days, 4,516 scheduled agent-days, 113 absent (`2.50%` of scheduled agent-days).
- **Fleet KPIs**: Adherence **87.83%**, Conformance **95.38%**, Occupancy **70.09%**, Absence Shrinkage **2.49%** (`3,299,400 s` absent scheduled).
- **Agent-Days** (`scheduled_seconds > 0`, n=4,516): Median adherence **90.20%**, `conformance > 100%` share **7.66%**.
- **Team Breakdown** (adherence / shrinkage / absent-day % / absent agent-days):
  - Enterprise: `92.17%` / `2.02%` / `1.97%` / 18
  - Support-Tier2: `90.05%` / `1.80%` / `1.84%` / 16
  - Retention: `87.17%` / `2.62%` / `2.64%` / 26
  - Billing: `86.02%` / `2.49%` / `2.55%` / 23
  - Support-Tier1: `83.40%` / `3.56%` / `3.56%` / 30 *(Spread **8.77 pp**)*
- **Min Site × Local-Hour Adherence** (after mid-shift rebalance):
  - `MAN hr 3`: `69.82%` (local 1–30; `69.92%` overall; up from `29.4%` pre-rebalance)
  - `MAN hr 2`: `77.48%`
  - `SGP hr 3`: `77.58%`
  - `LDN hr 0`: `78.48%`
  - `BER hr 0`: `78.90%`

## Airflow & Infrastructure Verification (Airflow/Docker Pipeline Proof)
- **Airflow `3.0.6`**: `30/30` daily runs `success` (`--max-active-runs 1`), import errors empty.
- **Measured RAM (`docker stats --no-stream`)**: `airflow` `2.086 GiB / 2.5 GiB`, `minio` `445.6 MiB / 512 MiB`, `postgres` `61.08 MiB / 512 MiB` (total `~2.58 GiB`).
- **Sample `[WFM_RUN_METRICS]` (`2026-11-15`, pre-rebalance `v1.2.0` Docker backfill run)**:
  `{"date": "2026-11-15", "input_lines": 17133, "valid": 16958, "dedup_dropped": 1672, "dlq": 177, "silver_state_rows": 21723, "silver_schedule_rows": 6686, "dlq_rate": 0.010331, "valid_events": 16958, "deduped_events": 32314, "resolved_events": 32309, "dlq_rows": 177, "state_intervals": 21723, "schedule_intervals": 6686}`
- **Exact Airflow `3.0.6` `[WFM_ALERT]` Failure Demo Line**:
  `{"dag_id": "wfm_daily", "task_id": "check_bronze_partition", "ds": "2026-12-01", "logical_date": "2026-11-29T14:00:00+00:00", "try_number": 3, "exception": "FileNotFoundError: Missing bronze partition files for 2026-12-01: ['bronze/agent_states/dt=2026-12-01/events.jsonl', 'bronze/schedules/dt=2026-12-01/schedules.parquet']", "reason": null}`
- **CI Checks**: `ci` (ruff, pytest 84, sqlfluff, dbt build 104 incl. 5 unit tests), `integration` (MinIO S3 `dbt build --target dev`), `dag-import` (Airflow 3.0.6 DagBag), and `docs.yml` (dbt docs Pages).
