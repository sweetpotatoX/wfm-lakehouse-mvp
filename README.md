# wfm-lakehouse-mvp

[![CI](https://github.com/sweetpotatoX/wfm-lakehouse-mvp/actions/workflows/ci.yml/badge.svg)](https://github.com/sweetpotatoX/wfm-lakehouse-mvp/actions/workflows/ci.yml)
[![dbt Docs](https://img.shields.io/badge/dbt_docs-GitHub_Pages-FF694B)](https://sweetpotatox.github.io/wfm-lakehouse-mvp/)
[![Live Dashboard](https://img.shields.io/badge/dashboard-Streamlit_Cloud-FF4B4B)](https://wfm-lakehouse-mvp-kbagyzdwxkjjzagjjcyukv.streamlit.app/)

Contact-center supervisors cannot reliably see whether agents follow their schedules across teams, sites, and 15-minute intervals when event logs arrive messy and cross midnight.
This project is a local lakehouse using production-style patterns on synthetic data that turns raw state events and schedules into Parquet marts with DLQ quarantine, idempotent reruns, SCD2 history, and a Streamlit dashboard.
With it, a supervisor can decide which teams, sites, and 15-minute intervals need coaching or re-staffing, and see how much scheduled time is lost to absence shrinkage.

![WFM Schedule Adherence Dashboard](docs/img/dashboard.png)

```mermaid
flowchart LR
    GEN["Synthetic Generator"] --> BRONZE["Bronze (MinIO / local Parquet + JSONL)"]
    BRONZE --> ING["Python interval slicer (PyArrow for Parquet I/O)"]
    ING --> SILVER["Silver (data.parquet)"]
    ING --> DLQ["DLQ (dlq.parquet)"]
    SILVER --> DBT["dbt-duckdb (sources -> staging -> intermediate -> marts)"]
    DBT --> DASH["Streamlit Dashboard"]
    AF["Airflow 3.0.6 (wfm_daily)"] -->|"Bronze check"| BRONZE
    AF -->|"ingest"| ING
    AF -->|"dbt build"| DBT
```

## What's interesting

- **Realistic demo dataset**: Five global sites with local timezones (including New York daylight saving time), late logins, brief mid-shift breaks, absences, and overtime—built to demonstrate team-level WFM analysis, not real company findings. Across 30 complete local days (`2026-11-01`–`2026-11-30`), simulated fleet adherence is `87.83%` (`90.20%` median, `8.77 pp` team spread, `95.38%` conformance, `70.09%` occupancy, `2.49%` absence shrinkage).
- **Handles messy overnight logs**: A Python interval slicer (PyArrow for Parquet I/O) combines yesterday's and today's raw feeds so midnight-crossing shifts, duplicate events, and missing end times land cleanly in 15-minute buckets.
- **Fails safely on bad data**: Broken rows go to a quarantine queue, runs abort before overwriting good data if too many rows fail, and updates swap files atomically after logging row counts.
- **Tested warehouse modeling**: `dbt-duckdb` tracks agent team transfers over time, reports by each site's local day, runs unit and data checks (`104` total), and proves every second reconciles from Silver to Gold.
- **Repeatable orchestration & CI**: Airflow `3.0.6` runs the daily pipeline in `~2.58 GiB` of Docker RAM with structured `FileNotFoundError` alerts, and GitHub Actions tests local, S3 (MinIO), and DAG imports on every PR.

> Team differences in the dashboard come from simulated generator profiles — this is a demo of the analysis workflow, not real company findings.

## Quickstart

### Container-free (local `./data` fixture)

```bash
uv sync --frozen
WFM_STORAGE_ROOT=./data uv run python -m wfm.generator.simulate --agents 10 --days 2 --start 2026-11-01 --seed 42
WFM_STORAGE_ROOT=./data uv run python -m wfm.ingest.bronze_to_silver --date 2026-11-01
WFM_STORAGE_ROOT=./data uv run python -m wfm.ingest.bronze_to_silver --date 2026-11-02
uv run dbt build --project-dir dbt_wfm --profiles-dir dbt_wfm --target ci
uv run pytest -q
uv run --extra dashboard streamlit run dashboard/app.py
```

### Docker stack (MinIO + Postgres + Airflow `3.0.6`)

```bash
make env
docker compose up -d --build
docker compose exec airflow airflow backfill create --dag-id wfm_daily --from-date 2026-11-01 --to-date 2026-11-30 --max-active-runs 1
```

## Documentation

- [Metrics & Domain Definitions](docs/metrics.md) — states, activities, KPI formulas, site-local day, and shrinkage.
- [Data Contract & Ingestion](docs/data-contract.md) — dirty-data rates, behaviour model, DLQ gate, and atomic swap.
- [Configuration](docs/configuration.md) — environment variables, defaults, and storage targets.
- [Verification](docs/verification.md) — 30-day counts, reconciled totals, RAM, sample logs, and CI matrix.
- [Operations & Runbook](docs/operations.md) — local dev, Docker stack, backfills, freshness, and dashboard export.
- [Changelog](CHANGELOG.md) — release history (`v1.0.0` → `v1.2.1`).
- **Architecture Decision Records (`docs/decisions/`)**:
  [0001 DuckDB over Spark](docs/decisions/0001-duckdb-over-spark.md) ·
  [0002 SQL SCD2 over snapshots](docs/decisions/0002-sql-scd2-over-snapshots.md) ·
  [0003 Read D-1 and D](docs/decisions/0003-read-d-minus-1-and-d.md) ·
  [0004 Atomic swap & DLQ threshold](docs/decisions/0004-atomic-partition-swap-and-dlq-threshold.md)

## Known limits & next steps

- **Full-rebuild dbt models**: `fct_interval_performance` rebuilds in seconds at ~205k rows; switch to incremental `delete+insert` on `interval_date` past ~50M rows.
- **No multi-day late-arrival window**: ingestion looks back `D-1 + D` only, not stragglers arriving multiple days late.
- **Single-node DuckDB file lock**: concurrent writers contend on the `.duckdb` file, requiring `--max-active-runs 1` on backfills.
- **Object-store swap & deferred scope**: S3 `fs.move` runs as CopyObject + DeleteObject rather than atomic rename; cloud deployment and call-volume forecasting are deferred.
