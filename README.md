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

- **Realistic multi-site synthetic WFM data**: 5 IANA timezones plus NYC DST fall-back, team and persona adherence profiles, absences, and overtime (`87.97%` fleet adherence, `89.96%` median, `7.70 pp` team spread, `2.54%` shrinkage).
- **Python interval slicer (PyArrow for Parquet I/O)**: Handles midnight-crossing shifts via `D-1 + D` lookback, open-ended states, deterministic deduplication, and 15-minute UTC buckets.
- **Safe writes & observability**: Atomic `_tmp` → `fs.move` partition swap to `data.parquet`, `WFM_DLQ_MAX_RATE=0.05` quality gate before swapping, and `[WFM_RUN_METRICS]` JSON logging.
- **`dbt-duckdb` Star Schema**: `external_location` sources and freshness checks, deterministic SQL SCD Type 2, site-local `fct_team_daily`, 5 dbt unit tests, and Silver ↔ Gold seconds reconciliation (`104` total dbt checks).
- **Orchestration & CI**: Airflow `3.0.6` `wfm_daily` DAG (`~2.58 GiB` total Docker RAM) with structured `FileNotFoundError` alerting, plus 3-job GitHub Actions CI (`ci`, MinIO S3 `integration`, `dag-import`).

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
- [Changelog](CHANGELOG.md) — release history (`v1.0.0` → `v1.2.0`).
- **Architecture Decision Records (`docs/decisions/`)**:
  [0001 DuckDB over Spark](docs/decisions/0001-duckdb-over-spark.md) ·
  [0002 SQL SCD2 over snapshots](docs/decisions/0002-sql-scd2-over-snapshots.md) ·
  [0003 Read D-1 and D](docs/decisions/0003-read-d-minus-1-and-d.md) ·
  [0004 Atomic swap & DLQ threshold](docs/decisions/0004-atomic-partition-swap-and-dlq-threshold.md)

## Known limits & next steps

- **Full-rebuild dbt models**: `fct_interval_performance` rebuilds in seconds at ~203k rows; switch to incremental `delete+insert` on `interval_date` past ~50M rows.
- **No multi-day late-arrival window**: ingestion looks back `D-1 + D` only, not stragglers arriving multiple days late.
- **Single-node DuckDB file lock**: concurrent writers contend on the `.duckdb` file, requiring `--max-active-runs 1` on backfills.
- **Object-store swap & deferred scope**: S3 `fs.move` runs as CopyObject + DeleteObject rather than atomic rename; cloud deployment and call-volume forecasting are deferred.
