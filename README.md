# wfm-lakehouse-mvp

[![CI](https://github.com/sweetpotatoX/wfm-lakehouse-mvp/actions/workflows/ci.yml/badge.svg)](https://github.com/sweetpotatoX/wfm-lakehouse-mvp/actions/workflows/ci.yml)

Production Workforce Management (WFM) lakehouse processing dirty operational agent telemetry, midnight-crossing shifts, 15-minute UTC interval slicing, deterministic SCD Type 2 agent history, and backfill-safe Airflow 3 orchestration. Designed to run the full local stack (Airflow 3 `LocalExecutor`, Postgres, MinIO, DuckDB, and dbt) in ~2.0 GiB of RAM without JVM overhead.

## Architecture

```mermaid
flowchart LR
    GEN["Chaos Generator — wfm.generator.simulate"] --> BRONZE["MinIO / Local — bronze/ (JSONL + Parquet)"]
    BRONZE --> ING["Python / PyArrow — Cleaner & 15m Slicer — wfm.ingest.bronze_to_silver"]
    ING --> DLQ["dlq/ — dt=YYYY-MM-DD/dlq.parquet"]
    ING --> SILVER["silver/ — interval_date=YYYY-MM-DD/part-0.parquet"]
    BRONZE -->|"agents_changelog.parquet"| DBT["DuckDB + dbt-duckdb — Gold Star Schema — 65 data tests"]
    SILVER -->|"hive_partitioning=true"| DBT
    DBT --> MARTS["dim_agent_scd2 — fct_interval_performance — fct_agent_adherence"]
    AF["Airflow 3 LocalExecutor — wfm_daily DAG + retries + alerts"] -->|"check / ingest / dbt build"| ING
    AF -->|"dbt build --target dev"| DBT
    CI["GitHub Actions CI — container-free: ruff, pytest, sqlfluff, dbt --target ci"] -.->|"validates"| ING
    CI -.->|"validates"| DBT
```

### Data Layout

| Layer | Path | Format & Partitioning |
| --- | --- | --- |
| Bronze states | `bronze/agent_states/dt=<YYYY-MM-DD>/events.jsonl` | Raw UTC JSONL with injected defects |
| Bronze schedules | `bronze/schedules/dt=<YYYY-MM-DD>/schedules.parquet` | Planned shift segments (`agent_id`, `start_ts`, `end_ts`, `activity`) |
| Bronze changelog | `bronze/agents/agents_changelog.parquet` | Slow-changing agent attributes (`agent_id`, `name`, `team`, `site`, `skill`, `updated_at`) |
| DLQ | `dlq/dt=<YYYY-MM-DD>/dlq.parquet` | Quarantined rows (`error_reason`, `raw`) |
| Silver states | `silver/agent_state_intervals/interval_date=<YYYY-MM-DD>/part-0.parquet` | 15-min UTC slices (`agent_id`, `interval_start`, `interval_date`, `state`, `seconds`, `is_inferred_end`, `event_id`) |
| Silver schedules | `silver/schedule_intervals/interval_date=<YYYY-MM-DD>/part-0.parquet` | 15-min UTC slices (`agent_id`, `interval_start`, `interval_date`, `activity`, `seconds`) |
| Gold marts | `data/wfm.duckdb` (`dev`) / `data/wfm_ci.duckdb` (`ci`) | `dim_agent_scd2`, `fct_interval_performance`, `fct_agent_adherence` |

## Key Engineering Decisions

| Decision | Choice | Rationale & Trade-off |
| --- | --- | --- |
| Compute & storage engine | DuckDB + `pyarrow.fs` over MinIO/local vs PySpark + Iceberg | Processes 595k raw events (~120 MiB) in seconds inside ~2.03 GiB total stack RAM versus 10+ GiB JVM overhead. All dbt SQL models mark the upgrade boundary with `-- shortcut: full rebuild is seconds at 2M rows; switch to incremental delete+insert on interval_date past ~50M rows`. |
| Partitioning & reruns | Partition Silver by `interval_date` with `D-1` lookback and directory overwrite | Night shifts (`20:00 -> 04:00 UTC`) and events crossing midnight (`23:50 -> 00:25 UTC`) spill into `D`. Reading `dt=D-1` and `dt=D`, keeping only slices where `interval_start.date() == run_date`, and clearing/rewriting the target partition prevents double-counting or dropped tails on historical reruns. |
| Slowly changing dimension | Deterministic SQL SCD Type 2 vs `dbt snapshot` | `dim_agent_scd2` hashes `agent_id || '|' || epoch_us(updated_at)` with `md5()` for `agent_sk` and computes `valid_to` via `lead(updated_at)`. Wall-clock `dbt snapshot` runs break reproducible historical backfills and ephemeral CI builds. |
| Interval join strategy | `FULL OUTER JOIN` at 15-minute grain vs `LEFT JOIN` | Preserves unscheduled, overtime, and off-shift actual state seconds (e.g., post-shift `Offline`) so `assert_silver_gold_seconds_reconcile` verifies 100% Silver ↔ Gold conservation (`181,834,560 s`). |

## Dirty-Data Contract & DLQ Routing

`wfm.generator.simulate` injects deterministic defects (default `--seed 42`), and `wfm.ingest.bronze_to_silver` handles each explicitly:

| Defect | Injected Rate | Handling / DLQ `error_reason` |
| --- | --- | --- |
| Corrupt JSON | 1% total lines (mixed across templates) | Quarantined to `dlq.parquet` as `invalid_json` |
| Missing keys, wrong types, naive timestamps, or unknown `state` | Share of the 1% corrupt lines | Quarantined to `dlq.parquet` as `schema_violation` |
| Duplicate `(agent_id, event_id)` | 5% of valid events (later `ingested_at`) | Deduplicated keeping max `(ingested_at, start_ts, end_ts, state, event_id)` for deterministic tie-breaking |
| Negative duration (`end_ts < start_ts`) | Defensive guard | Quarantined to `dlq.parquet` as `negative_duration` before neighbor bounds are computed |
| Null `end_ts` (in-shift) | 2% of valid events | Capped at `min(shift_end, next_start)` (or `shift_end` if last) with `is_inferred_end = true` |
| Null `end_ts` (off-shift) | Share of null `end_ts` outside merged shift windows | Quarantined to `dlq.parquet` as `orphan_open_state` |
| Overlapping consecutive events | ~3% of base events (15–90s overlap) | Prior event truncated to `min(end_ts, next_start)` |

## WFM Domain Metrics

- **7 actual states** (`stg_agent_state_intervals`): `Available`, `On-Call`, `ACW`, `Break`, `Lunch`, `Training`, `Offline`.
- **5 scheduled activities** (`stg_schedule_intervals`, aligned on 15-minute UTC boundaries): `Open`, `Break`, `Lunch`, `Training`, `Off`.
- **Activity → in-adherence state mapping** (`int_agent_interval_adherence`):
  - `Open` → `least(scheduled_seconds, available_seconds + on_call_seconds + acw_seconds)`
  - `Break` → `least(scheduled_seconds, break_seconds)`
  - `Lunch` → `least(scheduled_seconds, lunch_seconds)`
  - `Training` → `least(scheduled_seconds, training_seconds)`
  - `Off` → `0` (`scheduled_seconds = 0`, excluded from denominators)
- **Derived durations**:
  - `worked_seconds = available_seconds + on_call_seconds + acw_seconds + break_seconds + lunch_seconds + training_seconds`
  - `handle_seconds = on_call_seconds + acw_seconds`
  - `total_state_seconds = worked_seconds + offline_seconds`
- **KPI formulas** (rounded to 4 decimals, `nullif`-safe):
  - `adherence_pct = round(100.0 * in_adherence_seconds / nullif(scheduled_seconds, 0), 4)`
  - `conformance_pct = round(100.0 * worked_seconds / nullif(scheduled_seconds, 0), 4)`
  - `occupancy_pct = round(100.0 * handle_seconds / nullif(handle_seconds + available_seconds, 0), 4)`
- **Grain safety**: `fct_interval_performance` computes KPIs per 15-minute interval; `fct_agent_adherence` sums raw seconds per `(agent_id, interval_date)` first and recomputes each percentage rather than averaging interval ratios.
- **Data quality (65 dbt tests)**: 20 staging schema tests, 39 mart schema tests, and 6 singular assertions (`assert_daily_grain_unique`, `assert_max_900_seconds_per_interval`, `assert_metric_bounds`, `assert_no_negative_seconds`, `assert_scd2_integrity`, `assert_silver_gold_seconds_reconcile`).

## Verified 30-Day Scale, Idempotency & Resilience Proof

### Measured Docker RAM

| Service | Image | `mem_limit` | Measured Usage |
| --- | --- | --- | --- |
| `airflow` | `apache/airflow:3.0.2-python3.12` (+ `dbt-duckdb>=1.9`, `pyarrow>=18,<19`) | `2560m` | `1.86 GiB` |
| `minio` | `cgr.dev/chainguard/minio:latest` | `512m` | `114 MiB` |
| `postgres` | `postgres:16-alpine` | `512m` | `55 MiB` |
| **Total** | | | **~2.03 GiB** |

### 30-Day Backfill & Idempotency (`200` agents, `2026-11-01` → `2026-11-30`)

| Metric | Value |
| --- | --- |
| Raw Bronze events | `595,218` |
| `fct_interval_performance` rows | `204,488` |
| `fct_agent_adherence` rows | `6,000` |
| `dim_agent_scd2` rows | `220` |
| Reconciled `total_state_seconds` | `181,834,560` |
| `scheduled_seconds` | `132,571,800` |
| `in_adherence_seconds` | `132,524,969` |

Re-running `2026-11-15` through `bronze_to_silver` and `dbt_build` preserved exact row counts and exact second totals (`181,834,560` / `132,571,800` / `132,524,969`).

### Failure, Exponential Backoff & Alert Demo

Trigger a missing Bronze partition (`ds=2026-12-01`) to verify retry backoff, structured JSON alerting, and downstream `upstream_failed` gating:

```bash
docker compose exec airflow airflow dags trigger wfm_daily \
  --logical-date 2026-11-29T12:00:00Z \
  --conf '{"ds": "2026-12-01"}'
```

`wfm_daily` runs `check_bronze_partition` → `bronze_to_silver` → `dbt_build` with `retries=2`, `retry_delay=WFM_RETRY_DELAY_SECONDS` (default `3s`), `retry_exponential_backoff=True`, `max_retry_delay=15s`, and `on_failure_callback=notify_failure` (optional POST to `ALERT_WEBHOOK_URL`):

- **Try 1**: `19:09:47` (failed: missing `dt=2026-12-01` Bronze files)
- **Try 2**: `19:09:52` (+5s backoff)
- **Try 3**: `19:10:01` (+9s backoff, final failure → callback fired, `bronze_to_silver` and `dbt_build` marked `upstream_failed`)

Captured callback log line from `attempt=3.log`:

```text
[WFM_ALERT] {"dag_id": "wfm_daily", "task_id": "check_bronze_partition", "ds": "2026-12-01", "logical_date": "2026-11-29T12:00:00+00:00", "try_number": 3, "exception": "None"}
```

## Quickstart

### Local Docker Stack (MinIO + Postgres + Airflow 3)

```bash
# 1. Start MinIO (ports 9000/9001), Postgres, and Airflow 3 UI (port 8080)
make up

# 2. Generate 30 days of synthetic data into MinIO (or omit flags for default 40 agents / 10 days)
WFM_STORAGE_ROOT=s3:// AWS_ENDPOINT_URL=http://localhost:9000 \
  AWS_ACCESS_KEY_ID=minioadmin AWS_SECRET_ACCESS_KEY=minioadmin \
  uv run python -m wfm.generator.simulate --agents 200 --days 30 --start 2026-11-01 --seed 42

# 3. Unpause wfm_daily (catchup=True backfills 2026-11-01..2026-11-30 with max_active_runs=1)
docker compose exec airflow airflow dags unpause wfm_daily
```

### Container-Free Local Dev & CI Parity

Matches `.github/workflows/ci.yml` without starting Docker:

```bash
uv sync --frozen
uv run ruff check .
make test

# Generate a small local fixture and ingest Silver into ./data
WFM_STORAGE_ROOT=./data uv run python -m wfm.generator.simulate --agents 10 --days 2 --start 2026-11-01 --seed 42
WFM_STORAGE_ROOT=./data uv run python -m wfm.ingest.bronze_to_silver --date 2026-11-01
WFM_STORAGE_ROOT=./data uv run python -m wfm.ingest.bronze_to_silver --date 2026-11-02

# Lint SQL and build/test all dbt models + 65 data tests against ./data/wfm_ci.duckdb
uv run sqlfluff lint dbt_wfm/models dbt_wfm/tests
make dbt
```

### Key Environment Variables

| Variable | Default | Purpose |
| --- | --- | --- |
| `WFM_STORAGE_ROOT` | `./data` (`s3://` in Docker) | Root path or `s3://` bucket prefix for Bronze/Silver/DLQ |
| `AWS_ENDPOINT_URL` | unset (`http://minio:9000` in Docker) | S3-compatible endpoint for PyArrow `S3FileSystem` |
| `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` | `minioadmin` / `minioadmin` (Compose & dbt `dev`) | Object store credentials |
| `WFM_S3_ENDPOINT` | `localhost:9000` (`minio:9000` in Docker) | DuckDB `httpfs` `s3_endpoint` for dbt `dev` target |
| `WFM_DUCKDB_PATH` | `./data/wfm.duckdb` (`/opt/airflow/data/wfm_airflow.duckdb` in Docker) | DuckDB database path for dbt `dev` target |
| `WFM_CI_DUCKDB_PATH` | `./data/wfm_ci.duckdb` | DuckDB database path for dbt `ci` target |
| `WFM_RETRY_DELAY_SECONDS` | `3` | Base retry delay for `wfm_daily` exponential backoff |
| `ALERT_WEBHOOK_URL` | unset | Optional webhook URL receiving `[WFM_ALERT]` JSON payloads on task failure |
