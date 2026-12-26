# Changelog

All notable changes to `wfm-lakehouse-mvp` are documented in this file.
The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [1.2.1] - 2026-12-26

### Changed
- Rebalanced `src/wfm/generator/simulate.py` to distribute brief mid-shift `Break`/`Offline` interruptions inside `Open` segments instead of stacking early leaves on un-overlapped night hours (`MAN hr 3` improved from `29.4%` → `69.8%`), and refreshed the exported dashboard Parquet sample.
- Updated `dashboard/app.py` to exclude the partial `2026-12-01` local day by default (with a sidebar toggle), deduplicate transferred agents (e.g., Agent 50 SCD2 team transfer), start the team adherence bar chart at `0%`, and polish table heights; refreshed `docs/img/dashboard.png`.
- Rewrote `README.md` (`What's interesting`) in plain, reviewer-friendly English, framed team differences explicitly as simulated demo profiles, and refreshed `docs/data-contract.md` and `docs/verification.md` with `v1.2.1` metrics and generator constants.

## [1.2.0] - 2026-12-26

### Added
- Site-local scheduling across 5 IANA timezones (`NYC`, `LDN`, `BER`, `MAN`, `SGP`) with DST fall-back handling and UTC start invariants (`tzdata` declared explicitly).
- Realistic agent behaviour model (team adherence profiles, reliable/average/chronic personas, late logins, break/lunch overruns, early leaves, ~3.5% full-day absences, ~7% overtime).
- Atomic `_tmp` staging + `fs.move` partition swap to `data.parquet` (`tests/test_atomic_swap.py`).
- `WFM_DLQ_MAX_RATE` threshold (default `0.05`, warning `> 0.02`), `DataQualityError`, and `[WFM_RUN_METRICS]` JSON logging (`tests/test_dlq_threshold.py`).
- Standalone `src/wfm/alerts.py` helper with structured `Type: msg` or `null` exception formatting and `reason` field (`tests/test_alerts.py`).
- dbt `external_location` sources (`bronze` & `silver`) with freshness configs, `seeds/sites.csv` with IANA timezone tests, `local_interval_start`/`local_date` columns, `fct_team_daily` mart with `absence_shrinkage_pct`, and 5 dbt unit tests.
- MinIO S3 `integration` job and Airflow `3.0.6` `dag-import` job in GitHub Actions CI, plus GitHub Pages dbt docs workflow (`.github/workflows/docs.yml`).
- Single-file Streamlit + Plotly adherence dashboard (`dashboard/app.py`), `scripts/export_dashboard.py` (123 KB ZSTD Parquet sample), `tests/test_dashboard_data.py`, and full-page screenshot (`docs/img/dashboard.png`).
- MIT `LICENSE`, `.env.example`, Compose `${VAR}` credentials, `make env`, `pre-commit` hooks (ruff + sqlfluff), `docs/` guides, and 4 Architecture Decision Records (`docs/decisions/`).

### Changed
- Regrained `fct_agent_adherence` from `(agent_id, interval_date)` to `(agent_id, local_date)`.
- Removed hardcoded DAG `end_date`; reads `WFM_START_DATE` with `catchup=False` and `is_paused_upon_creation=True`.
- Bumped Airflow image and CI `dag-import` pin from `3.0.2` to `3.0.6` so Task SDK failure callbacks populate `context["exception"]`.
- Pinned `airflow/Dockerfile` packages, Chainguard MinIO digest, and `postgres:16.16-alpine`.
- Rewrote `README.md` with 3-sentence lead, screenshot, Mermaid diagram, and links to `docs/` and ADRs; kept `-- shortcut: full rebuild` comment only on `fct_interval_performance.sql`.

## [1.0.0] - 2026-12-25

### Added
- Initial WFM Lakehouse MVP with synthetic bronze generator, `pyarrow.fs` storage abstraction, 15-minute UTC interval slicing engine, DLQ routing, `dbt-duckdb` Star Schema with deterministic SQL SCD Type 2, Airflow `3.0.2` daily DAG, Docker Compose stack, and container-free CI.
