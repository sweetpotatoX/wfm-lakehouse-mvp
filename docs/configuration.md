# Configuration & Environment Reference

> **Notice**: This document describes production-style patterns on synthetic data.

## Environment Variables
The following environment variables match `.env.example` and `dbt_wfm/profiles.yml`:
- `WFM_STORAGE_ROOT`
- `WFM_S3_ENDPOINT`
- `AWS_ENDPOINT_URL`
- `AWS_ACCESS_KEY_ID`
- `AWS_SECRET_ACCESS_KEY`
- `AWS_DEFAULT_REGION`
- `MINIO_ROOT_USER`
- `MINIO_ROOT_PASSWORD`
- `POSTGRES_USER`
- `POSTGRES_PASSWORD`
- `POSTGRES_DB`
- `WFM_DLQ_MAX_RATE` (default `0.05`)
- `WFM_START_DATE` (default `2026-11-01`)
- `WFM_RETRY_DELAY_SECONDS`
- `ALERT_WEBHOOK_URL`
- `WFM_CI_DUCKDB_PATH`
- `WFM_DUCKDB_PATH`

## Setup Helpers
- Use `.env.example` as a template for your `.env` file.
- Run `make env` to initialize local environment settings.

## dbt Profiles
`dbt_wfm/profiles.yml` targets:
- `ci`: Local `./data` execution via DuckDB.
- `dev`: MinIO S3 object storage via `httpfs`.

## Pinned Versions
- Airflow Dockerfile: `apache/airflow:3.0.6-python3.12`
- dbt & DuckDB: `dbt-duckdb==1.12.0`, `dbt-core==1.12.8`, `duckdb==2.0.1`, `pyarrow==18.1.0`
- MinIO: `cgr.dev/chainguard/minio@sha256:c993248207127cc1e7d551822093bfc1c23b11b23fa27dea9b97544de95571b7`
- PostgreSQL: `postgres:16.16-alpine`
