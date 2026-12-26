# ADR 0001: DuckDB over Apache Spark for Compute

**Status:** Accepted | **Date:** 2026-12-26

## Context

This lakehouse targets a 16 GB RAM development laptop and CI runners using production-style patterns on synthetic data.
At 30 days × 200 agents, the Gold layer holds ~203K interval rows (1.8M–2M max across larger synthetic scenarios).
Running a JVM and Spark cluster adds gigabytes of memory overhead, startup latency, and operational complexity for data that fits easily in memory on one machine.

## Decision

Use DuckDB (via `dbt-duckdb`) as the SQL compute engine for transformations and marts.
Keep bronze-to-silver ingestion in Python (`src/wfm/ingest/bronze_to_silver.py`) writing Parquet directly to MinIO/local storage via PyArrow's filesystem API, and run `dbt build` directly against DuckDB (~2–3 s end-to-end).

## Consequences

- The full Docker stack runs in `~2.58 GiB` RAM without a JVM or Spark cluster, and CI stays fast and cheap.
- SQL models remain portable enough that moving to another warehouse engine later is mostly adapter/dialect work.
- DuckDB enforces a single-writer file lock, so Airflow backfills must run with `--max-active-runs 1`.
- Compute is bounded by single-node memory and CPU; there is no horizontal scaling.

## When to revisit

Revisit if dataset volume grows past ~50–100M rows, multiple pipelines need concurrent writes to the same analytical store, or SLAs require distributed cluster execution.
