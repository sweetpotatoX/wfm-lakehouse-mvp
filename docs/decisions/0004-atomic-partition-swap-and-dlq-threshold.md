# ADR 0004: Atomic Partition Swap and DLQ Rate Threshold

**Status:** Accepted | **Date:** 2026-12-26

## Context

A naive delete-then-write partition overwrite leaves a silver partition empty if the job crashes mid-run.
Separately, routing malformed records to a dead-letter queue (DLQ) without a failure gate lets a broken upstream feed report `success` while silently dropping most rows.

## Decision

In `src/wfm/ingest/bronze_to_silver.py`, write new Parquet output to `silver/_tmp/<table>/interval_date=<D>/<uuid4>.parquet`, call `fs.move(...)` onto `data.parquet`, and remove any legacy files inside the partition directory.
Always write the DLQ partition first (staged under `dlq/_tmp/dt=<D>`), emit structured `[WFM_RUN_METRICS]` logs, warn when `dlq_rate > 2%` (`0.02`), and raise `DataQualityError` when `dlq_rate > WFM_DLQ_MAX_RATE` (default `5%` / `0.05`) before swapping either silver partition.

## Consequences

- Failed or corrupted runs leave existing silver partitions intact while preserving malformed records in the DLQ for debugging.
- On S3/MinIO, `S3FileSystem.move()` executes `CopyObject` + `DeleteObject` rather than a truly atomic server-side rename.
- State and schedule partitions swap sequentially, leaving a small window for cross-table skew if a crash occurs between the two calls.
- A crash between `fs.move()` and legacy file cleanup can temporarily leave two files in a partition until the next rerun.

## When to revisit

Revisit and adopt an open table format such as Apache Iceberg or Delta Lake when multi-table ACID commits, true atomic metadata swaps, or snapshot isolation are required.
