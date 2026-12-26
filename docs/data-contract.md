# Data Contract & Ingestion Architecture

> **Notice**: This document describes production-style patterns on synthetic data.

## Dirty-Data Contract
- `5%` duplicate `event_id`s (retained later `ingested_at`)
- `2%` null `end_ts`
- `1%` corrupt JSON / invalid states

## Realistic Behaviour Model
- **Teams**: 5 teams (`Enterprise` ~92.5% down to `Billing` ~84.8%)
- **Personas**: `reliable` (60%), `average` (30%), `chronic` (10%)
- **Behaviors**: Late logins (0–25m), break/lunch overruns (2–15m), early leaves (10–45m), ~3.5% full-day absences, ~8% overtime (15–60m).

## Quality Control & DLQ
- **DLQ Routing**: `dlq/dt=<D>/dlq.parquet`
- **Thresholds**: `WFM_DLQ_MAX_RATE` (default `0.05`, warn `> 0.02`, raise `DataQualityError` BEFORE swapping either silver partition).
- **Run Metrics**: Structured `[WFM_RUN_METRICS]` JSON log schema.

## Atomic Staging Swap
Files are written staging-first and moved atomically:
`silver/_tmp/<table>/interval_date=<D>/<uuid4>.parquet` → `fs.move(...)` → `silver/<table>/interval_date=<D>/data.parquet` 
*(Explicitly NOT `part-0.parquet`). Note that S3 `move` executes as CopyObject + DeleteObject.*
