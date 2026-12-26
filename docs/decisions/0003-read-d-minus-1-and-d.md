# ADR 0003: Read D-1 and D Partitions During Daily Ingestion

**Status:** Accepted | **Date:** 2026-12-26

## Context

Call-center shifts cross midnight UTC. For example, a shift starting at NYC 14:00 local (`19:00 UTC` during EST) runs 8.5 hours until `03:30 UTC` the next day.
Events and open-ended agent states started on day `D-1` therefore spill across `00:00 UTC` into day `D`.
Reading only `dt=D` during daily ingestion drops the overnight tail of `D-1`'s shifts and loses the `shift_end` schedule bounds needed to close open-ended states.

## Decision

In `src/wfm/ingest/bronze_to_silver.py`, load both `dt=D-1` (optional on day 1) and `dt=D` from bronze agent states and schedules.
Deduplicate events and resolve open-ended `end_ts` bounds (via `min(shift_end, next_start)`) across the combined timeline.
After resolution, slice into 15-minute intervals and write only `interval_date=D` to silver.

## Consequences

- Overnight shifts and states spanning `00:00 UTC` are attributed accurately without leaving dangling open intervals or clipping early-UTC hours.
- Daily ingestion reads roughly 2× the single-day bronze volume (acceptable at current scale).
- A 1-day lookback does not catch events arriving 3+ days late; those require manual targeted backfill of the affected dates.

## When to revisit

Revisit if late-arriving upstream events routinely exceed 24 hours, adding a configurable N-day lookback window or incremental merge pipeline.
