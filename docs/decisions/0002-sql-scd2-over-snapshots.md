# ADR 0002: Deterministic SQL SCD Type 2 over dbt Snapshots

**Status:** Accepted | **Date:** 2026-12-26

## Context

The upstream `agents_changelog.parquet` already carries immutable historical `updated_at` timestamps for every attribute change.
`dbt snapshot` tracks changes using execution-time wall-clock metadata (`dbt_updated_at`), which breaks deterministic full backfills and CI repeatability when historical dates are reprocessed.
Host runs in `Africa/Cairo` and Docker/CI runs in `UTC` also risk surrogate-key drift if timestamp formatting depends on session timezone.

## Decision

Build `dbt_wfm/models/marts/dim_agent_scd2.sql` as a pure SQL model using `row_number()` deduplication and `lead(updated_at)` to derive `valid_from`, `valid_to`, and `is_current`.
Compute `agent_sk` as `md5(cast(agent_id as varchar) || '|' || cast(epoch_us(updated_at) as varchar))`, which is timezone-independent across `Africa/Cairo` and `UTC`.
Enforce one `is_current` row per agent, `is_current = (valid_to is null)`, valid ranges, and no overlapping intervals with `dbt_wfm/tests/assert_scd2_integrity.sql`.

## Consequences

- Full rebuilds and backfills are 100% reproducible regardless of when or in which timezone they execute.
- There is no hidden mutable snapshot state to manage or accidentally corrupt between environments.
- This pattern requires an append-only upstream changelog with trustworthy event timestamps; duplicate `(agent_id, updated_at)` rows are resolved arbitrarily by column sort order (`nulls last`).

## When to revisit

Revisit if an upstream source switches to mutable current-state tables without reliable historical change timestamps, where state-diffing snapshots or CDC logs become necessary.
