# Data Contract & Ingestion Architecture

> **Notice**: This document describes production-style patterns on synthetic data.

## Dirty-Data Contract
- `5%` duplicate `event_id`s (retained later `ingested_at`)
- `2%` null `end_ts`
- `1%` corrupt JSON / invalid states

## Realistic Behaviour Model
- **Teams**: 5 simulated team profiles (`Enterprise` `92.17%` down to `Support-Tier1` `83.40%` across 30 complete local days — synthetic demo profiles, not real findings)
- **Personas**: `reliable` (60%), `average` (30%), `chronic` (10%)
- **Exact generator constants** (`src/wfm/generator/simulate.py`, scaled by team/persona `deviation_mult`, capped at `MAX_DEVIATION_PROB=0.95` except absences):
  - Late login: `BASE_LATE_PROB=0.35`, `4–15 min`
  - Break/lunch overrun: `BASE_OVERRUN_PROB=0.48`, `3–10 min`
  - Early leave: `BASE_EARLY_PROB=0.20`, `10–25 min`
  - Mid-shift unplanned aux: `BASE_MID_SHIFT_AUX_PROB=0.95`, 1–2 brief `Break` (`MID_SHIFT_AUX_BREAK_PROB=0.80`) or `Offline` (20%) interruptions of `5–12 min` inside `Open` segments (`MID_SHIFT_AUX_TWO_PROB=0.70` chance of 2 when segment ≥ 30 min)
  - Full-day absence: `BASE_ABSENCE_PROB=0.036` (capped at `MAX_ABSENCE_PROB=0.12`, ~`2.5%` realized)
  - Overtime: `OVERTIME_PROB=0.08`, `15–60 min`
- **Why deviations were moved mid-shift**: Earlier end-heavy probabilities stacked early leaves onto un-overlapped night hours, producing unrealistic red stripes on the site × hour heatmap. Spreading brief interruptions across `Open` segments eliminated that cliff (`MAN hr 3` moved from `29.4%` → `69.8%`).

## Quality Control & DLQ
- **DLQ Routing**: `dlq/dt=<D>/dlq.parquet`
- **Thresholds**: `WFM_DLQ_MAX_RATE` (default `0.05`, warn `> 0.02`, raise `DataQualityError` BEFORE swapping either silver partition).
- **Run Metrics**: Structured `[WFM_RUN_METRICS]` JSON log schema.

## Atomic Staging Swap
Files are written staging-first and moved atomically:
`silver/_tmp/<table>/interval_date=<D>/<uuid4>.parquet` → `fs.move(...)` → `silver/<table>/interval_date=<D>/data.parquet` 
*(Explicitly NOT `part-0.parquet`). Note that S3 `move` executes as CopyObject + DeleteObject.*
