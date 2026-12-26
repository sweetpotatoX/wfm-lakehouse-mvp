# Metrics & KPI Reference

> **Notice**: This document describes production-style patterns on synthetic data.

## States & Activities
- **7 Actual States**: `Available, On-Call, ACW, Break, Lunch, Training, Offline`
- **5 Scheduled Activities**: `Open, Break, Lunch, Training, Off`

### Mapping Table
| Scheduled Activity | Corresponding Actual States |
|--------------------|-----------------------------|
| `Open`             | `Available, On-Call, ACW` |
| `Break`            | `Break` |
| `Lunch`            | `Lunch` |
| `Training`         | `Training` |
| `Off`              | *Excluded from `scheduled_seconds`* |

## Duration-Weighted Formulas
All calculations use summed seconds, are `nullif`-safe, rounded to 4 decimal places, and restricted to `0–100` percent scales (except conformance which can exceed 100%):

- `adherence_pct = 100 * in_adherence_seconds / nullif(scheduled_seconds, 0)`
- `conformance_pct = 100 * worked_seconds / nullif(scheduled_seconds, 0)` (*worked = non-Offline; can exceed 100% on overtime*)
- `occupancy_pct = 100 * (On-Call + ACW) / nullif(On-Call + ACW + Available, 0)`
- `absence_shrinkage_pct = 100 * absent_scheduled_seconds / nullif(scheduled_seconds, 0)` (*absent agent-day = `scheduled_seconds > 0 and worked_seconds = 0`*)

## Timezone Handling
- **Storage**: UTC storage across all bronze and silver layers.
- **Reporting**: Site-local reporting via `dbt_wfm/seeds/sites.csv` (`NYC`, `LDN`, `BER`, `MAN`, `SGP` mapped to IANA timezones) and DuckDB `timezone(tz, interval_start)`. 
- **Note**: Account for NYC DST fall-back on `2026-11-01`.
