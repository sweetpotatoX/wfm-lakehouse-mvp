"""Data contract tests for exported dashboard Parquet datasets."""

from pathlib import Path

import pyarrow.parquet as pq

DATA_DIR = Path(__file__).resolve().parents[1] / "dashboard" / "data"

EXPECTED_COLUMNS: dict[str, set[str]] = {
    "team_daily.parquet": {
        "local_date",
        "site",
        "team",
        "scheduled_seconds",
        "in_adherence_seconds",
        "worked_seconds",
        "handle_seconds",
        "available_seconds",
        "total_state_seconds",
        "agent_days",
        "absent_agent_days",
        "absent_scheduled_seconds",
        "adherence_pct",
        "conformance_pct",
        "occupancy_pct",
        "absence_shrinkage_pct",
    },
    "agent_daily.parquet": {
        "agent_id",
        "name",
        "skill",
        "local_date",
        "site",
        "team",
        "scheduled_seconds",
        "in_adherence_seconds",
        "worked_seconds",
        "handle_seconds",
        "available_seconds",
        "adherence_pct",
        "conformance_pct",
        "occupancy_pct",
    },
    "interval_heatmap.parquet": {
        "site",
        "isodow",
        "day_name",
        "local_hour",
        "scheduled_seconds",
        "in_adherence_seconds",
        "worked_seconds",
        "adherence_pct",
    },
    "worst_intervals.parquet": {
        "local_interval_start",
        "local_date",
        "site",
        "team",
        "scheduled_seconds",
        "in_adherence_seconds",
        "worked_seconds",
        "adherence_gap_seconds",
        "adherence_pct",
        "agents_scheduled",
    },
}


def test_dashboard_parquet_files_exist_and_under_size_limit() -> None:
    total_bytes = 0
    for filename in EXPECTED_COLUMNS:
        path = DATA_DIR / filename
        assert path.is_file(), f"Missing dashboard dataset: {path}"
        total_bytes += path.stat().st_size
    assert total_bytes < 5 * 1024 * 1024, f"Dashboard data exceeds 5 MB: {total_bytes} bytes"


def test_dashboard_parquet_schemas_and_non_empty() -> None:
    for filename, required_cols in EXPECTED_COLUMNS.items():
        table = pq.read_table(DATA_DIR / filename)
        assert table.num_rows > 0, f"{filename} has no rows"
        missing = required_cols - set(table.column_names)
        assert not missing, f"{filename} missing columns: {sorted(missing)}"


def test_fleet_adherence_in_expected_range() -> None:
    team_daily = pq.read_table(DATA_DIR / "team_daily.parquet").to_pydict()
    scheduled = sum(team_daily["scheduled_seconds"])
    in_adherence = sum(team_daily["in_adherence_seconds"])
    assert scheduled > 0
    adherence = in_adherence / scheduled
    assert 0.80 <= adherence <= 0.95, f"Unexpected fleet adherence: {adherence:.4f}"


def test_team_and_agent_daily_reconcile_exactly() -> None:
    team_daily = pq.read_table(DATA_DIR / "team_daily.parquet").to_pydict()
    agent_daily = pq.read_table(DATA_DIR / "agent_daily.parquet").to_pydict()
    assert sum(team_daily["scheduled_seconds"]) == sum(agent_daily["scheduled_seconds"])
    assert sum(team_daily["in_adherence_seconds"]) == sum(agent_daily["in_adherence_seconds"])
