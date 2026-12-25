"""End-to-end idempotency and invariant tests for Bronze-to-Silver ingestion."""

from __future__ import annotations

import hashlib
import json
from collections import defaultdict
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from wfm.generator.simulate import simulate
from wfm.ingest.bronze_to_silver import SILVER_STATE_SCHEMA, run

START_DATE = date(2026, 11, 1)
NUM_AGENTS = 15
NUM_DAYS = 4
SEED = 7
ALL_DATES = tuple(START_DATE + timedelta(days=i) for i in range(NUM_DAYS))


def _generate_dataset(root: Path) -> None:
    simulate(
        num_agents=NUM_AGENTS,
        days=NUM_DAYS,
        start_date=START_DATE,
        seed=SEED,
        storage_root=str(root),
    )


def _read_partition_rows(partition_dir: Path) -> list[dict[str, Any]]:
    return pq.read_table(partition_dir).to_pylist()


def _sort_key(row: dict[str, Any], fields: tuple[str, ...]) -> tuple[Any, ...]:
    return tuple(row[field] for field in fields)


def _canonical_checksum(rows: list[dict[str, Any]]) -> str:
    payload = json.dumps(rows, sort_keys=True, default=str).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()


def _snapshot_day(root: Path, run_date: date) -> dict[str, tuple[int, list[dict[str, Any]], str]]:
    dt_str = run_date.isoformat()
    specs = {
        "agent_state_intervals": (
            root / "silver" / "agent_state_intervals" / f"interval_date={dt_str}",
            ("agent_id", "interval_start", "event_id", "state", "seconds", "is_inferred_end"),
        ),
        "schedule_intervals": (
            root / "silver" / "schedule_intervals" / f"interval_date={dt_str}",
            ("agent_id", "interval_start", "activity", "seconds"),
        ),
        "dlq": (
            root / "dlq" / f"dt={dt_str}",
            ("error_reason", "raw"),
        ),
    }
    snapshot: dict[str, tuple[int, list[dict[str, Any]], str]] = {}
    for name, (partition_dir, key_fields) in specs.items():
        rows = sorted(
            _read_partition_rows(partition_dir),
            key=lambda row, fields=key_fields: _sort_key(row, fields),
        )
        snapshot[name] = (len(rows), rows, _canonical_checksum(rows))
    return snapshot


def test_run_is_idempotent_and_deletes_stale_files(tmp_path: Path) -> None:
    _generate_dataset(tmp_path)
    target_date = date(2026, 11, 2)
    dt_str = target_date.isoformat()

    first_counts = run(target_date, str(tmp_path))
    first_snapshot = _snapshot_day(tmp_path, target_date)

    state_dir = tmp_path / "silver" / "agent_state_intervals" / f"interval_date={dt_str}"
    first_files = sorted(path.name for path in state_dir.iterdir())
    stale_file = state_dir / "stale-dummy.parquet"
    stale_table = pa.Table.from_pylist(
        [
            {
                "agent_id": 9999,
                "interval_start": datetime(2026, 11, 2, 0, 0, tzinfo=UTC),
                "interval_date": target_date,
                "state": "Available",
                "seconds": 60,
                "is_inferred_end": False,
                "event_id": "stale-event-id",
            }
        ],
        schema=SILVER_STATE_SCHEMA,
    )
    pq.write_table(stale_table, stale_file)
    assert stale_file.exists()

    second_counts = run(target_date, str(tmp_path))
    second_snapshot = _snapshot_day(tmp_path, target_date)

    assert not stale_file.exists()
    assert sorted(path.name for path in state_dir.iterdir()) == first_files
    assert second_counts == first_counts
    for table_name in ("agent_state_intervals", "schedule_intervals", "dlq"):
        first_len, first_rows, first_sum = first_snapshot[table_name]
        second_len, second_rows, second_sum = second_snapshot[table_name]
        assert second_len == first_len
        assert second_rows == first_rows
        assert second_sum == first_sum


def test_day_one_succeeds_without_previous_partition(tmp_path: Path) -> None:
    _generate_dataset(tmp_path)
    prev_events = tmp_path / "bronze" / "agent_states" / "dt=2026-10-31" / "events.jsonl"
    prev_sched = tmp_path / "bronze" / "schedules" / "dt=2026-10-31" / "schedules.parquet"
    assert not prev_events.exists()
    assert not prev_sched.exists()

    counts = run(START_DATE, str(tmp_path))

    assert counts["date"] == START_DATE.isoformat()
    assert counts["state_intervals"] > 0
    assert counts["schedule_intervals"] > 0
    state_rows = _read_partition_rows(
        tmp_path / "silver" / "agent_state_intervals" / f"interval_date={START_DATE.isoformat()}"
    )
    assert len(state_rows) == counts["state_intervals"]
    assert all(row["interval_date"] == START_DATE for row in state_rows)


def test_interval_seconds_bound_and_date_match_all_days(tmp_path: Path) -> None:
    _generate_dataset(tmp_path)
    for run_date in ALL_DATES:
        run(run_date, str(tmp_path))

    for run_date in ALL_DATES:
        partition_dir = (
            tmp_path / "silver" / "agent_state_intervals" / f"interval_date={run_date.isoformat()}"
        )
        rows = _read_partition_rows(partition_dir)
        assert rows

        grouped: dict[tuple[int, datetime], int] = defaultdict(int)
        for row in rows:
            assert row["interval_date"] == row["interval_start"].date()
            assert row["interval_date"] == run_date
            grouped[(row["agent_id"], row["interval_start"])] += row["seconds"]

        for (agent_id, interval_start), total_seconds in grouped.items():
            assert 0 < total_seconds <= 900, (
                f"Invalid total seconds {total_seconds} for agent={agent_id} "
                f"interval_start={interval_start.isoformat()}"
            )


def test_midnight_crossing_events_from_previous_day_appear(tmp_path: Path) -> None:
    _generate_dataset(tmp_path)
    for run_date in ALL_DATES:
        run(run_date, str(tmp_path))

    crossing_rows: list[tuple[date, str]] = []
    for run_date in ALL_DATES[1:]:
        prev_date = run_date - timedelta(days=1)
        prev_events_path = (
            tmp_path / "bronze" / "agent_states" / f"dt={prev_date.isoformat()}" / "events.jsonl"
        )
        prev_day_event_ids: set[str] = set()
        for line in prev_events_path.read_text(encoding="utf-8").splitlines():
            try:
                payload = json.loads(line)
            except json.JSONDecodeError:
                continue
            start_raw = payload.get("start_ts") if isinstance(payload, dict) else None
            event_id = payload.get("event_id") if isinstance(payload, dict) else None
            if (
                isinstance(start_raw, str)
                and isinstance(event_id, str)
                and datetime.fromisoformat(start_raw).astimezone(UTC).date() == prev_date
            ):
                prev_day_event_ids.add(event_id)

        state_rows = _read_partition_rows(
            tmp_path / "silver" / "agent_state_intervals" / f"interval_date={run_date.isoformat()}"
        )
        for row in state_rows:
            if row["event_id"] in prev_day_event_ids:
                crossing_rows.append((run_date, row["event_id"]))

    assert crossing_rows, "Expected at least one Silver row sourced from a D-1 event"
