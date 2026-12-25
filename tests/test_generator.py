"""Contract tests for the synthetic WFM bronze data generator."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import uuid
from collections import Counter, defaultdict
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq
import pytest

AGENTS = 40
DAYS = 10
START_DATE = "2026-11-01"
SEED = 42

VALID_STATES = frozenset(
    {"Available", "On-Call", "ACW", "Break", "Lunch", "Training", "Offline"}
)
VALID_ACTIVITIES = frozenset({"Open", "Break", "Lunch", "Training", "Off"})
EVENT_KEYS = frozenset({"event_id", "agent_id", "state", "start_ts", "end_ts", "ingested_at"})
SCHEDULE_COLUMNS = frozenset({"agent_id", "start_ts", "end_ts", "activity"})
CHANGELOG_COLUMNS = frozenset({"agent_id", "name", "team", "site", "skill", "updated_at"})

# Tolerance for dirty-data injection rates (±0.5 percentage points).
# Note: with binomial sampling at N≈6k-12k events (40 agents x 10 days), SE for p=0.05 is
# ~0.22-0.28pp, so ±0.5pp is only ~1.8-2.3σ and could flake across seeds if injection isn't exact.
RATE_TOLERANCE = 0.005


def _run_generator(storage_root: Path, seed: int = SEED) -> None:
    env = os.environ.copy()
    env["WFM_STORAGE_ROOT"] = str(storage_root)
    cmd = [
        sys.executable,
        "-m",
        "wfm.generator.simulate",
        "--agents",
        str(AGENTS),
        "--days",
        str(DAYS),
        "--start",
        START_DATE,
        "--seed",
        str(seed),
    ]
    result = subprocess.run(cmd, env=env, capture_output=True, text=True, check=False)
    assert result.returncode == 0, (
        f"Generator exited with {result.returncode}\n"
        f"stdout:\n{result.stdout}\n"
        f"stderr:\n{result.stderr}"
    )


def _expected_dates() -> list[str]:
    start = date.fromisoformat(START_DATE)
    return [(start + timedelta(days=offset)).isoformat() for offset in range(DAYS)]


def _parse_utc_iso(value: Any) -> datetime:
    if not isinstance(value, str):
        raise TypeError(f"Expected ISO timestamp string, got {type(value).__name__}")
    dt = datetime.fromisoformat(value)
    if dt.tzinfo is None or dt.utcoffset() != timedelta(0):
        raise ValueError(f"Expected UTC timestamp, got {value!r}")
    return dt


def _to_utc_datetime(value: Any) -> datetime:
    if isinstance(value, datetime):
        if value.tzinfo is None or value.utcoffset() != timedelta(0):
            raise ValueError(f"Expected UTC datetime, got {value!r}")
        return value
    return _parse_utc_iso(value)


def _validate_event_record(record: Any) -> tuple[dict[str, Any], datetime, datetime | None, datetime]:
    if not isinstance(record, dict):
        raise TypeError("JSON value is not an object")
    if not EVENT_KEYS.issubset(record.keys()):
        raise ValueError(f"Missing keys: {EVENT_KEYS - set(record.keys())}")

    event_id = record["event_id"]
    if not isinstance(event_id, str):
        raise TypeError("event_id must be a string")
    uuid.UUID(event_id)

    agent_id = record["agent_id"]
    if isinstance(agent_id, bool) or not isinstance(agent_id, int):
        raise TypeError("agent_id must be an int")

    state = record["state"]
    if not isinstance(state, str) or state not in VALID_STATES:
        raise ValueError(f"Invalid state: {state!r}")

    start_ts = _parse_utc_iso(record["start_ts"])
    end_ts = None if record["end_ts"] is None else _parse_utc_iso(record["end_ts"])
    ingested_at = _parse_utc_iso(record["ingested_at"])
    return record, start_ts, end_ts, ingested_at


def _load_events(
    storage_root: Path,
) -> tuple[list[tuple[dict[str, Any], datetime, datetime | None, datetime]], int, int]:
    event_files = sorted((storage_root / "bronze" / "agent_states").glob("dt=*/events.jsonl"))
    for dt in _expected_dates():
        expected = storage_root / "bronze" / "agent_states" / f"dt={dt}" / "events.jsonl"
        assert expected.is_file(), f"Missing events file: {expected}"

    valid: list[tuple[dict[str, Any], datetime, datetime | None, datetime]] = []
    corrupt_count = 0
    total_lines = 0
    for path in event_files:
        for raw_line in path.read_text(encoding="utf-8").splitlines():
            total_lines += 1
            try:
                parsed = json.loads(raw_line)
                valid.append(_validate_event_record(parsed))
            except (json.JSONDecodeError, ValueError, TypeError):
                corrupt_count += 1
    assert total_lines > 0, "Generator produced no event lines"
    return valid, corrupt_count, total_lines


def _load_schedules(storage_root: Path) -> list[dict[str, Any]]:
    schedule_files = sorted((storage_root / "bronze" / "schedules").glob("dt=*/schedules.parquet"))
    for dt in _expected_dates():
        expected = storage_root / "bronze" / "schedules" / f"dt={dt}" / "schedules.parquet"
        assert expected.is_file(), f"Missing schedules file: {expected}"

    rows: list[dict[str, Any]] = []
    for path in schedule_files:
        table = pq.read_table(path)
        assert SCHEDULE_COLUMNS.issubset(set(table.column_names)), (
            f"Missing schedule columns in {path}: {SCHEDULE_COLUMNS - set(table.column_names)}"
        )
        rows.extend(table.to_pylist())
    assert rows, "Generator produced no schedule rows"
    return rows


def test_generator_is_deterministic(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    run_a = tmp_path / "run_a"
    run_b = tmp_path / "run_b"

    monkeypatch.setenv("WFM_STORAGE_ROOT", str(run_a))
    _run_generator(run_a, seed=SEED)

    monkeypatch.setenv("WFM_STORAGE_ROOT", str(run_b))
    _run_generator(run_b, seed=SEED)

    files_a = sorted(p.relative_to(run_a) for p in (run_a / "bronze").rglob("*") if p.is_file())
    files_b = sorted(p.relative_to(run_b) for p in (run_b / "bronze").rglob("*") if p.is_file())
    assert files_a, "No bronze files generated"
    assert files_a == files_b, "Generated file trees differ across identical seeds"

    names = {p.name for p in files_a}
    assert {"events.jsonl", "schedules.parquet", "agents_changelog.parquet"}.issubset(names)

    for rel_path in files_a:
        assert (run_a / rel_path).read_bytes() == (run_b / rel_path).read_bytes(), (
            f"File differs across identical seeds: {rel_path}"
        )


def test_dirty_data_rates_within_tolerance(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("WFM_STORAGE_ROOT", str(tmp_path))
    _run_generator(tmp_path)

    valid_events, corrupt_count, total_lines = _load_events(tmp_path)
    assert valid_events, "No valid events parsed"

    corrupt_rate = corrupt_count / total_lines
    assert abs(corrupt_rate - 0.01) <= RATE_TOLERANCE, (
        f"Corrupt rate {corrupt_rate:.4%} outside 1% ± {RATE_TOLERANCE:.2%} "
        f"({corrupt_count}/{total_lines})"
    )

    id_counts = Counter(record["event_id"] for record, _, _, _ in valid_events)
    dup_count = sum(count - 1 for count in id_counts.values())
    dup_rate = dup_count / len(valid_events)
    assert abs(dup_rate - 0.05) <= RATE_TOLERANCE, (
        f"Duplicate rate {dup_rate:.4%} outside 5% ± {RATE_TOLERANCE:.2%} "
        f"({dup_count}/{len(valid_events)})"
    )

    ingested_by_id: dict[str, list[datetime]] = defaultdict(list)
    for record, _, _, ingested_at in valid_events:
        ingested_by_id[record["event_id"]].append(ingested_at)
    for event_id, timestamps in ingested_by_id.items():
        if len(timestamps) > 1:
            assert max(timestamps) > min(timestamps), (
                f"Duplicate event_id {event_id} lacks a later ingested_at timestamp"
            )

    null_end_count = sum(1 for _, _, end_ts, _ in valid_events if end_ts is None)
    null_end_rate = null_end_count / len(valid_events)
    assert abs(null_end_rate - 0.02) <= RATE_TOLERANCE, (
        f"Null end_ts rate {null_end_rate:.4%} outside 2% ± {RATE_TOLERANCE:.2%} "
        f"({null_end_count}/{len(valid_events)})"
    )


def test_contains_midnight_crossing_shift(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("WFM_STORAGE_ROOT", str(tmp_path))
    _run_generator(tmp_path)

    schedule_rows = _load_schedules(tmp_path)
    schedule_crosses = any(
        _to_utc_datetime(row["start_ts"]).date() != _to_utc_datetime(row["end_ts"]).date()
        for row in schedule_rows
    )
    if schedule_crosses:
        return

    valid_events, _, _ = _load_events(tmp_path)
    event_crosses = any(
        end_ts is not None and start_ts.date() != end_ts.date()
        for _, start_ts, end_ts, _ in valid_events
    )
    assert event_crosses, "Expected at least one shift or state event crossing 00:00 UTC"


def test_schedules_align_to_15_min_utc_boundaries(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("WFM_STORAGE_ROOT", str(tmp_path))
    _run_generator(tmp_path)

    for row in _load_schedules(tmp_path):
        assert row["activity"] in VALID_ACTIVITIES, f"Invalid activity: {row['activity']!r}"
        start_ts = _to_utc_datetime(row["start_ts"])
        end_ts = _to_utc_datetime(row["end_ts"])
        assert end_ts > start_ts, f"Expected end_ts > start_ts, got {start_ts} -> {end_ts}"
        for label, ts in (("start_ts", start_ts), ("end_ts", end_ts)):
            assert ts.minute % 15 == 0 and ts.second == 0 and ts.microsecond == 0, (
                f"Schedule {label} not on 15-min UTC boundary: {ts.isoformat()}"
            )


def test_agents_changelog_coverage_and_updates(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("WFM_STORAGE_ROOT", str(tmp_path))
    _run_generator(tmp_path)

    changelog_path = tmp_path / "bronze" / "agents" / "agents_changelog.parquet"
    assert changelog_path.is_file(), f"Missing changelog file: {changelog_path}"

    table = pq.read_table(changelog_path)
    assert CHANGELOG_COLUMNS.issubset(set(table.column_names)), (
        f"Missing changelog columns: {CHANGELOG_COLUMNS - set(table.column_names)}"
    )
    rows = table.to_pylist()
    assert rows, "agents_changelog.parquet is empty"

    rows_by_agent: dict[int, list[dict[str, Any]]] = defaultdict(list)
    for row in rows:
        _to_utc_datetime(row["updated_at"])
        rows_by_agent[row["agent_id"]].append(row)

    changelog_agents = set(rows_by_agent.keys())
    assert len(changelog_agents) == AGENTS, (
        f"Expected {AGENTS} distinct agents in changelog, got {len(changelog_agents)}"
    )

    schedule_agents = {row["agent_id"] for row in _load_schedules(tmp_path)}
    event_agents = {record["agent_id"] for record, _, _, _ in _load_events(tmp_path)[0]}
    missing_agents = (schedule_agents | event_agents) - changelog_agents
    assert not missing_agents, f"Agents missing from changelog: {sorted(missing_agents)}"

    multi_row_agents = [aid for aid, agent_rows in rows_by_agent.items() if len(agent_rows) > 1]
    assert multi_row_agents, "Expected some agents to have multiple changelog rows"

    changed_team_or_skill = [
        aid
        for aid in multi_row_agents
        if len({(r["team"], r["skill"]) for r in rows_by_agent[aid]}) > 1
    ]
    assert changed_team_or_skill, "Expected some agents to change team or skill"
