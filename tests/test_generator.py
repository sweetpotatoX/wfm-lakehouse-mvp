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

from wfm.generator.simulate import simulate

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


def _load_working_shifts(
    storage_root: Path,
) -> dict[tuple[int, str], tuple[datetime, datetime, list[dict[str, Any]]]]:
    shifts: dict[tuple[int, str], tuple[datetime, datetime, list[dict[str, Any]]]] = {}
    for path in sorted((storage_root / "bronze" / "schedules").glob("dt=*/schedules.parquet")):
        dt_str = path.parent.name.split("=", 1)[1]
        by_agent: dict[int, list[dict[str, Any]]] = defaultdict(list)
        for row in pq.read_table(path).to_pylist():
            by_agent[row["agent_id"]].append(row)
        for agent_id, agent_rows in by_agent.items():
            agent_rows.sort(key=lambda r: _to_utc_datetime(r["start_ts"]))
            if agent_rows[0]["activity"] == "Off":
                continue
            shifts[(agent_id, dt_str)] = (
                _to_utc_datetime(agent_rows[0]["start_ts"]),
                _to_utc_datetime(agent_rows[-1]["end_ts"]),
                agent_rows,
            )
    return shifts


def _load_events_unchecked(
    storage_root: Path,
) -> dict[int, list[tuple[str, datetime, datetime | None]]]:
    by_agent: dict[int, list[tuple[str, datetime, datetime | None]]] = defaultdict(list)
    seen: set[str] = set()
    for path in sorted((storage_root / "bronze" / "agent_states").glob("dt=*/events.jsonl")):
        for raw_line in path.read_text(encoding="utf-8").splitlines():
            try:
                rec, start_ts, end_ts, _ = _validate_event_record(json.loads(raw_line))
            except (json.JSONDecodeError, ValueError, TypeError):
                continue
            if rec["event_id"] in seen:
                continue
            seen.add(rec["event_id"])
            by_agent[rec["agent_id"]].append((rec["state"], start_ts, end_ts))
    for agent_events in by_agent.values():
        agent_events.sort(key=lambda e: e[1])
    return by_agent


def test_shift_utc_start_date_matches_partition(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("WFM_STORAGE_ROOT", str(tmp_path))
    _run_generator(tmp_path)

    for path in sorted((tmp_path / "bronze" / "schedules").glob("dt=*/schedules.parquet")):
        dt_str = path.parent.name.split("=", 1)[1]
        min_start_by_agent: dict[int, datetime] = {}
        for row in pq.read_table(path).to_pylist():
            start_ts = _to_utc_datetime(row["start_ts"])
            agent_id = row["agent_id"]
            if agent_id not in min_start_by_agent or start_ts < min_start_by_agent[agent_id]:
                min_start_by_agent[agent_id] = start_ts
        assert min_start_by_agent, f"Empty schedule partition: {dt_str}"
        for agent_id, shift_start in min_start_by_agent.items():
            assert shift_start.date().isoformat() == dt_str, (
                f"Agent {agent_id} start {shift_start.isoformat()} != partition {dt_str}"
            )


def test_nyc_dst_shifts_utc_start_hour(tmp_path: Path) -> None:
    simulate(
        num_agents=AGENTS,
        days=3,
        start_date=date(2026, 10, 31),
        seed=SEED,
        storage_root=str(tmp_path),
    )
    changelog = pq.read_table(
        tmp_path / "bronze" / "agents" / "agents_changelog.parquet"
    ).to_pylist()
    nyc_agents = {row["agent_id"] for row in changelog if row["site"] == "NYC"}
    assert nyc_agents, "Expected at least one NYC agent"

    shifts = _load_working_shifts(tmp_path)
    for agent_id in sorted(nyc_agents):
        oct31_start, _, _ = shifts[(agent_id, "2026-10-31")]
        nov02_start, _, _ = shifts[(agent_id, "2026-11-02")]
        assert nov02_start.hour == oct31_start.hour + 1, (
            f"NYC agent {agent_id} DST shift expected +1h: "
            f"{oct31_start.isoformat()} -> {nov02_start.isoformat()}"
        )


def test_overtime_shifts_exist(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("WFM_STORAGE_ROOT", str(tmp_path))
    _run_generator(tmp_path)

    shifts = _load_working_shifts(tmp_path)
    events_by_agent = _load_events_unchecked(tmp_path)

    overtime_shifts = 0
    for (agent_id, _dt_str), (_ws, we, _rows) in shifts.items():
        ot_cutoff = we + timedelta(hours=2)
        if any(
            we <= start_ts < ot_cutoff and state != "Offline"
            for state, start_ts, _ in events_by_agent[agent_id]
        ):
            overtime_shifts += 1
    assert overtime_shifts > 0, "Expected at least one overtime shift with non-Offline post-shift events"


def test_absence_rate_and_team_deviation_spread(tmp_path: Path) -> None:
    simulate(
        num_agents=100,
        days=15,
        start_date=date(2026, 11, 1),
        seed=SEED,
        storage_root=str(tmp_path),
    )
    shifts = _load_working_shifts(tmp_path)
    events_by_agent = _load_events_unchecked(tmp_path)

    changelog_rows = pq.read_table(
        tmp_path / "bronze" / "agents" / "agents_changelog.parquet"
    ).to_pylist()
    cl_by_agent: dict[int, list[dict[str, Any]]] = defaultdict(list)
    for row in changelog_rows:
        cl_by_agent[row["agent_id"]].append(row)
    for agent_rows in cl_by_agent.values():
        agent_rows.sort(key=lambda r: _to_utc_datetime(r["updated_at"]))

    def _effective_team(agent_id: int, ts: datetime) -> str:
        team = cl_by_agent[agent_id][0]["team"]
        for row in cl_by_agent[agent_id]:
            if _to_utc_datetime(row["updated_at"]) <= ts:
                team = row["team"]
        return team

    open_states = frozenset({"Available", "On-Call", "ACW"})
    absent_shifts = 0
    team_scheduled: dict[str, float] = defaultdict(float)
    team_in_adherence: dict[str, float] = defaultdict(float)

    for (agent_id, _dt_str), (ws, we, seg_rows) in shifts.items():
        window_end = we + timedelta(hours=2)
        agent_events = events_by_agent[agent_id]
        shift_events = [
            (idx, ev) for idx, ev in enumerate(agent_events) if ws <= ev[1] < window_end
        ]
        team = _effective_team(agent_id, ws)
        sched_secs = sum(
            (_to_utc_datetime(r["end_ts"]) - _to_utc_datetime(r["start_ts"])).total_seconds()
            for r in seg_rows
        )
        team_scheduled[team] += sched_secs

        if not shift_events:
            absent_shifts += 1
            continue

        resolved: list[tuple[str, datetime, datetime]] = []
        for idx, (state, start_ts, end_ts) in shift_events:
            next_start = agent_events[idx + 1][1] if idx + 1 < len(agent_events) else None
            if end_ts is None:
                eff_end = min(we, next_start) if next_start is not None else we
            else:
                eff_end = min(end_ts, next_start) if next_start is not None else end_ts
            if eff_end > start_ts:
                resolved.append((state, start_ts, eff_end))

        in_adh = 0.0
        for row in seg_rows:
            activity = row["activity"]
            seg_s = _to_utc_datetime(row["start_ts"])
            seg_e = _to_utc_datetime(row["end_ts"])
            valid_states = open_states if activity == "Open" else frozenset({activity})
            for state, ev_s, ev_e in resolved:
                if state in valid_states:
                    ov_s = max(seg_s, ev_s)
                    ov_e = min(seg_e, ev_e)
                    if ov_e > ov_s:
                        in_adh += (ov_e - ov_s).total_seconds()
        team_in_adherence[team] += in_adh

    absence_rate = absent_shifts / len(shifts)
    assert abs(absence_rate - 0.03) <= 0.015, (
        f"Absence rate {absence_rate:.2%} outside 3% ± 1.5pp ({absent_shifts}/{len(shifts)})"
    )

    t1_dev = 1.0 - team_in_adherence["Support-Tier1"] / team_scheduled["Support-Tier1"]
    ent_dev = 1.0 - team_in_adherence["Enterprise"] / team_scheduled["Enterprise"]
    assert t1_dev > ent_dev, (
        f"Expected Support-Tier1 deviation ({t1_dev:.2%}) > Enterprise ({ent_dev:.2%})"
    )
