"""Synthetic WFM event simulation entrypoint."""

from __future__ import annotations

import argparse
import json
import os
import random
import uuid
from collections import defaultdict
from datetime import UTC, date, datetime, timedelta
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from wfm.storage import ensure_parent_dir, get_fs, join_fs_path

STATES = ("Available", "On-Call", "ACW", "Break", "Lunch", "Training", "Offline")
ACTIVITIES = ("Open", "Break", "Lunch", "Training", "Off")

TEAMS = ("Support-Tier1", "Support-Tier2", "Billing", "Retention", "Enterprise")
SITES = ("NYC", "LDN", "BER", "MAN", "SGP")
SKILLS = ("Voice-EN", "Voice-ES", "Chat-Tech", "Email-Billing", "VIP-Escalation")

FIRST_NAMES = (
    "Alex",
    "Jordan",
    "Taylor",
    "Morgan",
    "Casey",
    "Riley",
    "Jamie",
    "Avery",
    "Quinn",
    "Skyler",
)
LAST_NAMES = (
    "Chen",
    "Patel",
    "Garcia",
    "Kim",
    "Smith",
    "Johnson",
    "Nguyen",
    "Brown",
    "Davis",
    "Miller",
)

CORRUPT_TEMPLATES = (
    "{not valid json",
    '{"event_id": "only-one-key"}',
    (
        '{"event_id": "00000000-0000-4000-8000-000000000001", "agent_id": "bad", '
        '"state": "Available", "start_ts": "2026-11-01T08:00:00+00:00", '
        '"end_ts": null, "ingested_at": "2026-11-01T08:01:00+00:00"}'
    ),
    (
        '{"event_id": "00000000-0000-4000-8000-000000000002", "agent_id": 1, '
        '"state": "UnknownState", "start_ts": "2026-11-01T08:00:00+00:00", '
        '"end_ts": null, "ingested_at": "2026-11-01T08:01:00+00:00"}'
    ),
)

SCHEDULE_SCHEMA = pa.schema(
    [
        ("agent_id", pa.int64()),
        ("start_ts", pa.timestamp("us", tz="UTC")),
        ("end_ts", pa.timestamp("us", tz="UTC")),
        ("activity", pa.string()),
    ]
)

CHANGELOG_SCHEMA = pa.schema(
    [
        ("agent_id", pa.int64()),
        ("name", pa.string()),
        ("team", pa.string()),
        ("site", pa.string()),
        ("skill", pa.string()),
        ("updated_at", pa.timestamp("us", tz="UTC")),
    ]
)


def _deterministic_uuid(rng: random.Random) -> str:
    return str(uuid.UUID(int=rng.getrandbits(128), version=4))


def _build_agents(
    num_agents: int,
    start_date: date,
    days: int,
    rng: random.Random,
) -> tuple[list[dict[str, Any]], set[int], list[dict[str, Any]]]:
    start_utc = datetime(start_date.year, start_date.month, start_date.day, 0, 0, tzinfo=UTC)
    agents: list[dict[str, Any]] = []
    changelog_rows: list[dict[str, Any]] = []

    n_night = max(1, round(0.125 * num_agents))
    night_agents = set(rng.sample(range(1, num_agents + 1), min(n_night, num_agents)))
    day_shift_hours = (8, 12, 14)

    for agent_id in range(1, num_agents + 1):
        first = FIRST_NAMES[(agent_id - 1) % len(FIRST_NAMES)]
        last = LAST_NAMES[((agent_id - 1) // len(FIRST_NAMES) + agent_id) % len(LAST_NAMES)]
        name = f"{first} {last}"
        team = rng.choice(TEAMS)
        site = rng.choice(SITES)
        skill = rng.choice(SKILLS)
        init_updated = start_utc - timedelta(days=rng.randint(1, 30))

        shift_hour = 20 if agent_id in night_agents else day_shift_hours[agent_id % len(day_shift_hours)]
        agents.append(
            {
                "agent_id": agent_id,
                "name": name,
                "team": team,
                "site": site,
                "skill": skill,
                "shift_hour": shift_hour,
            }
        )
        changelog_rows.append(
            {
                "agent_id": agent_id,
                "name": name,
                "team": team,
                "site": site,
                "skill": skill,
                "updated_at": init_updated,
            }
        )

    n_changed = max(1, round(0.10 * num_agents))
    changed_ids = rng.sample(range(1, num_agents + 1), min(n_changed, num_agents))
    max_day_offset = max(0, days - 1)
    for agent_id in changed_ids:
        agent = agents[agent_id - 1]
        other_teams = [t for t in TEAMS if t != agent["team"]]
        other_skills = [s for s in SKILLS if s != agent["skill"]]
        new_team = rng.choice(other_teams)
        new_skill = rng.choice(other_skills)
        change_ts = start_utc + timedelta(
            days=rng.randint(0, max_day_offset),
            hours=rng.randint(8, 17),
            minutes=rng.choice((0, 15, 30, 45)),
        )
        changelog_rows.append(
            {
                "agent_id": agent_id,
                "name": agent["name"],
                "team": new_team,
                "site": agent["site"],
                "skill": new_skill,
                "updated_at": change_ts,
            }
        )

    changelog_rows.sort(key=lambda r: (r["updated_at"], r["agent_id"]))
    return agents, night_agents, changelog_rows


def _build_shift_segments(
    shift_start: datetime,
    include_training: bool,
) -> list[tuple[datetime, datetime, str]]:
    """Build 15-minute aligned schedule segments spanning an 8.5h shift."""
    # Segments: 2h Open, 15m Break, 2h30m Open/Training (crosses 00:00 UTC for 20:00 shifts),
    # 30m Lunch, 1h30m Open, 15m Break, 1h30m Open.
    offsets: list[tuple[int, int, str]] = [
        (0, 120, "Open"),
        (120, 135, "Break"),
    ]
    if include_training:
        offsets.extend([(135, 165, "Training"), (165, 285, "Open")])
    else:
        offsets.append((135, 285, "Open"))
    offsets.extend(
        [
            (285, 315, "Lunch"),
            (315, 405, "Open"),
            (405, 420, "Break"),
            (420, 510, "Open"),
        ]
    )
    return [
        (shift_start + timedelta(minutes=s), shift_start + timedelta(minutes=e), activity)
        for s, e, activity in offsets
    ]


def _make_event(
    agent_id: int,
    state: str,
    start_ts: datetime,
    end_ts: datetime,
    rng: random.Random,
) -> dict[str, Any]:
    ingested_at = end_ts + timedelta(seconds=rng.randint(1, 30))
    return {
        "event_id": _deterministic_uuid(rng),
        "agent_id": agent_id,
        "state": state,
        "start_ts": start_ts,
        "end_ts": end_ts,
        "ingested_at": ingested_at,
    }


def _generate_shift_events(
    agent_id: int,
    segments: list[tuple[datetime, datetime, str]],
    rng: random.Random,
) -> list[dict[str, Any]]:
    events: list[dict[str, Any]] = []
    for seg_start, seg_end, activity in segments:
        if activity in ("Break", "Lunch", "Training"):
            events.append(_make_event(agent_id, activity, seg_start, seg_end, rng))
            continue

        if activity == "Off":
            events.append(_make_event(agent_id, "Offline", seg_start, seg_end, rng))
            continue

        cursor = seg_start
        while cursor < seg_end:
            avail_secs = rng.randint(60, 300)
            avail_end = min(cursor + timedelta(seconds=avail_secs), seg_end)
            events.append(_make_event(agent_id, "Available", cursor, avail_end, rng))
            cursor = avail_end
            if cursor >= seg_end:
                break

            call_secs = rng.randint(180, 540)
            call_end = min(cursor + timedelta(seconds=call_secs), seg_end)
            events.append(_make_event(agent_id, "On-Call", cursor, call_end, rng))
            cursor = call_end
            if cursor >= seg_end:
                break

            acw_secs = rng.randint(45, 180)
            acw_end = min(cursor + timedelta(seconds=acw_secs), seg_end)
            events.append(_make_event(agent_id, "ACW", cursor, acw_end, rng))
            cursor = acw_end

    if segments and segments[-1][2] != "Off":
        shift_end = segments[-1][1]
        events.append(
            _make_event(
                agent_id,
                "Offline",
                shift_end,
                shift_end + timedelta(minutes=rng.randint(5, 15)),
                rng,
            )
        )
    return events


def _inject_dirty_data(
    base_records: list[tuple[str, dict[str, Any]]],
    date_strs: list[str],
    rng: random.Random,
) -> dict[str, list[str]]:
    # 1. ~3% overlapping events within the same shift and agent.
    n_base = len(base_records)
    overlap_candidates = [
        idx
        for idx in range(1, n_base)
        if base_records[idx][0] == base_records[idx - 1][0]
        and base_records[idx][1]["agent_id"] == base_records[idx - 1][1]["agent_id"]
        and (base_records[idx][1]["end_ts"] - base_records[idx][1]["start_ts"]).total_seconds()
        > 60
    ]
    n_overlap = min(round(0.03 * n_base), len(overlap_candidates))
    for idx in rng.sample(overlap_candidates, n_overlap):
        rec = base_records[idx][1]
        prev_start = base_records[idx - 1][1]["start_ts"]
        prev_end = base_records[idx - 1][1]["end_ts"]
        overlap_secs = rng.randint(15, 90)
        new_start = max(
            prev_start + timedelta(seconds=1),
            prev_end - timedelta(seconds=overlap_secs),
        )
        if new_start < rec["end_ts"]:
            rec["start_ts"] = new_start

    # 2. Exact 5% duplicate event_ids with strictly later ingested_at.
    all_valid: list[tuple[str, dict[str, Any]]] = list(base_records)
    n_dup = round(0.05 * n_base / 0.95)
    for dt_str, orig in rng.sample(base_records, min(n_dup, n_base)):
        dup = dict(orig)
        dup["ingested_at"] = orig["ingested_at"] + timedelta(seconds=rng.randint(15, 300))
        all_valid.append((dt_str, dup))

    # 3. Exact 2% null end_ts across valid events.
    n_valid = len(all_valid)
    n_null = round(0.02 * n_valid)
    for idx in rng.sample(range(n_valid), min(n_null, n_valid)):
        all_valid[idx][1]["end_ts"] = None

    lines_by_dt: dict[str, list[str]] = defaultdict(list)
    for dt_str, rec in all_valid:
        payload = {
            "event_id": rec["event_id"],
            "agent_id": rec["agent_id"],
            "state": rec["state"],
            "start_ts": rec["start_ts"].isoformat(),
            "end_ts": None if rec["end_ts"] is None else rec["end_ts"].isoformat(),
            "ingested_at": rec["ingested_at"].isoformat(),
        }
        lines_by_dt[dt_str].append(json.dumps(payload))

    # 4. Exact 1% corrupt lines across total lines.
    n_corrupt = round(0.01 * n_valid / 0.99)
    for _ in range(n_corrupt):
        dt_str = rng.choice(date_strs)
        corrupt_line = rng.choice(CORRUPT_TEMPLATES)
        day_lines = lines_by_dt[dt_str]
        insert_pos = rng.randint(0, len(day_lines))
        day_lines.insert(insert_pos, corrupt_line)

    return lines_by_dt


def simulate(
    num_agents: int,
    days: int,
    start_date: date,
    seed: int,
    storage_root: str,
) -> None:
    """Generate synthetic WFM bronze events, schedules, and agent changelog."""
    rng = random.Random(seed)
    fs, base_path = get_fs(storage_root)

    agents, _night_agents, changelog_rows = _build_agents(num_agents, start_date, days, rng)

    changelog_path = join_fs_path(fs, base_path, "bronze", "agents", "agents_changelog.parquet")
    ensure_parent_dir(fs, changelog_path)
    changelog_table = pa.Table.from_pylist(changelog_rows, schema=CHANGELOG_SCHEMA)
    pq.write_table(changelog_table, changelog_path, filesystem=fs)

    date_strs: list[str] = []
    base_records: list[tuple[str, dict[str, Any]]] = []

    for day_idx in range(days):
        shift_date = start_date + timedelta(days=day_idx)
        dt_str = shift_date.isoformat()
        date_strs.append(dt_str)
        day_utc = datetime(shift_date.year, shift_date.month, shift_date.day, 0, 0, tzinfo=UTC)

        schedule_rows: list[dict[str, Any]] = []
        for agent in agents:
            agent_id = agent["agent_id"]
            shift_start = day_utc + timedelta(hours=agent["shift_hour"])
            is_off_day = days >= 5 and day_idx > 0 and (day_idx + agent_id) % 7 in (5, 6)

            if is_off_day:
                segments = [(shift_start, shift_start + timedelta(hours=8), "Off")]
            else:
                include_training = (day_idx + agent_id) % 5 == 0
                segments = _build_shift_segments(shift_start, include_training=include_training)

            for seg_start, seg_end, activity in segments:
                schedule_rows.append(
                    {
                        "agent_id": agent_id,
                        "start_ts": seg_start,
                        "end_ts": seg_end,
                        "activity": activity,
                    }
                )

            for ev in _generate_shift_events(agent_id, segments, rng):
                base_records.append((dt_str, ev))

        schedule_path = join_fs_path(
            fs, base_path, "bronze", "schedules", f"dt={dt_str}", "schedules.parquet"
        )
        ensure_parent_dir(fs, schedule_path)
        schedule_table = pa.Table.from_pylist(schedule_rows, schema=SCHEDULE_SCHEMA)
        pq.write_table(schedule_table, schedule_path, filesystem=fs)

    lines_by_dt = _inject_dirty_data(base_records, date_strs, rng)
    for dt_str in date_strs:
        events_path = join_fs_path(
            fs, base_path, "bronze", "agent_states", f"dt={dt_str}", "events.jsonl"
        )
        ensure_parent_dir(fs, events_path)
        content = ("\n".join(lines_by_dt[dt_str]) + "\n").encode("utf-8")
        with fs.open_output_stream(events_path) as out:
            out.write(content)


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Simulate synthetic WFM bronze data.")
    parser.add_argument("--agents", type=int, default=40, help="Number of agents to simulate.")
    parser.add_argument("--days", type=int, default=10, help="Number of days to simulate.")
    parser.add_argument(
        "--start",
        type=date.fromisoformat,
        default=date(2026, 11, 1),
        help="Start date (YYYY-MM-DD).",
    )
    parser.add_argument("--seed", type=int, default=42, help="Random seed.")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> None:
    """CLI entrypoint for synthetic WFM data generation."""
    args = _parse_args(argv)
    storage_root = os.environ.get("WFM_STORAGE_ROOT", "./data")
    simulate(
        num_agents=args.agents,
        days=args.days,
        start_date=args.start,
        seed=args.seed,
        storage_root=storage_root,
    )


if __name__ == "__main__":
    main()
