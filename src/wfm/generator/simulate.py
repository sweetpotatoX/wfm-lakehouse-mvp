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
from zoneinfo import ZoneInfo

import pyarrow as pa
import pyarrow.parquet as pq

from wfm.storage import ensure_parent_dir, get_fs, join_fs_path

STATES = ("Available", "On-Call", "ACW", "Break", "Lunch", "Training", "Offline")
ACTIVITIES = ("Open", "Break", "Lunch", "Training", "Off")

TEAMS = ("Support-Tier1", "Support-Tier2", "Billing", "Retention", "Enterprise")
SITES = ("NYC", "LDN", "BER", "MAN", "SGP")
SITE_TZ = {
    "NYC": "America/New_York",
    "LDN": "Europe/London",
    "BER": "Europe/Berlin",
    "MAN": "Asia/Manila",
    "SGP": "Asia/Singapore",
}
# Site-local shift start hours chosen so UTC start stays within 01:00..21:00 across DST states,
# and NYC 14:00 local (18:00/19:00 UTC + 8.5h) crosses 00:00 UTC year-round.
SITE_LOCAL_SHIFT_HOURS: dict[str, tuple[int, ...]] = {
    "NYC": (7, 9, 11, 14),
    "LDN": (7, 9, 12, 16),
    "BER": (7, 9, 12, 16),
    "MAN": (9, 12, 15, 19),
    "SGP": (9, 12, 15, 19),
}
SKILLS = ("Voice-EN", "Voice-ES", "Chat-Tech", "Email-Billing", "VIP-Escalation")

TEAM_DEVIATION_MULT: dict[str, float] = {
    "Enterprise": 0.45,
    "Support-Tier2": 0.70,
    "Retention": 0.95,
    "Billing": 1.15,
    "Support-Tier1": 1.60,
}
PERSONAS: tuple[tuple[str, float, float], ...] = (
    ("reliable", 0.60, 0.55),
    ("average", 0.30, 1.10),
    ("chronic", 0.10, 2.20),
)
# Tuned so 30-day fleet adherence lands ~86-90%, median agent-day ~88-92%,
# team spread >= 7 pp, full-day absence stays near 3%, and deviations are
# distributed across Open segments rather than concentrated at shift close.
BASE_ABSENCE_PROB = 0.036
MAX_ABSENCE_PROB = 0.12
BASE_LATE_PROB = 0.35
BASE_OVERRUN_PROB = 0.48
BASE_EARLY_PROB = 0.20
BASE_MID_SHIFT_AUX_PROB = 0.95
MID_SHIFT_AUX_TWO_PROB = 0.70
MID_SHIFT_AUX_BREAK_PROB = 0.80
MAX_DEVIATION_PROB = 0.95
OVERTIME_PROB = 0.08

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


def _resolve_shift_start_utc(shift_date: date, local_hour: int, tz_name: str) -> datetime:
    """Resolve a site-local shift start hour to a UTC datetime on shift_date."""
    tz = ZoneInfo(tz_name)
    for day_offset in (0, -1, 1):
        candidate = shift_date + timedelta(days=day_offset)
        local_dt = datetime(
            candidate.year, candidate.month, candidate.day, local_hour, 0, tzinfo=tz
        )
        utc_dt = local_dt.astimezone(UTC)
        if utc_dt.date() == shift_date:
            return utc_dt
    raise ValueError(
        f"Could not resolve {tz_name} {local_hour:02d}:00 to UTC date {shift_date.isoformat()}"
    )


def _pick_persona(rng: random.Random) -> tuple[str, float]:
    """Deterministically assign an agent adherence persona and deviation multiplier."""
    roll = rng.random()
    cumulative = 0.0
    for name, weight, mult in PERSONAS:
        cumulative += weight
        if roll < cumulative:
            return name, mult
    return PERSONAS[-1][0], PERSONAS[-1][2]


def _build_agents(
    num_agents: int,
    start_date: date,
    days: int,
    rng: random.Random,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    start_utc = datetime(start_date.year, start_date.month, start_date.day, 0, 0, tzinfo=UTC)
    agents: list[dict[str, Any]] = []
    changelog_rows: list[dict[str, Any]] = []

    for agent_id in range(1, num_agents + 1):
        first = FIRST_NAMES[(agent_id - 1) % len(FIRST_NAMES)]
        last = LAST_NAMES[((agent_id - 1) // len(FIRST_NAMES) + agent_id) % len(LAST_NAMES)]
        name = f"{first} {last}"
        team = rng.choice(TEAMS)
        site = SITES[(agent_id - 1) % len(SITES)]
        skill = rng.choice(SKILLS)
        init_updated = start_utc - timedelta(days=rng.randint(1, 30))

        local_hours = SITE_LOCAL_SHIFT_HOURS[site]
        local_shift_hour = local_hours[((agent_id - 1) // len(SITES)) % len(local_hours)]
        persona, persona_mult = _pick_persona(rng)
        agents.append(
            {
                "agent_id": agent_id,
                "name": name,
                "team": team,
                "site": site,
                "skill": skill,
                "local_shift_hour": local_shift_hour,
                "persona": persona,
                "persona_mult": persona_mult,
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
    return agents, changelog_rows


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


def _generate_open_events(
    agent_id: int,
    start: datetime,
    end: datetime,
    rng: random.Random,
) -> list[dict[str, Any]]:
    """Emit contiguous Available/On-Call/ACW events covering [start, end)."""
    events: list[dict[str, Any]] = []
    cursor = start
    while cursor < end:
        avail_end = min(cursor + timedelta(seconds=rng.randint(60, 300)), end)
        events.append(_make_event(agent_id, "Available", cursor, avail_end, rng))
        cursor = avail_end
        if cursor >= end:
            break

        call_end = min(cursor + timedelta(seconds=rng.randint(180, 540)), end)
        events.append(_make_event(agent_id, "On-Call", cursor, call_end, rng))
        cursor = call_end
        if cursor >= end:
            break

        acw_end = min(cursor + timedelta(seconds=rng.randint(45, 180)), end)
        events.append(_make_event(agent_id, "ACW", cursor, acw_end, rng))
        cursor = acw_end
    return events


def _plan_mid_shift_aux(
    start: datetime,
    end: datetime,
    rng: random.Random,
    deviation_mult: float,
) -> list[tuple[str, datetime, datetime]]:
    """Plan 1-2 brief Break/Offline interruptions strictly inside [start, end)."""
    if deviation_mult <= 0.0:
        return []
    span_s = int((end - start).total_seconds())
    if span_s < 900:
        return []
    if rng.random() >= min(MAX_DEVIATION_PROB, BASE_MID_SHIFT_AUX_PROB * deviation_mult):
        return []

    count = (2 if rng.random() < MID_SHIFT_AUX_TWO_PROB else 1) if span_s >= 1800 else 1
    margin_s = 60
    planned: list[tuple[str, datetime, datetime]] = []
    for slot_idx in range(count):
        slot_start_s = (slot_idx * span_s) // count
        slot_end_s = ((slot_idx + 1) * span_s) // count
        slot_len_s = slot_end_s - slot_start_s
        max_dur_s = slot_len_s - 2 * margin_s
        if max_dur_s < 240:
            continue
        dur_s = min(rng.randint(5, 12) * 60, max_dur_s)
        offset_s = rng.randint(margin_s, slot_len_s - margin_s - dur_s)
        aux_start = start + timedelta(seconds=slot_start_s + offset_s)
        aux_end = aux_start + timedelta(seconds=dur_s)
        aux_state = "Break" if rng.random() < MID_SHIFT_AUX_BREAK_PROB else "Offline"
        planned.append((aux_state, aux_start, aux_end))
    return planned


def _generate_shift_events(
    agent_id: int,
    segments: list[tuple[datetime, datetime, str]],
    rng: random.Random,
    deviation_mult: float = 0.0,
) -> list[dict[str, Any]]:
    if not segments:
        return []

    if segments[-1][2] == "Off":
        return [_make_event(agent_id, "Offline", s, e, rng) for s, e, _ in segments]

    shift_end = segments[-1][1]
    if deviation_mult > 0.0 and rng.random() < min(
        MAX_ABSENCE_PROB, BASE_ABSENCE_PROB * deviation_mult
    ):
        return []

    late_min = (
        rng.randint(4, 15)
        if deviation_mult > 0.0
        and rng.random() < min(MAX_DEVIATION_PROB, BASE_LATE_PROB * deviation_mult)
        else 0
    )
    overtime_min = (
        rng.randint(15, 60)
        if deviation_mult > 0.0 and rng.random() < OVERTIME_PROB
        else 0
    )
    early_leave_min = (
        rng.randint(10, 25)
        if deviation_mult > 0.0
        and overtime_min == 0
        and rng.random() < min(MAX_DEVIATION_PROB, BASE_EARLY_PROB * deviation_mult)
        else 0
    )
    early_end = shift_end - timedelta(minutes=early_leave_min) if early_leave_min > 0 else None

    events: list[dict[str, Any]] = []
    next_open_start: datetime | None = None
    for idx, (seg_start, seg_end, activity) in enumerate(segments):
        if activity in ("Break", "Lunch"):
            ev_end = seg_end
            if (
                deviation_mult > 0.0
                and idx + 1 < len(segments)
                and segments[idx + 1][2] == "Open"
                and rng.random() < min(MAX_DEVIATION_PROB, BASE_OVERRUN_PROB * deviation_mult)
            ):
                next_end = segments[idx + 1][1]
                max_end = next_end - timedelta(minutes=1)
                if early_end is not None:
                    max_end = min(max_end, early_end)
                overrun_min = rng.randint(3, 10)
                cand_end = min(seg_end + timedelta(minutes=overrun_min), max_end)
                if cand_end > seg_end:
                    ev_end = cand_end
                    next_open_start = cand_end
            if ev_end > seg_start:
                events.append(_make_event(agent_id, activity, seg_start, ev_end, rng))
            continue

        if activity == "Training":
            eff_end = min(seg_end, early_end) if early_end is not None else seg_end
            if eff_end > seg_start:
                events.append(_make_event(agent_id, activity, seg_start, eff_end, rng))
            continue

        cursor = seg_start
        if idx == 0 and late_min > 0:
            cursor = max(cursor, seg_start + timedelta(minutes=late_min))
        if next_open_start is not None:
            cursor = max(cursor, next_open_start)
            next_open_start = None
        eff_end = min(seg_end, early_end) if early_end is not None else seg_end
        if cursor < eff_end:
            sub_cursor = cursor
            for aux_state, aux_start, aux_end in _plan_mid_shift_aux(
                cursor, eff_end, rng, deviation_mult
            ):
                if aux_start > sub_cursor:
                    events.extend(_generate_open_events(agent_id, sub_cursor, aux_start, rng))
                events.append(_make_event(agent_id, aux_state, aux_start, aux_end, rng))
                sub_cursor = aux_end
            if sub_cursor < eff_end:
                events.extend(_generate_open_events(agent_id, sub_cursor, eff_end, rng))

    if early_end is not None:
        events.append(_make_event(agent_id, "Offline", early_end, shift_end, rng))
    elif overtime_min > 0:
        ot_end = shift_end + timedelta(minutes=overtime_min)
        events.extend(_generate_open_events(agent_id, shift_end, ot_end, rng))
        events.append(
            _make_event(
                agent_id,
                "Offline",
                ot_end,
                ot_end + timedelta(minutes=rng.randint(5, 15)),
                rng,
            )
        )
    else:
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

    agents, changelog_rows = _build_agents(num_agents, start_date, days, rng)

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

        schedule_rows: list[dict[str, Any]] = []
        for agent in agents:
            agent_id = agent["agent_id"]
            shift_start = _resolve_shift_start_utc(
                shift_date,
                agent["local_shift_hour"],
                SITE_TZ[agent["site"]],
            )
            assert shift_start.date() == shift_date, (
                f"Shift start {shift_start.isoformat()} date != {dt_str}"
            )
            assert 1 <= shift_start.hour <= 21, (
                f"Shift start hour {shift_start.hour} outside 01..21 for {agent['site']}"
            )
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

            deviation_mult = TEAM_DEVIATION_MULT[agent["team"]] * agent["persona_mult"]
            for ev in _generate_shift_events(agent_id, segments, rng, deviation_mult):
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
