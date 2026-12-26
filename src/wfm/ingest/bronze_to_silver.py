"""Bronze to Silver ingestion pipeline."""

from __future__ import annotations

import argparse
import contextlib
import json
import logging
import os
import posixpath
from collections import defaultdict
from collections.abc import Iterable
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import uuid4

import pyarrow as pa
import pyarrow.fs as pafs
import pyarrow.parquet as pq

from wfm.ingest.slice_intervals import slice_state
from wfm.storage import ensure_parent_dir, get_fs, join_fs_path

logger = logging.getLogger(__name__)


class DataQualityError(RuntimeError):
    """Raised when the run DLQ rate exceeds WFM_DLQ_MAX_RATE."""


VALID_STATES = frozenset(
    {"Available", "On-Call", "ACW", "Break", "Lunch", "Training", "Offline"}
)
REQUIRED_KEYS = ("event_id", "agent_id", "state", "start_ts", "end_ts", "ingested_at")

DLQ_SCHEMA = pa.schema(
    [
        ("error_reason", pa.string()),
        ("raw", pa.string()),
    ]
)

SILVER_STATE_SCHEMA = pa.schema(
    [
        ("agent_id", pa.int64()),
        ("interval_start", pa.timestamp("us", tz="UTC")),
        ("interval_date", pa.date32()),
        ("state", pa.string()),
        ("seconds", pa.int64()),
        ("is_inferred_end", pa.bool_()),
        ("event_id", pa.string()),
    ]
)

SILVER_SCHEDULE_SCHEMA = pa.schema(
    [
        ("agent_id", pa.int64()),
        ("interval_start", pa.timestamp("us", tz="UTC")),
        ("interval_date", pa.date32()),
        ("activity", pa.string()),
        ("seconds", pa.int64()),
    ]
)


def _parse_iso_utc(value: Any) -> datetime:
    if not isinstance(value, str):
        raise TypeError("timestamp must be a string")
    if "T" not in value and "t" not in value and " " not in value:
        raise ValueError("timestamp must include a time component")
    dt = datetime.fromisoformat(value)
    if dt.tzinfo is None or dt.utcoffset() is None:
        raise ValueError("timestamp must include a timezone offset")
    return dt.astimezone(UTC)


def _serialize_event(event: dict[str, Any]) -> str:
    payload = {
        key: val.isoformat() if isinstance(val, datetime) else val
        for key, val in event.items()
    }
    return json.dumps(payload)


def parse_lines(lines: Iterable[str]) -> tuple[list[dict[str, Any]], list[dict[str, str]]]:
    """Parse raw JSONL agent state lines into valid UTC-normalized events and DLQ rows."""
    valid: list[dict[str, Any]] = []
    dlq: list[dict[str, str]] = []

    for line in lines:
        if not line.strip():
            continue

        try:
            payload = json.loads(line)
        except json.JSONDecodeError:
            dlq.append({"error_reason": "invalid_json", "raw": line})
            continue

        if not isinstance(payload, dict) or any(key not in payload for key in REQUIRED_KEYS):
            dlq.append({"error_reason": "schema_violation", "raw": line})
            continue

        event_id = payload["event_id"]
        agent_id = payload["agent_id"]
        state = payload["state"]

        if (
            not isinstance(event_id, str)
            or not event_id
            or not isinstance(agent_id, int)
            or isinstance(agent_id, bool)
            or not isinstance(state, str)
            or state not in VALID_STATES
        ):
            dlq.append({"error_reason": "schema_violation", "raw": line})
            continue

        try:
            start_ts = _parse_iso_utc(payload["start_ts"])
            raw_end_ts = payload["end_ts"]
            end_ts = None if raw_end_ts is None else _parse_iso_utc(raw_end_ts)
            ingested_at = _parse_iso_utc(payload["ingested_at"])
        except (TypeError, ValueError):
            dlq.append({"error_reason": "schema_violation", "raw": line})
            continue

        valid.append(
            {
                "event_id": event_id,
                "agent_id": agent_id,
                "state": state,
                "start_ts": start_ts,
                "end_ts": end_ts,
                "ingested_at": ingested_at,
            }
        )

    return valid, dlq


def _dedup_rank(event: dict[str, Any]) -> tuple[datetime, datetime, datetime, str, str]:
    return (
        event["ingested_at"],
        event["start_ts"],
        event["end_ts"] if event["end_ts"] is not None else datetime.min.replace(tzinfo=UTC),
        event["state"],
        event["event_id"],
    )


def dedup(events: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Keep the event with the maximum ingested_at per (agent_id, event_id)."""
    latest: dict[tuple[int, str], dict[str, Any]] = {}
    for event in events:
        key = (event["agent_id"], event["event_id"])
        existing = latest.get(key)
        if existing is None or _dedup_rank(event) > _dedup_rank(existing):
            latest[key] = event
    return list(latest.values())


def _find_shift_end(
    start_ts: datetime,
    windows: list[tuple[datetime, datetime]],
) -> datetime | None:
    for win_start, win_end in windows:
        if win_start <= start_ts < win_end:
            return win_end
    return None


def resolve_ends(
    events: list[dict[str, Any]],
    shifts: dict[int, list[tuple[datetime, datetime]]],
) -> tuple[list[dict[str, Any]], list[dict[str, str]]]:
    """Resolve overlapping/null end timestamps per agent using next_start and shift windows."""
    by_agent: dict[int, list[dict[str, Any]]] = defaultdict(list)
    for event in events:
        by_agent[event["agent_id"]].append(event)

    resolved: list[dict[str, Any]] = []
    dlq: list[dict[str, str]] = []

    for agent_id, agent_events in by_agent.items():
        agent_events.sort(key=lambda ev: (ev["start_ts"], ev["event_id"]))

        # Drop negative-duration events before computing neighbor bounds.
        valid_events: list[dict[str, Any]] = []
        for event in agent_events:
            end_ts = event["end_ts"]
            if end_ts is not None and end_ts < event["start_ts"]:
                dlq.append({"error_reason": "negative_duration", "raw": _serialize_event(event)})
            else:
                valid_events.append(event)

        agent_windows = shifts.get(agent_id, [])
        for idx, event in enumerate(valid_events):
            start_ts = event["start_ts"]
            end_ts = event["end_ts"]
            next_start = valid_events[idx + 1]["start_ts"] if idx + 1 < len(valid_events) else None

            if end_ts is not None:
                resolved_end = min(end_ts, next_start) if next_start is not None else end_ts
                is_inferred = False
            else:
                shift_end = _find_shift_end(start_ts, agent_windows)
                if shift_end is None:
                    dlq.append(
                        {"error_reason": "orphan_open_state", "raw": _serialize_event(event)}
                    )
                    continue
                resolved_end = min(shift_end, next_start) if next_start is not None else shift_end
                is_inferred = True

            if resolved_end < start_ts:
                dlq.append({"error_reason": "negative_duration", "raw": _serialize_event(event)})
                continue

            resolved.append(
                {
                    **event,
                    "end_ts": resolved_end,
                    "is_inferred_end": is_inferred,
                }
            )

    return resolved, dlq


def to_silver_rows(events: list[dict[str, Any]], run_date: date) -> list[dict[str, Any]]:
    """Slice resolved events into 15-minute UTC rows belonging to run_date."""
    rows: list[dict[str, Any]] = []
    for event in events:
        for interval_start, seconds in slice_state(event["start_ts"], event["end_ts"]):
            if interval_start.date() != run_date:
                continue
            rows.append(
                {
                    "agent_id": event["agent_id"],
                    "interval_start": interval_start,
                    "interval_date": run_date,
                    "state": event["state"],
                    "seconds": seconds,
                    "is_inferred_end": event["is_inferred_end"],
                    "event_id": event["event_id"],
                }
            )
    return rows


def _compute_shift_windows(
    schedule_rows: Iterable[dict[str, Any]],
) -> dict[int, list[tuple[datetime, datetime]]]:
    """Merge contiguous non-Off schedule segments into shift windows per agent."""
    blocks_by_agent: dict[int, list[tuple[datetime, datetime]]] = defaultdict(list)
    for row in schedule_rows:
        if row["activity"] == "Off":
            continue
        start_ts = row["start_ts"].astimezone(UTC)
        end_ts = row["end_ts"].astimezone(UTC)
        if end_ts > start_ts:
            blocks_by_agent[row["agent_id"]].append((start_ts, end_ts))

    windows_by_agent: dict[int, list[tuple[datetime, datetime]]] = {}
    for agent_id, blocks in blocks_by_agent.items():
        blocks.sort()
        merged: list[tuple[datetime, datetime]] = []
        for start_ts, end_ts in blocks:
            if not merged or start_ts > merged[-1][1]:
                merged.append((start_ts, end_ts))
            else:
                prev_start, prev_end = merged[-1]
                merged[-1] = (prev_start, max(prev_end, end_ts))
        windows_by_agent[agent_id] = merged
    return windows_by_agent


def _to_schedule_silver_rows(
    schedule_rows: Iterable[dict[str, Any]],
    run_date: date,
) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for row in schedule_rows:
        start_ts = row["start_ts"].astimezone(UTC)
        end_ts = row["end_ts"].astimezone(UTC)
        for interval_start, seconds in slice_state(start_ts, end_ts):
            if interval_start.date() != run_date:
                continue
            rows.append(
                {
                    "agent_id": row["agent_id"],
                    "interval_start": interval_start,
                    "interval_date": run_date,
                    "activity": row["activity"],
                    "seconds": seconds,
                }
            )
    return rows


def _read_lines(fs: pafs.FileSystem, path: str, *, required: bool) -> list[str]:
    if fs.get_file_info(path).type != pafs.FileType.File:
        if required:
            raise FileNotFoundError(f"Missing bronze events file: {path}")
        return []
    with fs.open_input_stream(path) as stream:
        return stream.readall().decode("utf-8").splitlines()


def _read_schedule_rows(
    fs: pafs.FileSystem,
    path: str,
    *,
    required: bool,
) -> list[dict[str, Any]]:
    if fs.get_file_info(path).type != pafs.FileType.File:
        if required:
            raise FileNotFoundError(f"Missing bronze schedules file: {path}")
        return []
    return pq.read_table(path, filesystem=fs).to_pylist()


def _overwrite_partition(
    fs: pafs.FileSystem,
    dir_path: str,
    filename: str,
    table: pa.Table,
    *,
    tmp_dir: str | None = None,
) -> str:
    if tmp_dir is None:
        if isinstance(fs, pafs.LocalFileSystem):
            path = Path(dir_path)
            staging_dir = join_fs_path(
                fs, str(path.parent.parent), "_tmp", path.parent.name, path.name
            )
        else:
            parent = posixpath.dirname(dir_path.rstrip("/"))
            grandparent = posixpath.dirname(parent)
            staging_dir = join_fs_path(
                fs,
                grandparent,
                "_tmp",
                posixpath.basename(parent),
                posixpath.basename(dir_path.rstrip("/")),
            )
    else:
        staging_dir = tmp_dir

    tmp_path = join_fs_path(fs, staging_dir, f"{uuid4()}.parquet")
    target_path = join_fs_path(fs, dir_path, filename)
    try:
        ensure_parent_dir(fs, tmp_path)
        pq.write_table(table, tmp_path, filesystem=fs)

        if fs.get_file_info(dir_path).type == pafs.FileType.File:
            fs.delete_file(dir_path)
        ensure_parent_dir(fs, target_path)
        # shortcut: S3 move is CopyObject+DeleteObject and state/schedule swap separately; upgrade to Iceberg/Delta for multi-table ACID commits
        fs.move(tmp_path, target_path)
    finally:
        with contextlib.suppress(OSError):
            if fs.get_file_info(tmp_path).type == pafs.FileType.File:
                fs.delete_file(tmp_path)
        if isinstance(fs, pafs.LocalFileSystem):
            # Remove only empty staging dirs so concurrent runs keep their temp files.
            current = Path(staging_dir)
            while current != current.parent:
                name = current.name
                try:
                    current.rmdir()
                except OSError:
                    break
                if name == "_tmp":
                    break
                current = current.parent

    for entry in fs.get_file_info(pafs.FileSelector(dir_path, recursive=False)):
        if entry.base_name == filename:
            continue
        if entry.type == pafs.FileType.File:
            fs.delete_file(entry.path)
        elif entry.type == pafs.FileType.Directory:
            fs.delete_dir(entry.path)

    return target_path


def _dlq_is_for_date(dlq_row: dict[str, str], run_date: date) -> bool:
    try:
        payload = json.loads(dlq_row["raw"])
        return _parse_iso_utc(payload["start_ts"]).date() == run_date
    except (KeyError, TypeError, ValueError, json.JSONDecodeError):
        return True


def run(run_date: date, storage_root: str) -> dict[str, Any]:
    """Run the Bronze-to-Silver ingestion pipeline for a single UTC run_date."""
    fs, base_path = get_fs(storage_root)
    prev_date = run_date - timedelta(days=1)
    prev_str = prev_date.isoformat()
    curr_str = run_date.isoformat()

    prev_events_path = join_fs_path(
        fs, base_path, "bronze", "agent_states", f"dt={prev_str}", "events.jsonl"
    )
    curr_events_path = join_fs_path(
        fs, base_path, "bronze", "agent_states", f"dt={curr_str}", "events.jsonl"
    )
    prev_sched_path = join_fs_path(
        fs, base_path, "bronze", "schedules", f"dt={prev_str}", "schedules.parquet"
    )
    curr_sched_path = join_fs_path(
        fs, base_path, "bronze", "schedules", f"dt={curr_str}", "schedules.parquet"
    )

    prev_valid, _ = parse_lines(_read_lines(fs, prev_events_path, required=False))
    curr_valid, parse_dlq = parse_lines(_read_lines(fs, curr_events_path, required=True))

    schedule_rows = _read_schedule_rows(fs, prev_sched_path, required=False) + _read_schedule_rows(
        fs, curr_sched_path, required=True
    )
    shifts = _compute_shift_windows(schedule_rows)

    deduped = dedup(prev_valid + curr_valid)
    resolved, resolve_dlq = resolve_ends(deduped, shifts)
    dlq_rows = parse_dlq + [row for row in resolve_dlq if _dlq_is_for_date(row, run_date)]

    state_rows = to_silver_rows(resolved, run_date)
    schedule_silver_rows = _to_schedule_silver_rows(schedule_rows, run_date)

    dlq_dir = join_fs_path(fs, base_path, "dlq", f"dt={curr_str}")
    state_dir = join_fs_path(fs, base_path, "silver", "agent_state_intervals", f"interval_date={curr_str}")
    sched_dir = join_fs_path(fs, base_path, "silver", "schedule_intervals", f"interval_date={curr_str}")

    dlq_tmp_dir = join_fs_path(fs, base_path, "dlq", "_tmp", f"dt={curr_str}")
    state_tmp_dir = join_fs_path(
        fs, base_path, "silver", "_tmp", "agent_state_intervals", f"interval_date={curr_str}"
    )
    sched_tmp_dir = join_fs_path(
        fs, base_path, "silver", "_tmp", "schedule_intervals", f"interval_date={curr_str}"
    )

    _overwrite_partition(
        fs,
        dlq_dir,
        "dlq.parquet",
        pa.Table.from_pylist(dlq_rows, schema=DLQ_SCHEMA),
        tmp_dir=dlq_tmp_dir,
    )

    input_lines = len(curr_valid) + len(parse_dlq)
    dedup_dropped = (len(prev_valid) + len(curr_valid)) - len(deduped)
    dlq_count = len(dlq_rows)
    dlq_rate = round(dlq_count / max(input_lines, 1), 6)
    max_rate = float(os.environ.get("WFM_DLQ_MAX_RATE", "0.05"))

    metrics: dict[str, Any] = {
        "date": curr_str,
        "input_lines": input_lines,
        "valid": len(curr_valid),
        "dedup_dropped": dedup_dropped,
        "dlq": dlq_count,
        "silver_state_rows": len(state_rows),
        "silver_schedule_rows": len(schedule_silver_rows),
        "dlq_rate": dlq_rate,
        "valid_events": len(curr_valid),
        "deduped_events": len(deduped),
        "resolved_events": len(resolved),
        "dlq_rows": dlq_count,
        "state_intervals": len(state_rows),
        "schedule_intervals": len(schedule_silver_rows),
    }

    logger.info("[WFM_RUN_METRICS] %s", json.dumps(metrics))

    if dlq_rate > max_rate:
        raise DataQualityError(
            f"DLQ rate {dlq_rate:.4f} exceeds max {max_rate:.4f} for {curr_str} "
            f"(dlq={dlq_count} / input={input_lines})"
        )
    if dlq_rate > 0.02:
        logger.warning(
            "Elevated DLQ rate %.4f for %s (dlq=%d / input=%d)",
            dlq_rate,
            curr_str,
            dlq_count,
            input_lines,
        )

    _overwrite_partition(
        fs,
        state_dir,
        "data.parquet",
        pa.Table.from_pylist(state_rows, schema=SILVER_STATE_SCHEMA),
        tmp_dir=state_tmp_dir,
    )
    _overwrite_partition(
        fs,
        sched_dir,
        "data.parquet",
        pa.Table.from_pylist(schedule_silver_rows, schema=SILVER_SCHEDULE_SCHEMA),
        tmp_dir=sched_tmp_dir,
    )

    return metrics


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run Bronze-to-Silver WFM ingestion.")
    parser.add_argument(
        "--date",
        required=True,
        type=date.fromisoformat,
        help="Run date (YYYY-MM-DD).",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> None:
    """CLI entrypoint for Bronze-to-Silver ingestion."""
    args = _parse_args(argv)
    storage_root = os.environ.get("WFM_STORAGE_ROOT", "./data")
    counts = run(run_date=args.date, storage_root=storage_root)
    print(json.dumps(counts))


if __name__ == "__main__":
    main()
