"""Tests for atomic partition swaps in Bronze-to-Silver ingestion."""

from __future__ import annotations

from datetime import date
from pathlib import Path
from typing import Any

import pyarrow.fs as pafs
import pyarrow.parquet as pq
import pytest

from wfm.generator.simulate import simulate
from wfm.ingest import bronze_to_silver
from wfm.storage import get_fs as real_get_fs

RUN_DATE = date(2026, 11, 1)


def _seed_day_one(root: Path) -> None:
    simulate(
        num_agents=10,
        days=1,
        start_date=RUN_DATE,
        seed=7,
        storage_root=str(root),
    )


def _snapshot_dir(partition_dir: Path) -> tuple[list[dict[str, Any]], dict[str, bytes]]:
    rows = pq.read_table(partition_dir).to_pylist()
    files = {
        path.name: path.read_bytes()
        for path in sorted(partition_dir.iterdir())
        if path.is_file()
    }
    return rows, files


def _assert_no_tmp_files(tmp_root: Path) -> None:
    if not tmp_root.exists():
        return
    leftovers = [path for path in tmp_root.rglob("*") if path.is_file()]
    assert leftovers == []


def test_failed_move_preserves_existing_partition(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _seed_day_one(tmp_path)
    bronze_to_silver.run(RUN_DATE, str(tmp_path))

    dt_str = RUN_DATE.isoformat()
    state_dir = tmp_path / "silver" / "agent_state_intervals" / f"interval_date={dt_str}"
    sched_dir = tmp_path / "silver" / "schedule_intervals" / f"interval_date={dt_str}"
    dlq_dir = tmp_path / "dlq" / f"dt={dt_str}"

    before_state = _snapshot_dir(state_dir)
    before_sched = _snapshot_dir(sched_dir)
    before_dlq = _snapshot_dir(dlq_dir)
    assert len(before_state[0]) > 0
    assert len(before_sched[0]) > 0

    class _CrashingMoveLocalFS(pafs.LocalFileSystem):
        def move(self, src: str, dest: str) -> None:
            raise OSError("simulated crash")

    def _patched_get_fs(root: str) -> tuple[pafs.FileSystem, str]:
        _, base_path = real_get_fs(root)
        return _CrashingMoveLocalFS(), base_path

    monkeypatch.setattr(bronze_to_silver, "get_fs", _patched_get_fs)

    with pytest.raises(OSError, match="simulated crash"):
        bronze_to_silver.run(RUN_DATE, str(tmp_path))

    assert _snapshot_dir(state_dir) == before_state
    assert _snapshot_dir(sched_dir) == before_sched
    assert _snapshot_dir(dlq_dir) == before_dlq
    _assert_no_tmp_files(tmp_path / "silver" / "_tmp")
    _assert_no_tmp_files(tmp_path / "dlq" / "_tmp")


def test_rerun_replaces_with_single_data_parquet_and_cleans_tmp(tmp_path: Path) -> None:
    _seed_day_one(tmp_path)
    bronze_to_silver.run(RUN_DATE, str(tmp_path))

    dt_str = RUN_DATE.isoformat()
    state_dir = tmp_path / "silver" / "agent_state_intervals" / f"interval_date={dt_str}"
    sched_dir = tmp_path / "silver" / "schedule_intervals" / f"interval_date={dt_str}"

    before_state_rows, _ = _snapshot_dir(state_dir)
    before_sched_rows, _ = _snapshot_dir(sched_dir)

    legacy_file = state_dir / "legacy.parquet"
    pq.write_table(pq.read_table(state_dir).slice(0, 1), legacy_file)
    assert legacy_file.exists()

    bronze_to_silver.run(RUN_DATE, str(tmp_path))

    assert sorted(path.name for path in state_dir.iterdir()) == ["data.parquet"]
    assert sorted(path.name for path in sched_dir.iterdir()) == ["data.parquet"]
    assert pq.read_table(state_dir).to_pylist() == before_state_rows
    assert pq.read_table(sched_dir).to_pylist() == before_sched_rows
    _assert_no_tmp_files(tmp_path / "silver" / "_tmp")
    _assert_no_tmp_files(tmp_path / "dlq" / "_tmp")
