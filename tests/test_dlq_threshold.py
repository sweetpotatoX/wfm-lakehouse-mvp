"""Tests for DLQ rate threshold enforcement and structured run metrics."""

from __future__ import annotations

import json
import logging
from datetime import date
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq
import pytest

from wfm.generator.simulate import simulate
from wfm.ingest import bronze_to_silver
from wfm.ingest.bronze_to_silver import DataQualityError

RUN_DATE = date(2026, 11, 1)
REQUIRED_METRIC_KEYS = (
    "input_lines",
    "valid",
    "dedup_dropped",
    "dlq",
    "silver_state_rows",
    "silver_schedule_rows",
    "dlq_rate",
)


def _seed_day_one(root: Path) -> None:
    simulate(
        num_agents=10,
        days=1,
        start_date=RUN_DATE,
        seed=7,
        storage_root=str(root),
    )


def _events_path(root: Path) -> Path:
    return root / "bronze" / "agent_states" / f"dt={RUN_DATE.isoformat()}" / "events.jsonl"


def _corrupt_events(root: Path, *, num_corrupt: int) -> int:
    path = _events_path(root)
    lines = [line for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]
    corrupt_lines = [f"{{not-valid-json-{i}" for i in range(num_corrupt)]
    path.write_text("\n".join(lines + corrupt_lines) + "\n", encoding="utf-8")
    return len(lines) + num_corrupt


def _snapshot_file(path: Path) -> bytes:
    return path.read_bytes()


def test_dlq_above_threshold_raises_writes_dlq_and_preserves_silver(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("WFM_DLQ_MAX_RATE", raising=False)
    _seed_day_one(tmp_path)
    baseline = bronze_to_silver.run(RUN_DATE, str(tmp_path))

    dt_str = RUN_DATE.isoformat()
    state_file = tmp_path / "silver" / "agent_state_intervals" / f"interval_date={dt_str}" / "data.parquet"
    sched_file = tmp_path / "silver" / "schedule_intervals" / f"interval_date={dt_str}" / "data.parquet"
    dlq_file = tmp_path / "dlq" / f"dt={dt_str}" / "dlq.parquet"

    state_before = _snapshot_file(state_file)
    sched_before = _snapshot_file(sched_file)

    base_lines = [
        line for line in _events_path(tmp_path).read_text(encoding="utf-8").splitlines() if line.strip()
    ]
    # Add ~25% corrupt lines so corrupt share of total is ~20%.
    num_corrupt = max(1, round(len(base_lines) * 0.25))
    _corrupt_events(tmp_path, num_corrupt=num_corrupt)

    assert issubclass(DataQualityError, RuntimeError)
    with pytest.raises(DataQualityError):
        bronze_to_silver.run(RUN_DATE, str(tmp_path))

    assert dlq_file.exists()
    dlq_rows = pq.read_table(dlq_file).to_pylist()
    assert len(dlq_rows) == baseline["dlq"] + num_corrupt
    assert _snapshot_file(state_file) == state_before
    assert _snapshot_file(sched_file) == sched_before


def test_normal_run_returns_and_logs_structured_metrics(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    monkeypatch.delenv("WFM_DLQ_MAX_RATE", raising=False)
    _seed_day_one(tmp_path)

    with caplog.at_level(logging.INFO, logger="wfm.ingest.bronze_to_silver"):
        metrics: dict[str, Any] = bronze_to_silver.run(RUN_DATE, str(tmp_path))

    for key in REQUIRED_METRIC_KEYS:
        assert key in metrics
    assert metrics["dlq_rate"] == round(metrics["dlq"] / max(metrics["input_lines"], 1), 6)
    assert metrics["dlq_rate"] <= 0.05
    assert metrics["silver_state_rows"] == metrics["state_intervals"]
    assert metrics["silver_schedule_rows"] == metrics["schedule_intervals"]

    metric_records = [r.getMessage() for r in caplog.records if "[WFM_RUN_METRICS]" in r.getMessage()]
    assert len(metric_records) == 1
    payload_str = metric_records[0].split("[WFM_RUN_METRICS]", 1)[1].strip()
    logged = json.loads(payload_str)
    for key in REQUIRED_METRIC_KEYS:
        assert logged[key] == metrics[key]


def test_warning_band_logs_warning_and_succeeds(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    monkeypatch.delenv("WFM_DLQ_MAX_RATE", raising=False)
    _seed_day_one(tmp_path)
    baseline = bronze_to_silver.run(RUN_DATE, str(tmp_path))

    # Solve (d + k) / (n + k) = 0.035 -> k = (0.035*n - d) / 0.965.
    target_rate = 0.035
    num_corrupt = max(1, round((target_rate * baseline["input_lines"] - baseline["dlq"]) / (1 - target_rate)))
    _corrupt_events(tmp_path, num_corrupt=num_corrupt)

    with caplog.at_level(logging.INFO, logger="wfm.ingest.bronze_to_silver"):
        metrics = bronze_to_silver.run(RUN_DATE, str(tmp_path))

    assert 0.02 < metrics["dlq_rate"] <= 0.05
    warnings = [r for r in caplog.records if r.levelno == logging.WARNING]
    assert len(warnings) >= 1


def test_custom_dlq_max_rate_allows_twenty_percent_corrupt(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("WFM_DLQ_MAX_RATE", "0.30")
    _seed_day_one(tmp_path)

    base_lines = [
        line for line in _events_path(tmp_path).read_text(encoding="utf-8").splitlines() if line.strip()
    ]
    num_corrupt = max(1, round(len(base_lines) * 0.25))
    _corrupt_events(tmp_path, num_corrupt=num_corrupt)

    metrics = bronze_to_silver.run(RUN_DATE, str(tmp_path))
    assert metrics["dlq_rate"] > 0.15
    assert metrics["dlq_rate"] <= 0.30
    assert metrics["silver_state_rows"] > 0
