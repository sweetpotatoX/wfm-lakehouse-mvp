"""Tests for Bronze-to-Silver ingestion pipeline."""

from __future__ import annotations

import json
from datetime import UTC, date, datetime

import pytest

from wfm.ingest.bronze_to_silver import dedup, parse_lines, resolve_ends, to_silver_rows

VALID_STATES = ("Available", "On-Call", "ACW", "Break", "Lunch", "Training", "Offline")

SILVER_COLUMNS = {
    "agent_id",
    "interval_start",
    "interval_date",
    "state",
    "seconds",
    "is_inferred_end",
    "event_id",
}


def _dt(year: int, month: int, day: int, hour: int, minute: int) -> datetime:
    return datetime(year, month, day, hour, minute, tzinfo=UTC)


def _event(
    event_id: str = "e1",
    agent_id: int = 1,
    state: str = "Available",
    start_ts: datetime | None = None,
    end_ts: datetime | None = None,
    ingested_at: datetime | None = None,
    is_inferred_end: bool = False,
) -> dict:
    return {
        "event_id": event_id,
        "agent_id": agent_id,
        "state": state,
        "start_ts": start_ts or _dt(2026, 1, 10, 9, 0),
        "end_ts": end_ts,
        "ingested_at": ingested_at or _dt(2026, 1, 10, 9, 5),
        "is_inferred_end": is_inferred_end,
    }


def _raw_payload(**overrides: object) -> dict:
    payload: dict = {
        "event_id": "e1",
        "agent_id": 101,
        "state": "Available",
        "start_ts": "2026-01-10T09:00:00Z",
        "end_ts": "2026-01-10T09:30:00Z",
        "ingested_at": "2026-01-10T09:31:00+00:00",
    }
    payload.update(overrides)
    return payload


class TestParseLines:
    def test_valid_lines_with_and_without_end_ts(self) -> None:
        closed_line = json.dumps(_raw_payload(event_id="e1", end_ts="2026-01-10T09:30:00Z"))
        open_line = json.dumps(
            _raw_payload(event_id="e2", state="On-Call", end_ts=None)
        )

        valid, dlq = parse_lines([closed_line, open_line])

        assert dlq == []
        assert len(valid) == 2

        e1, e2 = valid
        assert e1["event_id"] == "e1"
        assert e1["agent_id"] == 101
        assert e1["state"] == "Available"
        assert e1["start_ts"] == _dt(2026, 1, 10, 9, 0)
        assert e1["end_ts"] == _dt(2026, 1, 10, 9, 30)
        assert e1["ingested_at"] == _dt(2026, 1, 10, 9, 31)
        assert e1["start_ts"].tzinfo == UTC
        assert e1["end_ts"].tzinfo == UTC
        assert e1["ingested_at"].tzinfo == UTC

        assert e2["event_id"] == "e2"
        assert e2["state"] == "On-Call"
        assert e2["end_ts"] is None

    def test_all_seven_valid_states_accepted(self) -> None:
        lines = [
            json.dumps(_raw_payload(event_id=f"e-{i}", state=state))
            for i, state in enumerate(VALID_STATES)
        ]

        valid, dlq = parse_lines(lines)

        assert dlq == []
        assert [row["state"] for row in valid] == list(VALID_STATES)

    def test_blank_lines_ignored(self) -> None:
        valid_line = json.dumps(_raw_payload())

        valid, dlq = parse_lines(["", "   ", "\n", valid_line, "\t\n"])

        assert len(valid) == 1
        assert dlq == []

    def test_invalid_json_routed_to_dlq(self) -> None:
        bad = "{not valid json"

        valid, dlq = parse_lines([bad])

        assert valid == []
        assert len(dlq) == 1
        assert dlq[0]["error_reason"] == "invalid_json"
        assert dlq[0]["raw"] == bad

    @pytest.mark.parametrize(
        "payload",
        [
            pytest.param(
                {k: v for k, v in _raw_payload().items() if k != "event_id"},
                id="missing_event_id",
            ),
            pytest.param(
                {k: v for k, v in _raw_payload().items() if k != "agent_id"},
                id="missing_agent_id",
            ),
            pytest.param(
                {k: v for k, v in _raw_payload().items() if k != "state"},
                id="missing_state",
            ),
            pytest.param(
                {k: v for k, v in _raw_payload().items() if k != "start_ts"},
                id="missing_start_ts",
            ),
            pytest.param(
                {k: v for k, v in _raw_payload().items() if k != "end_ts"},
                id="missing_end_ts",
            ),
            pytest.param(
                {k: v for k, v in _raw_payload().items() if k != "ingested_at"},
                id="missing_ingested_at",
            ),
            pytest.param(_raw_payload(state="Bogus"), id="bad_state"),
            pytest.param(_raw_payload(agent_id="101"), id="str_agent_id"),
            pytest.param(_raw_payload(agent_id=1.5), id="float_agent_id"),
            pytest.param(_raw_payload(agent_id=True), id="bool_true_agent_id"),
            pytest.param(_raw_payload(agent_id=False), id="bool_false_agent_id"),
            pytest.param(_raw_payload(start_ts="not-a-timestamp"), id="bad_start_ts"),
            pytest.param(_raw_payload(start_ts="2026-01-10"), id="date_only_start_ts"),
            pytest.param(_raw_payload(start_ts="2026-01-10T09:00:00"), id="naive_start_ts"),
            pytest.param(_raw_payload(end_ts="2026-13-99"), id="bad_end_ts"),
            pytest.param(_raw_payload(end_ts="2026-01-10"), id="date_only_end_ts"),
            pytest.param(_raw_payload(end_ts="2026-01-10T09:30:00"), id="naive_end_ts"),
            pytest.param(_raw_payload(ingested_at="invalid"), id="bad_ingested_at"),
            pytest.param(_raw_payload(ingested_at="2026-01-10T09:31:00"), id="naive_ingested_at"),
        ],
    )
    def test_schema_violations_routed_to_dlq(self, payload: dict) -> None:
        raw = json.dumps(payload)

        valid, dlq = parse_lines([raw])

        assert valid == []
        assert len(dlq) == 1
        assert dlq[0]["error_reason"] == "schema_violation"
        assert dlq[0]["raw"] == raw


class TestDedup:
    def test_keeps_latest_ingested_at_per_agent_and_event(self) -> None:
        older = _event(
            event_id="e1",
            agent_id=1,
            state="Available",
            ingested_at=_dt(2026, 1, 10, 9, 10),
        )
        newest = _event(
            event_id="e1",
            agent_id=1,
            state="Break",
            ingested_at=_dt(2026, 1, 10, 9, 30),
        )
        middle = _event(
            event_id="e1",
            agent_id=1,
            state="ACW",
            ingested_at=_dt(2026, 1, 10, 9, 20),
        )

        result = dedup([older, newest, middle])

        assert len(result) == 1
        assert result[0]["state"] == "Break"
        assert result[0]["ingested_at"] == _dt(2026, 1, 10, 9, 30)

    def test_same_event_id_different_agents_kept_separately(self) -> None:
        a1 = _event(event_id="e1", agent_id=1, ingested_at=_dt(2026, 1, 10, 9, 10))
        a2 = _event(event_id="e1", agent_id=2, ingested_at=_dt(2026, 1, 10, 9, 5))

        result = dedup([a1, a2])

        assert len(result) == 2
        assert {r["agent_id"] for r in result} == {1, 2}

    def test_tie_break_is_deterministic_on_equal_ingested_at(self) -> None:
        ts = _dt(2026, 1, 10, 9, 10)
        open_ev = _event(event_id="e1", agent_id=1, state="Available", end_ts=None, ingested_at=ts)
        closed_ev = _event(
            event_id="e1",
            agent_id=1,
            state="Available",
            end_ts=_dt(2026, 1, 10, 9, 20),
            ingested_at=ts,
        )

        assert dedup([open_ev, closed_ev]) == dedup([closed_ev, open_ev])
        assert dedup([open_ev, closed_ev])[0]["end_ts"] == _dt(2026, 1, 10, 9, 20)


class TestResolveEnds:
    def test_overlap_truncated_to_next_start_not_inferred(self) -> None:
        events = [
            _event(
                event_id="e2",
                agent_id=1,
                start_ts=_dt(2026, 1, 10, 9, 20),
                end_ts=_dt(2026, 1, 10, 9, 40),
            ),
            _event(
                event_id="e1",
                agent_id=1,
                start_ts=_dt(2026, 1, 10, 9, 0),
                end_ts=_dt(2026, 1, 10, 9, 30),
            ),
        ]
        shifts = {1: [(_dt(2026, 1, 10, 9, 0), _dt(2026, 1, 10, 17, 0))]}

        resolved, dlq = resolve_ends(events, shifts)

        assert dlq == []
        by_id = {r["event_id"]: r for r in resolved}
        assert by_id["e1"]["end_ts"] == _dt(2026, 1, 10, 9, 20)
        assert by_id["e1"]["is_inferred_end"] is False
        assert by_id["e2"]["end_ts"] == _dt(2026, 1, 10, 9, 40)
        assert by_id["e2"]["is_inferred_end"] is False

    def test_null_end_capped_at_next_start_when_before_shift_end(self) -> None:
        events = [
            _event(
                event_id="e1",
                agent_id=1,
                start_ts=_dt(2026, 1, 10, 9, 0),
                end_ts=None,
            ),
            _event(
                event_id="e2",
                agent_id=1,
                start_ts=_dt(2026, 1, 10, 9, 25),
                end_ts=_dt(2026, 1, 10, 9, 45),
            ),
        ]
        shifts = {1: [(_dt(2026, 1, 10, 9, 0), _dt(2026, 1, 10, 12, 0))]}

        resolved, dlq = resolve_ends(events, shifts)

        assert dlq == []
        by_id = {r["event_id"]: r for r in resolved}
        assert by_id["e1"]["end_ts"] == _dt(2026, 1, 10, 9, 25)
        assert by_id["e1"]["is_inferred_end"] is True
        assert by_id["e2"]["is_inferred_end"] is False

    def test_null_end_capped_at_shift_end_when_before_next_start(self) -> None:
        events = [
            _event(
                event_id="e1",
                agent_id=1,
                start_ts=_dt(2026, 1, 10, 11, 30),
                end_ts=None,
            ),
            _event(
                event_id="e2",
                agent_id=1,
                start_ts=_dt(2026, 1, 10, 14, 0),
                end_ts=_dt(2026, 1, 10, 14, 30),
            ),
        ]
        shifts = {
            1: [
                (_dt(2026, 1, 10, 9, 0), _dt(2026, 1, 10, 12, 0)),
                (_dt(2026, 1, 10, 13, 0), _dt(2026, 1, 10, 17, 0)),
            ]
        }

        resolved, dlq = resolve_ends(events, shifts)

        assert dlq == []
        by_id = {r["event_id"]: r for r in resolved}
        assert by_id["e1"]["end_ts"] == _dt(2026, 1, 10, 12, 0)
        assert by_id["e1"]["is_inferred_end"] is True
        assert by_id["e2"]["end_ts"] == _dt(2026, 1, 10, 14, 30)
        assert by_id["e2"]["is_inferred_end"] is False

    def test_orphan_open_state_without_next_or_shift_routed_to_dlq(self) -> None:
        events = [
            _event(
                event_id="orphan",
                agent_id=1,
                start_ts=_dt(2026, 1, 10, 20, 0),
                end_ts=None,
            )
        ]
        shifts = {1: [(_dt(2026, 1, 10, 9, 0), _dt(2026, 1, 10, 17, 0))]}

        resolved, dlq = resolve_ends(events, shifts)

        assert resolved == []
        assert len(dlq) == 1
        assert dlq[0]["error_reason"] == "orphan_open_state"

    def test_post_shift_open_state_across_days_routed_to_dlq(self) -> None:
        events = [
            _event(
                event_id="post-shift-d-minus-1",
                agent_id=1,
                start_ts=_dt(2026, 1, 9, 18, 0),
                end_ts=None,
            ),
            _event(
                event_id="next-day-d",
                agent_id=1,
                start_ts=_dt(2026, 1, 10, 9, 0),
                end_ts=_dt(2026, 1, 10, 9, 30),
            ),
        ]
        shifts = {
            1: [
                (_dt(2026, 1, 9, 9, 0), _dt(2026, 1, 9, 17, 0)),
                (_dt(2026, 1, 10, 9, 0), _dt(2026, 1, 10, 17, 0)),
            ]
        }

        resolved, dlq = resolve_ends(events, shifts)

        assert len(dlq) == 1
        assert dlq[0]["error_reason"] == "orphan_open_state"
        assert "post-shift-d-minus-1" in dlq[0]["raw"]
        assert [r["event_id"] for r in resolved] == ["next-day-d"]
        assert resolved[0]["end_ts"] == _dt(2026, 1, 10, 9, 30)

    def test_negative_duration_routed_to_dlq_without_corrupting_neighbors(self) -> None:
        events = [
            _event(
                event_id="prev",
                agent_id=1,
                start_ts=_dt(2026, 1, 10, 9, 0),
                end_ts=_dt(2026, 1, 10, 9, 15),
            ),
            _event(
                event_id="bad",
                agent_id=1,
                start_ts=_dt(2026, 1, 10, 9, 20),
                end_ts=_dt(2026, 1, 10, 9, 10),
            ),
            _event(
                event_id="next",
                agent_id=1,
                start_ts=_dt(2026, 1, 10, 9, 30),
                end_ts=_dt(2026, 1, 10, 9, 45),
            ),
        ]
        shifts = {1: [(_dt(2026, 1, 10, 9, 0), _dt(2026, 1, 10, 17, 0))]}

        resolved, dlq = resolve_ends(events, shifts)

        assert len(dlq) == 1
        assert dlq[0]["error_reason"] == "negative_duration"
        by_id = {r["event_id"]: r for r in resolved}
        assert set(by_id) == {"prev", "next"}
        assert by_id["prev"]["end_ts"] == _dt(2026, 1, 10, 9, 15)
        assert by_id["prev"]["is_inferred_end"] is False
        assert by_id["next"]["end_ts"] == _dt(2026, 1, 10, 9, 45)
        assert by_id["next"]["is_inferred_end"] is False

    def test_multi_agent_sorting_is_independent(self) -> None:
        events = [
            _event(
                event_id="a2-e1",
                agent_id=2,
                start_ts=_dt(2026, 1, 10, 9, 5),
                end_ts=_dt(2026, 1, 10, 9, 50),
            ),
            _event(
                event_id="a1-e2",
                agent_id=1,
                start_ts=_dt(2026, 1, 10, 9, 30),
                end_ts=_dt(2026, 1, 10, 10, 0),
            ),
            _event(
                event_id="a1-e1",
                agent_id=1,
                start_ts=_dt(2026, 1, 10, 9, 0),
                end_ts=None,
            ),
        ]
        shifts = {
            1: [(_dt(2026, 1, 10, 9, 0), _dt(2026, 1, 10, 17, 0))],
            2: [(_dt(2026, 1, 10, 9, 0), _dt(2026, 1, 10, 17, 0))],
        }

        resolved, dlq = resolve_ends(events, shifts)

        assert dlq == []
        by_id = {r["event_id"]: r for r in resolved}
        assert by_id["a1-e1"]["end_ts"] == _dt(2026, 1, 10, 9, 30)
        assert by_id["a1-e1"]["is_inferred_end"] is True
        assert by_id["a1-e2"]["end_ts"] == _dt(2026, 1, 10, 10, 0)
        assert by_id["a1-e2"]["is_inferred_end"] is False
        # Agent 2's event must not be truncated by Agent 1's 09:30 event
        assert by_id["a2-e1"]["end_ts"] == _dt(2026, 1, 10, 9, 50)
        assert by_id["a2-e1"]["is_inferred_end"] is False


class TestToSilverRows:
    def test_midnight_crossing_event_keeps_only_run_date_rows(self) -> None:
        run_day = date(2026, 1, 10)
        events = [
            _event(
                event_id="mid-1",
                agent_id=7,
                state="On-Call",
                start_ts=_dt(2026, 1, 9, 23, 50),
                end_ts=_dt(2026, 1, 10, 0, 25),
                is_inferred_end=True,
            )
        ]

        rows = to_silver_rows(events, run_day)

        assert len(rows) == 2
        for row in rows:
            assert set(row.keys()) == SILVER_COLUMNS
            assert row["agent_id"] == 7
            assert row["interval_date"] == run_day
            assert row["state"] == "On-Call"
            assert row["is_inferred_end"] is True
            assert row["event_id"] == "mid-1"

        assert rows[0]["interval_start"] == _dt(2026, 1, 10, 0, 0)
        assert rows[0]["seconds"] == 900
        assert rows[1]["interval_start"] == _dt(2026, 1, 10, 0, 15)
        assert rows[1]["seconds"] == 600
