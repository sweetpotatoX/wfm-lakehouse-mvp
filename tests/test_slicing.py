"""Tests for 15-minute (and configurable) interval slicing."""

from datetime import UTC, datetime, timedelta

import pytest

from wfm.ingest.slice_intervals import slice_state


def _utc(day: int, hour: int, minute: int, second: int = 0) -> datetime:
    return datetime(2026, 1, day, hour, minute, second, tzinfo=UTC)


def test_midnight_rollover() -> None:
    result = slice_state(_utc(1, 23, 50), _utc(2, 0, 25))
    assert result == [
        (_utc(1, 23, 45), 600),
        (_utc(2, 0, 0), 900),
        (_utc(2, 0, 15), 600),
    ]


def test_inside_one_interval() -> None:
    result = slice_state(_utc(1, 10, 2), _utc(1, 10, 7))
    assert result == [(_utc(1, 10, 0), 300)]


def test_exact_boundary_end_exclusive() -> None:
    result = slice_state(_utc(1, 10, 0), _utc(1, 10, 15))
    assert result == [(_utc(1, 10, 0), 900)]


def test_zero_duration() -> None:
    assert slice_state(_utc(1, 10, 0), _utc(1, 10, 0)) == []


def test_multi_day_span() -> None:
    result = slice_state(_utc(1, 22, 0), _utc(3, 1, 0))
    assert len(result) == 108
    assert sum(seconds for _, seconds in result) == 97200
    assert result[0] == (_utc(1, 22, 0), 900)
    assert result[-1] == (_utc(3, 0, 45), 900)


def test_negative_duration_raises_value_error() -> None:
    with pytest.raises(ValueError):
        slice_state(_utc(1, 10, 15), _utc(1, 10, 0))


@pytest.mark.parametrize(
    ("start", "end", "minutes"),
    [
        (_utc(1, 10, 0, 15), _utc(1, 10, 0, 45), 15),
        (_utc(1, 10, 14, 40), _utc(1, 10, 15, 20), 15),
        (_utc(1, 10, 0, 0), _utc(1, 10, 30, 0), 15),
        (_utc(1, 9, 59, 59), _utc(1, 12, 1, 1), 15),
        (_utc(1, 23, 30, 10), _utc(2, 3, 17, 50), 15),
        (_utc(1, 8, 5, 0), _utc(1, 14, 55, 0), 15),
        (_utc(1, 0, 0, 0), _utc(1, 2, 15, 30), 30),
        (_utc(1, 23, 40, 0), _utc(2, 1, 10, 0), 30),
        (_utc(1, 10, 3, 12), _utc(1, 10, 18, 42), 5),
        (_utc(1, 10, 0, 0), _utc(1, 15, 30, 0), 60),
    ],
)
def test_slicing_invariants(start: datetime, end: datetime, minutes: int) -> None:
    result = slice_state(start, end, minutes=minutes)
    expected_seconds = int((end - start).total_seconds())
    max_slice = minutes * 60

    assert sum(seconds for _, seconds in result) == expected_seconds

    starts = [bucket for bucket, _ in result]
    assert starts == sorted(starts)
    assert len(starts) == len(set(starts))

    for bucket, seconds in result:
        assert bucket.tzinfo is not None
        assert bucket.utcoffset() == timedelta(0)
        assert bucket.second == 0
        assert bucket.microsecond == 0
        assert bucket.minute % minutes == 0
        assert isinstance(seconds, int)
        assert 0 < seconds <= max_slice


def test_non_default_minutes_30() -> None:
    result = slice_state(_utc(1, 10, 10), _utc(1, 11, 20), minutes=30)
    assert result == [
        (_utc(1, 10, 0), 1200),
        (_utc(1, 10, 30), 1800),
        (_utc(1, 11, 0), 1200),
    ]


def test_subsecond_timestamp_raises_value_error() -> None:
    with pytest.raises(ValueError):
        slice_state(datetime(2026, 1, 1, 10, 0, 0, 500000, tzinfo=UTC), _utc(1, 10, 1))
    with pytest.raises(ValueError):
        slice_state(_utc(1, 10, 0), datetime(2026, 1, 1, 10, 1, 0, 1, tzinfo=UTC))


def test_non_divisor_minutes_align_to_epoch_grid() -> None:
    epoch = datetime(1970, 1, 1, tzinfo=UTC)
    s1 = slice_state(_utc(1, 0, 50), _utc(1, 1, 10), minutes=7)
    s2 = slice_state(_utc(1, 0, 55), _utc(1, 1, 15), minutes=7)
    assert sum(secs for _, secs in s1) == 1200
    assert sum(secs for _, secs in s2) == 1200
    for bucket, _ in s1 + s2:
        elapsed = int((bucket - epoch).total_seconds())
        assert elapsed % (7 * 60) == 0
    # Shared middle buckets must align identically across the hour boundary.
    assert {b for b, _ in s1} & {b for b, _ in s2}
    assert {b for b, _ in s1 if b >= _utc(1, 0, 56) and b < _utc(1, 1, 10)} == {
        b for b, _ in s2 if b >= _utc(1, 0, 56) and b < _utc(1, 1, 10)
    }
