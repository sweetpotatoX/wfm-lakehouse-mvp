"""Interval slicing utilities for WFM shifts and states."""

from datetime import UTC, datetime, timedelta

_EPOCH_UTC = datetime(1970, 1, 1, tzinfo=UTC)


def slice_state(start: datetime, end: datetime, minutes: int = 15) -> list[tuple[datetime, int]]:
    """Split [start, end) into aligned UTC buckets with overlap durations in seconds."""
    if minutes <= 0:
        raise ValueError("minutes must be positive")
    if start.utcoffset() is None or end.utcoffset() is None:
        raise ValueError("start and end must be timezone-aware")

    start_utc = start.astimezone(UTC)
    end_utc = end.astimezone(UTC)
    if start_utc.microsecond != 0 or end_utc.microsecond != 0:
        raise ValueError("start and end must not have sub-second precision")
    if end_utc < start_utc:
        raise ValueError("end must not be before start")
    if end_utc == start_utc:
        return []

    step_seconds = minutes * 60
    step = timedelta(seconds=step_seconds)
    delta = start_utc - _EPOCH_UTC
    elapsed_seconds = delta.days * 86400 + delta.seconds
    bucket = _EPOCH_UTC + timedelta(seconds=(elapsed_seconds // step_seconds) * step_seconds)

    slices: list[tuple[datetime, int]] = []
    while bucket < end_utc:
        bucket_end = bucket + step
        overlap = int((min(end_utc, bucket_end) - max(start_utc, bucket)).total_seconds())
        if overlap > 0:
            slices.append((bucket, overlap))
        bucket = bucket_end
    return slices
