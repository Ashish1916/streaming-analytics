"""Tumbling event-time window math."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone


def window_bounds(ts: datetime, size_seconds: int) -> tuple[datetime, datetime]:
    """Return [start, end) of the tumbling window containing ``ts`` (epoch-aligned)."""
    start_epoch = (int(ts.timestamp()) // size_seconds) * size_seconds
    start = datetime.fromtimestamp(start_epoch, tz=timezone.utc)
    return start, start + timedelta(seconds=size_seconds)


@dataclass(frozen=True)
class WindowResult:
    window_start: datetime
    window_end: datetime
    key: str
    event_count: int
    total_value: float
