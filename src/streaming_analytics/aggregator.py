"""Event-time windowed aggregation with a watermark and late-event handling.

The aggregator keeps per-(window, key) running aggregates. A **watermark** —
``max_event_time_seen - allowed_lateness`` — tracks how complete event time is. A
window is *closed* (emitted, then dropped from state) once the watermark passes its
end. An event whose window is already closed is counted as **late** and discarded,
mirroring how stream processors (Flink, Spark Structured Streaming) handle late data.
"""

from __future__ import annotations

from datetime import datetime, timedelta

from .events import Event
from .windows import WindowResult, window_bounds


class WindowedAggregator:
    def __init__(self, *, window_seconds: int, allowed_lateness_seconds: int) -> None:
        self.window_seconds = window_seconds
        self.allowed_lateness = timedelta(seconds=allowed_lateness_seconds)
        self._state: dict[tuple[datetime, str], list] = {}  # (window_start, key) -> [count, total]
        self._max_event_time: datetime | None = None
        self.processed_events = 0
        self.late_events = 0

    @property
    def watermark(self) -> datetime | None:
        if self._max_event_time is None:
            return None
        return self._max_event_time - self.allowed_lateness

    def process(self, event: Event) -> list[WindowResult]:
        """Ingest one event; return any windows that the new watermark closes."""
        self.processed_events += 1
        if self._max_event_time is None or event.event_time > self._max_event_time:
            self._max_event_time = event.event_time

        window_start, window_end = window_bounds(event.event_time, self.window_seconds)

        if window_end <= self.watermark:  # its window already closed -> too late
            self.late_events += 1
            return self._close_ready()

        bucket = self._state.setdefault((window_start, event.key), [0, 0.0])
        bucket[0] += 1
        bucket[1] += event.value
        return self._close_ready()

    def _close_ready(self) -> list[WindowResult]:
        watermark = self.watermark
        ready: list[WindowResult] = []
        for (start, key), (count, total) in list(self._state.items()):
            end = start + timedelta(seconds=self.window_seconds)
            if end <= watermark:
                ready.append(WindowResult(start, end, key, count, total))
                del self._state[(start, key)]
        return sorted(ready, key=lambda r: (r.window_start, r.key))

    def flush(self) -> list[WindowResult]:
        """Close all remaining open windows (call once the stream ends)."""
        results = [
            WindowResult(start, start + timedelta(seconds=self.window_seconds), key, c, t)
            for (start, key), (c, t) in self._state.items()
        ]
        self._state.clear()
        return sorted(results, key=lambda r: (r.window_start, r.key))
