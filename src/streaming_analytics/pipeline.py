"""Drive the stream: generate → aggregate (event-time windows) → sink to DuckDB."""

from __future__ import annotations

from pathlib import Path

from .aggregator import WindowedAggregator
from .config import settings
from .events import generate
from .sink import DuckDBSink


def run(
    *,
    db_path: Path | str | None = None,
    n: int = 500,
    seed: int = 42,
    window_seconds: int | None = None,
    allowed_lateness_seconds: int | None = None,
) -> dict:
    """Process a simulated stream and persist finalized windows. Returns run stats."""
    db_path = db_path if db_path is not None else settings.db_path
    window_seconds = window_seconds or settings.window_seconds
    allowed_lateness_seconds = (
        allowed_lateness_seconds
        if allowed_lateness_seconds is not None
        else settings.allowed_lateness_seconds
    )

    aggregator = WindowedAggregator(
        window_seconds=window_seconds, allowed_lateness_seconds=allowed_lateness_seconds
    )
    sink = DuckDBSink(db_path)
    windows_written = 0
    try:
        for event in generate(n=n, seed=seed):
            windows_written += sink.write(aggregator.process(event))
        windows_written += sink.write(aggregator.flush())  # close remaining windows
    finally:
        sink.close()

    return {
        "processed_events": aggregator.processed_events,
        "late_events_dropped": aggregator.late_events,
        "windows_written": windows_written,
    }
