from datetime import datetime, timezone

from streaming_analytics.windows import window_bounds


def test_window_bounds_align_to_epoch():
    ts = datetime(2024, 1, 1, 0, 0, 30, tzinfo=timezone.utc)
    start, end = window_bounds(ts, 60)
    assert start == datetime(2024, 1, 1, 0, 0, 0, tzinfo=timezone.utc)
    assert end == datetime(2024, 1, 1, 0, 1, 0, tzinfo=timezone.utc)


def test_event_on_boundary_belongs_to_next_window():
    ts = datetime(2024, 1, 1, 0, 1, 0, tzinfo=timezone.utc)
    start, end = window_bounds(ts, 60)
    assert start == datetime(2024, 1, 1, 0, 1, 0, tzinfo=timezone.utc)
