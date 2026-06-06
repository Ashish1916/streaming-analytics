from datetime import datetime, timezone

from streaming_analytics.aggregator import WindowedAggregator
from streaming_analytics.events import Event


def _ev(second: int, key: str = "a", value: float = 1.0) -> Event:
    return Event(datetime(2024, 1, 1, 0, 0, second, tzinfo=timezone.utc), key, value)


def test_events_in_same_window_aggregate():
    agg = WindowedAggregator(window_seconds=60, allowed_lateness_seconds=0)
    for _ in range(3):
        agg.process(_ev(10, "a", 2.0))
    results = agg.flush()
    assert len(results) == 1
    assert results[0].event_count == 3
    assert results[0].total_value == 6.0


def test_watermark_closes_window_and_emits():
    agg = WindowedAggregator(window_seconds=60, allowed_lateness_seconds=0)
    agg.process(_ev(10))  # window [00:00, 01:00)
    # an event at 01:05 pushes the watermark to 01:05 -> first window (ends 01:00) closes
    emitted = agg.process(Event(datetime(2024, 1, 1, 0, 1, 5, tzinfo=timezone.utc), "a", 1.0))
    assert len(emitted) == 1
    assert emitted[0].window_start == datetime(2024, 1, 1, 0, 0, 0, tzinfo=timezone.utc)


def test_late_event_is_dropped():
    agg = WindowedAggregator(window_seconds=60, allowed_lateness_seconds=0)
    # advance watermark well past the first window
    agg.process(Event(datetime(2024, 1, 1, 0, 5, 0, tzinfo=timezone.utc), "a", 1.0))
    # now a straggler for the 00:00 window arrives — its window is long closed
    emitted = agg.process(_ev(10))
    assert agg.late_events == 1
    # the straggler must not appear in any emitted/flushed window
    remaining = emitted + agg.flush()
    assert all(r.window_start.minute != 0 for r in remaining)


def test_allowed_lateness_keeps_window_open():
    agg = WindowedAggregator(window_seconds=60, allowed_lateness_seconds=30)
    agg.process(_ev(10))
    # event at 01:20: watermark = 01:20 - 30s = 00:50 < 01:00, so window stays open
    emitted = agg.process(Event(datetime(2024, 1, 1, 0, 1, 20, tzinfo=timezone.utc), "a", 1.0))
    assert emitted == []  # not yet closed
    # a straggler for the first window is still accepted (within lateness)
    agg.process(_ev(15))
    closing = agg.flush()
    first = next(r for r in closing if r.window_start.minute == 0)
    assert first.event_count == 2  # both 00:00-window events counted
