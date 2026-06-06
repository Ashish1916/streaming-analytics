# streaming-analytics

Event-time **windowed stream analytics** with **watermarks** and **late-event
handling**, sinking finalized windows to DuckDB.

The hard part of streaming isn't counting — it's *event time*. Events arrive out of
order and some arrive late, so "which window does this belong to, and is it too late
to count?" is the real question. This project implements the standard answer —
tumbling windows + a watermark — the same model used by Flink and Spark Structured
Streaming, in a small, fully tested, dependency-light package.

## The streaming model

- **Tumbling windows** of `N` seconds, aligned to the epoch, keyed by event type.
- **Watermark** = `max_event_time_seen − allowed_lateness`. It's the system's belief
  about "how complete is event time so far."
- **Window closing.** A window is emitted (and dropped from memory) once the watermark
  passes its end — so state stays bounded even on an unbounded stream.
- **Late events.** An event whose window has already closed is counted as *late* and
  discarded. `allowed_lateness` is the grace period that keeps a window open for
  stragglers before it closes.

```
arrival order (out of order!) ─▶ WindowedAggregator ─▶ closed windows ─▶ DuckDB
   e@00:10  e@00:55  e@01:05 ...        │
                                        ├─ watermark advances as max event time grows
                                        ├─ closes windows the watermark has passed
                                        └─ drops events whose window already closed (late)
```

The generator simulates a realistic stream: events are delivered in **arrival** order
(not event-time order), and ~5% arrive *very* late — so the watermark and late-drop
logic are actually exercised.

## Quickstart

```bash
uv sync
uv run stream run -n 1000               # process 1000 events into DuckDB
uv run stream run -n 1000 --window 30 --lateness 10
```

```
{'processed_events': 1000, 'late_events_dropped': 37, 'windows_written': 52}

top windows by event_count:
┌─────────────────────┬───────────┬─────────────┬─────────────┐
│    window_start     │    key    │ event_count │ total_value │
│ ...                 │ checkout  │     ...     │     ...     │
```

## Correctness

A key invariant is tested directly: **every event is either aggregated into exactly
one window or dropped as late** —

```
sum(event_count over all windows) + late_events_dropped == processed_events
```

Plus unit tests for window alignment, watermark-driven closing, late-event dropping,
and that `allowed_lateness` keeps a window open for stragglers.

## Design decisions

- **Event time, not processing time.** Windows are assigned by when an event *happened*,
  so the results are correct regardless of arrival order — the whole point of the model.
- **Bounded state.** Closing windows on the watermark means memory doesn't grow with the
  stream; only currently-open windows are held.
- **Explicit late-data policy.** Late events are counted and dropped (not silently lost),
  and `allowed_lateness` is a tunable knob — the trade-off every streaming job must make.
- **Sink is swappable.** Finalized windows go to DuckDB here; the same `WindowResult`
  stream could feed Kafka, a warehouse, or a dashboard. In production the *source* would
  be Kafka/Kinesis instead of the simulator — the windowing logic is unchanged.

## Project layout

```
src/streaming_analytics/
  events.py      # Event model + deterministic out-of-order stream generator
  windows.py     # tumbling-window math + WindowResult
  aggregator.py  # watermark + windowed aggregation + late-event handling  ← core
  sink.py        # DuckDB sink for finalized windows
  pipeline.py    # generate -> aggregate -> sink
  cli.py         # `stream run`
tests/           # window math, watermark/late-drop semantics, end-to-end invariant
```

## Tech stack

Python 3.12 · uv · DuckDB · pytest · ruff · GitHub Actions
