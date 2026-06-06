"""Event model and a deterministic event generator that simulates a real stream:
events arrive roughly in event-time order, but some arrive out of order and a few
arrive *very* late (after their window would normally have closed).
"""

from __future__ import annotations

import random
from dataclasses import dataclass
from datetime import datetime, timedelta

KEYS = ["checkout", "page_view", "add_to_cart", "search", "signup"]


@dataclass(frozen=True)
class Event:
    event_time: datetime  # when the event actually happened (event time, not arrival)
    key: str
    value: float


def generate(
    *,
    n: int = 500,
    seed: int = 42,
    start: str = "2024-01-01T00:00:00+00:00",
    span_seconds: int = 600,
    late_fraction: float = 0.05,
) -> list[Event]:
    """Return ``n`` events in *arrival* order (not event-time order)."""
    rng = random.Random(seed)
    base = datetime.fromisoformat(start)

    arrivals: list[tuple[datetime, Event]] = []
    for _ in range(n):
        event_time = base + timedelta(seconds=rng.uniform(0, span_seconds))
        if rng.random() < late_fraction:
            delay = rng.uniform(span_seconds, span_seconds * 2)  # arrives very late
        else:
            delay = rng.uniform(0, 5)  # arrives promptly
        arrival = event_time + timedelta(seconds=delay)
        arrivals.append(
            (arrival, Event(event_time, rng.choice(KEYS), round(rng.uniform(1, 100), 2)))
        )

    arrivals.sort(key=lambda pair: pair[0])  # the order the processor sees them
    return [event for _, event in arrivals]
