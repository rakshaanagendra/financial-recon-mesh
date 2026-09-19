"""Asynchronous telemetry bus connecting the simulation, detector, settlement graph and dashboard.

Publishers call ``publish`` synchronously from inside the event loop; each
subscriber owns an ``asyncio.Queue``.  A bounded ring buffer keeps the most
recent events so late subscribers (a dashboard tab opened mid-run) receive the
running system ledger log immediately.
"""
from __future__ import annotations

import asyncio
import itertools
import logging
import time
from collections import deque
from typing import Any, Callable, Iterable

log = logging.getLogger("mesh.bus")

LEVELS = ("debug", "info", "success", "warn", "error")


class TelemetryBus:
    def __init__(self, history: int = 600, clock: Callable[[], float] = time.time):
        self._subscribers: set[asyncio.Queue] = set()
        self._history: deque[dict[str, Any]] = deque(maxlen=history)
        self._seq = itertools.count(1)
        self.clock = clock
        self.published = 0
        self.dropped = 0

    # ------------------------------------------------------------------ publish
    def publish(
        self,
        event_type: str,
        payload: dict[str, Any] | None = None,
        *,
        level: str = "info",
        message: str = "",
    ) -> dict[str, Any]:
        if level not in LEVELS:
            level = "info"
        event = {
            "seq": next(self._seq),
            "ts": round(self.clock(), 3),
            "type": event_type,
            "level": level,
            "message": message,
            "payload": payload or {},
        }
        self._history.append(event)
        self.published += 1
        for queue in list(self._subscribers):
            try:
                queue.put_nowait(event)
            except asyncio.QueueFull:
                # Slow consumer: drop its oldest event rather than stalling publishers.
                try:
                    queue.get_nowait()
                except asyncio.QueueEmpty:
                    pass
                try:
                    queue.put_nowait(event)
                except asyncio.QueueFull:
                    self.dropped += 1
        return event

    def sink(self) -> Callable[[str, dict[str, Any], str, str], None]:
        """Adapter matching the simulation engine's ``on_event`` callback signature."""

        def _sink(event_type: str, payload: dict[str, Any], level: str, message: str) -> None:
            self.publish(event_type, payload, level=level, message=message)

        return _sink

    # ---------------------------------------------------------------- subscribe
    def subscribe(self, maxsize: int = 2000) -> asyncio.Queue:
        queue: asyncio.Queue = asyncio.Queue(maxsize=maxsize)
        self._subscribers.add(queue)
        return queue

    def unsubscribe(self, queue: asyncio.Queue) -> None:
        self._subscribers.discard(queue)

    @property
    def subscriber_count(self) -> int:
        return len(self._subscribers)

    # ------------------------------------------------------------------ history
    def recent(self, limit: int = 200, types: Iterable[str] | None = None, min_level: str | None = None) -> list[dict[str, Any]]:
        wanted = set(types) if types else None
        floor = LEVELS.index(min_level) if min_level in LEVELS else 0
        out: list[dict[str, Any]] = []
        for event in reversed(self._history):
            if wanted and event["type"] not in wanted:
                continue
            if LEVELS.index(event["level"]) < floor:
                continue
            out.append(event)
            if len(out) >= limit:
                break
        out.reverse()
        return out

    def stats(self) -> dict[str, Any]:
        return {
            "published": self.published,
            "dropped": self.dropped,
            "subscribers": self.subscriber_count,
            "buffered": len(self._history),
        }
