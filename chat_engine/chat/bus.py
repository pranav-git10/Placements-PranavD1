"""Inter-process message bus.

Single-process mode uses :class:`LocalBus`, which does nothing — every client is
attached to the same event loop, so the hub can deliver directly.

Multi-process mode is the interesting case. ``SO_REUSEPORT`` lets N worker
processes share one listening port, which is how this server gets real
parallelism despite the GIL. But it also means two users in the same room may be
served by different processes, so a message has to cross a process boundary to
reach them.

:class:`ProcessBus` does that with :mod:`multiprocessing` queues plus one
background *thread* per worker:

    worker i  --publish-->  inbound queue  -->  broker thread (parent)
                                                      |
                                            fan-out to every other worker
                                                      |
    worker j  <--reader thread--  outbound queue j <---+

The reader thread blocks on ``queue.get()`` — a blocking call that must not run
on the event loop — and hands each event back with
``loop.call_soon_threadsafe``. That is the one place in this codebase where
threads and the event loop meet, and ``call_soon_threadsafe`` is what makes it
safe: it is the only asyncio API guaranteed to be callable from another thread.
"""

from __future__ import annotations

import asyncio
import logging
import queue as _queue
import threading
from typing import Any, Callable, Protocol

__all__ = ["Bus", "LocalBus", "ProcessBus", "run_broker"]

log = logging.getLogger("chat.bus")

EventHandler = Callable[[dict[str, Any]], None]

_STOP = {"__stop__": True}


class Bus(Protocol):
    """Publish/subscribe channel between chat server nodes."""

    node_id: str

    def publish(self, event: dict[str, Any]) -> None:
        """Broadcast ``event`` to every *other* node. Never blocks the loop."""

    def bind(self, on_event: EventHandler) -> None:
        """Register the callback invoked (on the event loop) for remote events."""

    def close(self) -> None:
        """Release background resources."""


class LocalBus:
    """No-op bus for single-process deployments."""

    def __init__(self, node_id: str = "0") -> None:
        self.node_id = node_id
        self.published = 0

    def publish(self, event: dict[str, Any]) -> None:
        self.published += 1  # nothing to forward: there is only one node

    def bind(self, on_event: EventHandler) -> None:
        return None

    def close(self) -> None:
        return None


class ProcessBus:
    """Bus backed by :mod:`multiprocessing` queues and a reader thread."""

    def __init__(self, node_id: str, inbound: Any, outbound: Any) -> None:
        #: ``inbound`` is shared by every worker and drained by the broker.
        #: ``outbound`` is this worker's private delivery queue.
        self.node_id = node_id
        self._inbound = inbound
        self._outbound = outbound
        self._loop: asyncio.AbstractEventLoop | None = None
        self._on_event: EventHandler | None = None
        self._thread: threading.Thread | None = None
        self._stopped = threading.Event()
        self.published = 0
        self.received = 0

    def publish(self, event: dict[str, Any]) -> None:
        event = dict(event)
        event["_node"] = self.node_id
        try:
            self._inbound.put_nowait(event)
            self.published += 1
        except _queue.Full:
            log.warning("bus inbound queue full; dropping %s", event.get("kind"))

    def bind(self, on_event: EventHandler) -> None:
        self._loop = asyncio.get_running_loop()
        self._on_event = on_event
        self._thread = threading.Thread(
            target=self._pump, name=f"bus-reader-{self.node_id}", daemon=True
        )
        self._thread.start()

    def _pump(self) -> None:
        """Blocking loop, runs on the reader thread."""
        while not self._stopped.is_set():
            try:
                event = self._outbound.get()
            except (EOFError, OSError):
                return
            if event is None or event == _STOP:
                return
            loop, handler = self._loop, self._on_event
            if loop is None or handler is None or loop.is_closed():
                return
            self.received += 1
            try:
                loop.call_soon_threadsafe(handler, event)
            except RuntimeError:
                return  # loop shut down underneath us

    def close(self) -> None:
        self._stopped.set()
        try:
            self._outbound.put_nowait(_STOP)
        except Exception:
            pass


def run_broker(inbound: Any, outbounds: dict[str, Any], stop: Any) -> None:
    """Fan every published event out to all nodes except its origin.

    Runs on a thread in the parent process. Kept deliberately dumb: the broker
    holds no chat state, so a worker crash cannot corrupt it.
    """
    while not stop.is_set():
        try:
            event = inbound.get(timeout=0.2)
        except _queue.Empty:
            continue
        except (EOFError, OSError):
            return
        if event is None or event == _STOP:
            return
        origin = event.get("_node")
        for node_id, out in outbounds.items():
            if node_id == origin:
                continue
            try:
                out.put_nowait(event)
            except _queue.Full:
                log.warning("outbound queue for node %s is full; dropping", node_id)
