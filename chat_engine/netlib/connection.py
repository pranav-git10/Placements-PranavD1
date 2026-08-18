"""A framed, backpressure-aware connection over an asyncio stream pair.

The important design decision here is that :meth:`Connection.send` is
*synchronous and non-blocking*. It drops the message into a bounded outbox and
returns; a dedicated writer task drains that outbox and does the actual
``await writer.drain()``.

Why it matters: a chat server broadcasts one message to every client in a loop.
If ``send`` awaited the socket, a single client on a slow link — or one that has
stopped reading entirely — would stall the broadcast for *everyone*. With a
bounded outbox the slow client's queue fills up, :class:`SlowConsumer` is raised
for that client alone, and the server evicts it while everybody else carries on.
This is the async equivalent of the "one strand per connection plus a write
queue" pattern you would hand-roll with Boost.Asio.
"""

from __future__ import annotations

import asyncio
import itertools
from typing import Any, AsyncIterator, Mapping

from .codec import MAX_FRAME_SIZE, encode, read_frame

__all__ = ["Connection", "ConnectionClosed", "SlowConsumer"]

_ID_SEQUENCE = itertools.count(1)


class ConnectionClosed(Exception):
    """Attempted to use a connection that is closed or closing."""


class SlowConsumer(Exception):
    """The peer is not draining its socket fast enough; its outbox overflowed."""


class _Shutdown:
    """Sentinel pushed onto the outbox to stop the writer task cleanly."""


class Connection:
    """Message-oriented wrapper around an asyncio stream pair."""

    def __init__(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
        *,
        send_queue_size: int = 256,
        max_frame_size: int = MAX_FRAME_SIZE,
    ) -> None:
        self.id: int = next(_ID_SEQUENCE)
        self.peer: Any = writer.get_extra_info("peername")
        self.max_frame_size = max_frame_size

        self._reader = reader
        self._writer = writer
        self._outbox: asyncio.Queue[Any] = asyncio.Queue(maxsize=send_queue_size)
        self._writer_task: asyncio.Task[None] | None = None
        self._closed = False
        self.messages_sent = 0
        self.messages_received = 0

    # ------------------------------------------------------------------ #
    # lifecycle
    # ------------------------------------------------------------------ #

    def start(self) -> None:
        """Spawn the writer task. Must be called from inside the event loop."""
        if self._writer_task is None:
            self._writer_task = asyncio.create_task(
                self._drain_outbox(), name=f"conn-{self.id}-writer"
            )

    @property
    def closed(self) -> bool:
        return self._closed

    async def aclose(self) -> None:
        """Flush whatever is already queued, then close the socket."""
        if self._closed:
            return
        self._closed = True

        if self._writer_task is not None:
            # The sentinel is queued *behind* any pending messages, so a client
            # that is being kicked still receives the reason why.
            try:
                self._outbox.put_nowait(_Shutdown)
            except asyncio.QueueFull:
                self._writer_task.cancel()
            try:
                await asyncio.wait_for(asyncio.shield(self._writer_task), timeout=5.0)
            except (asyncio.TimeoutError, asyncio.CancelledError):
                self._writer_task.cancel()
            except Exception:
                pass

        try:
            self._writer.close()
            await self._writer.wait_closed()
        except (OSError, asyncio.CancelledError):
            pass

    async def __aenter__(self) -> "Connection":
        self.start()
        return self

    async def __aexit__(self, *exc_info: object) -> None:
        await self.aclose()

    # ------------------------------------------------------------------ #
    # sending
    # ------------------------------------------------------------------ #

    def send(self, message: Mapping[str, Any]) -> None:
        """Queue ``message`` for delivery. Never blocks, never awaits.

        Raises :class:`SlowConsumer` if the outbox is full and
        :class:`ConnectionClosed` if the connection is already shutting down.
        """
        if self._closed:
            raise ConnectionClosed(f"connection {self.id} is closed")
        try:
            self._outbox.put_nowait(message)
        except asyncio.QueueFull:
            raise SlowConsumer(
                f"connection {self.id} ({self.peer}) has a full outbox"
            ) from None

    async def _drain_outbox(self) -> None:
        try:
            while True:
                message = await self._outbox.get()
                if message is _Shutdown:
                    return
                self._writer.write(encode(message, max_frame_size=self.max_frame_size))
                await self._writer.drain()
                self.messages_sent += 1
        except (ConnectionResetError, BrokenPipeError, OSError):
            # Peer vanished mid-write. The reader side will notice too and the
            # server's handler will tear the connection down.
            self._closed = True
        except asyncio.CancelledError:
            raise

    # ------------------------------------------------------------------ #
    # receiving
    # ------------------------------------------------------------------ #

    async def recv(self) -> dict[str, Any]:
        """Await the next message. Raises on disconnect or protocol violation."""
        message = await read_frame(self._reader, max_frame_size=self.max_frame_size)
        self.messages_received += 1
        return message

    async def __aiter__(self) -> AsyncIterator[dict[str, Any]]:
        """Iterate messages until the peer disconnects cleanly."""
        while True:
            try:
                yield await self.recv()
            except (asyncio.IncompleteReadError, ConnectionResetError, BrokenPipeError):
                return
