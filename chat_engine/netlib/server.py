"""A small, protocol-agnostic asynchronous TCP server.

``TCPServer`` knows nothing about chat. It accepts connections, wraps each in a
:class:`~netlib.connection.Connection`, hands it to a user-supplied coroutine,
and guarantees the connection is torn down afterwards. The chat application in
``chat/`` is one user of it; the benchmark harness is another.

Two knobs are worth calling out:

``reuse_port``
    Sets ``SO_REUSEPORT``, which lets several *processes* bind the same port and
    have the kernel load-balance incoming connections between them. This is how
    the multi-process mode gets past the GIL — see ``chat/cluster.py``.

``connection_limit``
    A hard cap on concurrent connections, so the server sheds load instead of
    falling over.
"""

from __future__ import annotations

import asyncio
import logging
import socket
from typing import Awaitable, Callable

from .codec import MAX_FRAME_SIZE
from .connection import Connection, ConnectionClosed

__all__ = ["TCPServer"]

log = logging.getLogger("netlib.server")

Handler = Callable[[Connection], Awaitable[None]]


class TCPServer:
    """Accept framed connections and dispatch each to ``handler``."""

    def __init__(
        self,
        host: str,
        port: int,
        handler: Handler,
        *,
        reuse_port: bool = False,
        backlog: int = 512,
        connection_limit: int = 10_000,
        send_queue_size: int = 256,
        max_frame_size: int = MAX_FRAME_SIZE,
        name: str = "netlib",
        bind: bool = True,
    ) -> None:
        self.host = host
        self.port = port
        self.name = name
        self._handler = handler
        self._reuse_port = reuse_port
        self._bind = bind
        self._backlog = backlog
        self._connection_limit = connection_limit
        self._send_queue_size = send_queue_size
        self._max_frame_size = max_frame_size

        self._server: asyncio.Server | None = None
        self._connections: set[Connection] = set()
        self._tasks: set[asyncio.Task[None]] = set()
        self._closing = False
        self.connections_accepted = 0
        self.connections_rejected = 0

    # ------------------------------------------------------------------ #

    @property
    def connection_count(self) -> int:
        return len(self._connections)

    async def adopt(self, sock: socket.socket) -> None:
        """Take ownership of a socket that somebody else accepted.

        Used by handoff dispatch, where the parent process owns the listening
        socket and passes accepted file descriptors down to workers. The socket
        arrives already connected, so there is no accept step — we just wrap it
        in the same reader/writer pair ``asyncio.start_server`` would have built
        and route it into the ordinary handler.
        """
        loop = asyncio.get_running_loop()
        sock.setblocking(False)
        reader = asyncio.StreamReader(loop=loop)
        protocol = asyncio.StreamReaderProtocol(reader, self._on_client, loop=loop)
        await loop.connect_accepted_socket(lambda: protocol, sock)

    async def start(self) -> None:
        """Bind and begin accepting. Returns once the socket is listening."""
        if not self._bind:
            log.info("[%s] ready for handed-off connections", self.name)
            return
        if self._reuse_port:
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEPORT, 1)
            sock.setblocking(False)
            sock.bind((self.host, self.port))
            self._server = await asyncio.start_server(
                self._on_client, sock=sock, backlog=self._backlog
            )
        else:
            self._server = await asyncio.start_server(
                self._on_client,
                self.host,
                self.port,
                backlog=self._backlog,
                reuse_address=True,
            )
        # Port 0 asks the kernel for a free port; record which one we got so
        # callers (and tests) can find us.
        sockets = self._server.sockets or ()
        if sockets:
            self.port = sockets[0].getsockname()[1]
        log.info("[%s] listening on %s:%d", self.name, self.host, self.port)

    async def serve_forever(self) -> None:
        if self._server is None:
            await self.start()
        if self._server is None:
            # Handoff mode: we own no listening socket. Connections arrive via
            # adopt(); just stay alive until cancelled.
            await asyncio.Event().wait()
            return
        async with self._server:
            await self._server.serve_forever()

    async def stop(self, *, grace: float = 5.0) -> None:
        """Stop accepting, then close every live connection."""
        if self._closing:
            return
        self._closing = True

        if self._server is not None:
            self._server.close()
            try:
                await self._server.wait_closed()
            except (OSError, asyncio.CancelledError):
                pass

        log.info("[%s] draining %d connection(s)", self.name, len(self._connections))
        await asyncio.gather(
            *(conn.aclose() for conn in list(self._connections)),
            return_exceptions=True,
        )

        if self._tasks:
            _, pending = await asyncio.wait(set(self._tasks), timeout=grace)
            for task in pending:
                task.cancel()

    # ------------------------------------------------------------------ #

    async def _on_client(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        if self._closing or len(self._connections) >= self._connection_limit:
            self.connections_rejected += 1
            writer.close()
            return

        # Chat is a latency-sensitive, small-message workload: Nagle's algorithm
        # would hold a message back waiting for more data to coalesce with.
        sock = writer.get_extra_info("socket")
        if sock is not None:
            try:
                sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            except OSError:
                pass

        conn = Connection(
            reader,
            writer,
            send_queue_size=self._send_queue_size,
            max_frame_size=self._max_frame_size,
        )
        conn.start()
        self._connections.add(conn)
        self.connections_accepted += 1

        task = asyncio.current_task()
        if task is not None:
            self._tasks.add(task)
        try:
            await self._handler(conn)
        except (
            asyncio.IncompleteReadError,
            ConnectionResetError,
            BrokenPipeError,
            ConnectionClosed,
        ):
            pass  # ordinary disconnect, including a connection we closed ourselves
        except asyncio.CancelledError:
            raise
        except Exception:
            log.exception("[%s] handler failed for %s", self.name, conn.peer)
        finally:
            self._connections.discard(conn)
            if task is not None:
                self._tasks.discard(task)
            await conn.aclose()
