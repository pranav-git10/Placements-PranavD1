"""Client-side counterpart to :mod:`netlib.server`."""

from __future__ import annotations

import asyncio
import socket

from .codec import MAX_FRAME_SIZE
from .connection import Connection

__all__ = ["connect"]


async def connect(
    host: str,
    port: int,
    *,
    send_queue_size: int = 256,
    max_frame_size: int = MAX_FRAME_SIZE,
    timeout: float | None = 10.0,
) -> Connection:
    """Open a framed connection to a :class:`~netlib.server.TCPServer`.

    The returned connection already has its writer task running, so
    :meth:`Connection.send` is usable immediately.
    """
    async with asyncio.timeout(timeout):
        reader, writer = await asyncio.open_connection(host, port)

    sock = writer.get_extra_info("socket")
    if sock is not None:
        try:
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        except OSError:
            pass

    conn = Connection(
        reader, writer, send_queue_size=send_queue_size, max_frame_size=max_frame_size
    )
    conn.start()
    return conn
