"""netlib — a reusable asynchronous TCP/IP messaging library.

The layering mirrors what you would build on top of Boost.Asio in C++, minus the
boilerplate: a framing codec, a connection object that owns its own write queue,
and a server that turns accepted sockets into connections.

    codec       length-prefixed JSON framing (the wire format)
    connection  message-oriented duplex channel with a bounded outbox
    server      accept loop, connection registry, graceful shutdown
    client      the dialling side of the same channel

Nothing in this package knows what a "chat room" is. That lives in ``chat/``.
"""

from .client import connect
from .codec import (
    HEADER_SIZE,
    MAX_FRAME_SIZE,
    FrameTooLarge,
    ProtocolError,
    decode,
    encode,
    read_frame,
)
from .connection import Connection, ConnectionClosed, SlowConsumer
from .server import TCPServer

__all__ = [
    "Connection",
    "ConnectionClosed",
    "SlowConsumer",
    "TCPServer",
    "connect",
    "encode",
    "decode",
    "read_frame",
    "ProtocolError",
    "FrameTooLarge",
    "HEADER_SIZE",
    "MAX_FRAME_SIZE",
]

__version__ = "1.0.0"
