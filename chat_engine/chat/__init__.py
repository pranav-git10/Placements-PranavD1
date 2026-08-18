"""chat — a real-time messaging application built on :mod:`netlib`.

    protocol  wire vocabulary, validation, client-side command parsing
    hub       routing core: rooms, roster, fan-out, slow-client eviction
    server    per-connection state machine and command dispatch
    client    interactive terminal client
    bus       inter-process replication (multi-process mode only)
    cluster   SO_REUSEPORT multi-process launcher
"""

from .bus import Bus, LocalBus, ProcessBus
from .client import ChatClient, run_client
from .hub import Hub, NameTaken, RemoteUser, Session
from .server import ChatServer, RateLimiter

__all__ = [
    "ChatServer",
    "ChatClient",
    "RateLimiter",
    "Hub",
    "Session",
    "RemoteUser",
    "NameTaken",
    "Bus",
    "LocalBus",
    "ProcessBus",
    "run_client",
]

__version__ = "1.0.0"
