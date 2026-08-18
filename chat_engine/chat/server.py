"""The chat application: handshake, command dispatch, and per-client policy.

``ChatServer`` supplies the connection handler that :class:`netlib.TCPServer`
calls for each accepted socket. One handler coroutine runs per client, so the
per-connection state machine reads top-to-bottom instead of being scattered
across callbacks — the practical advantage of ``async``/``await`` over the
callback style you end up with in Boost.Asio.
"""

from __future__ import annotations

import asyncio
import logging
import time
from typing import Any

from netlib import Connection, ConnectionClosed, TCPServer

from . import protocol
from .bus import Bus
from .hub import Hub, NameTaken, Session

__all__ = ["ChatServer", "RateLimiter"]

log = logging.getLogger("chat.server")

HANDSHAKE_TIMEOUT = 30.0
IDLE_TIMEOUT = 900.0
MAX_VIOLATIONS = 20


class RateLimiter:
    """Token bucket. ``rate`` messages per second, bursting up to ``capacity``.

    Set ``rate`` to 0 to disable (used by the benchmark harness, which
    deliberately floods the server).
    """

    __slots__ = ("rate", "capacity", "_tokens", "_updated")

    def __init__(self, rate: float, capacity: float | None = None) -> None:
        self.rate = rate
        self.capacity = capacity if capacity is not None else max(rate * 2, 1.0)
        self._tokens = self.capacity
        self._updated = time.monotonic()

    def allow(self) -> bool:
        if self.rate <= 0:
            return True
        now = time.monotonic()
        self._tokens = min(self.capacity, self._tokens + (now - self._updated) * self.rate)
        self._updated = now
        if self._tokens >= 1.0:
            self._tokens -= 1.0
            return True
        return False


class ChatServer:
    def __init__(
        self,
        host: str = "127.0.0.1",
        port: int = 8765,
        *,
        node_id: str = "0",
        bus: Bus | None = None,
        message_rate: float = 50.0,
        send_queue_size: int = 256,
        connection_limit: int = 10_000,
        reuse_port: bool = False,
        bind: bool = True,
    ) -> None:
        self.host = host
        self.port = port
        self.node_id = node_id
        self.message_rate = message_rate
        self.hub = Hub(bus, node_id=node_id)
        self.started_at = time.time()
        self._server = TCPServer(
            host,
            port,
            self._handle_client,
            reuse_port=reuse_port,
            connection_limit=connection_limit,
            send_queue_size=send_queue_size,
            name=f"chat-{node_id}",
            bind=bind,
        )

    # ------------------------------------------------------------------ #

    @property
    def transport(self) -> TCPServer:
        """The underlying netlib server (accept loop, connection registry)."""
        return self._server

    async def start(self) -> None:
        self.hub.attach()
        await self._server.start()
        self.port = self._server.port  # resolved, in case port 0 was requested

    async def serve_forever(self) -> None:
        await self.start()
        await self._server.serve_forever()

    async def stop(self) -> None:
        for session in self.hub.local_sessions():
            try:
                session.conn.send(protocol.system("server is shutting down"))
            except Exception:
                pass
        await self._server.stop()
        self.hub.bus.close()

    def stats(self) -> dict[str, Any]:
        return {
            **self.hub.stats(),
            "uptime_s": round(time.time() - self.started_at, 1),
            "connections_accepted": self._server.connections_accepted,
            "connections_rejected": self._server.connections_rejected,
            "connections_open": self._server.connection_count,
        }

    # ------------------------------------------------------------------ #
    # per-connection lifecycle
    # ------------------------------------------------------------------ #

    async def _handle_client(self, conn: Connection) -> None:
        session = await self._handshake(conn)
        if session is None:
            return

        limiter = RateLimiter(self.message_rate)
        violations = 0
        try:
            while True:
                try:
                    message = await asyncio.wait_for(conn.recv(), timeout=IDLE_TIMEOUT)
                except asyncio.TimeoutError:
                    conn.send(protocol.system("disconnected after 15 minutes idle"))
                    break

                if not limiter.allow():
                    violations += 1
                    conn.send(protocol.error("rate_limited", "slow down"))
                    if violations >= MAX_VIOLATIONS:
                        conn.send(protocol.error("kicked", "too many messages"))
                        break
                    continue

                if await self._dispatch(session, message) is False:
                    break
        except ConnectionClosed:
            # The hub evicted us (slow consumer) while we were mid-request.
            pass
        except (asyncio.IncompleteReadError, ConnectionResetError, BrokenPipeError):
            pass  # ordinary disconnect
        finally:
            self.hub.remove(session)
            log.info("%s disconnected (%s)", session.name, session.address)

    async def _handshake(self, conn: Connection) -> Session | None:
        """Read the opening ``hello`` and register the session."""
        try:
            message = await asyncio.wait_for(conn.recv(), timeout=HANDSHAKE_TIMEOUT)
        except asyncio.TimeoutError:
            conn.send(protocol.error("timeout", "no hello within 30s"))
            return None
        except (asyncio.IncompleteReadError, ConnectionResetError):
            return None

        if message.get("type") != "hello":
            conn.send(protocol.error("expected_hello", "first message must be 'hello'"))
            return None

        try:
            requested = protocol.normalise_name(message.get("name"))
        except protocol.InvalidName as exc:
            conn.send(protocol.error("invalid_name", str(exc)))
            return None

        room = protocol.DEFAULT_ROOM
        if "room" in message:
            try:
                room = protocol.normalise_name(message["room"], kind="room")
            except protocol.InvalidName as exc:
                conn.send(protocol.error("invalid_room", str(exc)))
                return None

        name = self._unique_name(requested)
        session = Session(conn=conn, name=name, room=room)
        try:
            self.hub.add(session)
        except NameTaken as exc:  # lost a race against a concurrent join
            conn.send(protocol.error("name_taken", str(exc)))
            return None

        conn.send(
            protocol.welcome(name, room, self.hub.names_in(room), self.node_id)
        )
        if name != requested:
            conn.send(
                protocol.system(f"'{requested}' was taken — you are '{name}'")
            )
        log.info("%s connected (%s)", name, session.address)
        return session

    def _unique_name(self, requested: str) -> str:
        if not self.hub.is_taken(requested):
            return requested
        for suffix in range(2, 1000):
            candidate = f"{requested}-{suffix}"
            if len(candidate) <= protocol.MAX_NAME_LENGTH and not self.hub.is_taken(
                candidate
            ):
                return candidate
        return f"{requested[:16]}-{int(time.time() * 1000) % 100000}"

    # ------------------------------------------------------------------ #
    # dispatch
    # ------------------------------------------------------------------ #

    async def _dispatch(self, session: Session, message: dict[str, Any]) -> bool:
        """Handle one client message. Returns ``False`` to close the connection."""
        kind = message.get("type")
        conn = session.conn

        match kind:
            case "say":
                try:
                    text = protocol.validate_text(message.get("text"))
                except ValueError as exc:
                    conn.send(protocol.error("invalid_message", str(exc)))
                    return True
                session.messages_sent += 1
                self.hub.broadcast(
                    session.room,
                    protocol.say(session.name, session.room, text),
                    exclude=session.name,
                )

            case "dm":
                try:
                    target = protocol.normalise_name(message.get("to"))
                    text = protocol.validate_text(message.get("text"))
                except (protocol.InvalidName, ValueError) as exc:
                    conn.send(protocol.error("invalid_message", str(exc)))
                    return True
                if target.casefold() == session.name.casefold():
                    conn.send(protocol.error("invalid_target", "you cannot DM yourself"))
                    return True
                session.messages_sent += 1
                if self.hub.send_private(session.name, target, text):
                    conn.send(protocol.dm(session.name, target, text))
                else:
                    conn.send(
                        protocol.error("no_such_user", f"'{target}' is not connected")
                    )

            case "nick":
                try:
                    new_name = protocol.normalise_name(message.get("name"))
                except protocol.InvalidName as exc:
                    conn.send(protocol.error("invalid_name", str(exc)))
                    return True
                try:
                    old = self.hub.rename(session, new_name)
                except NameTaken as exc:
                    conn.send(protocol.error("name_taken", str(exc)))
                    return True
                conn.send(protocol.system(f"you are now '{session.name}' (was '{old}')"))

            case "join":
                try:
                    room = protocol.normalise_name(message.get("room"), kind="room")
                except protocol.InvalidName as exc:
                    conn.send(protocol.error("invalid_room", str(exc)))
                    return True
                previous = self.hub.move(session, room)
                if previous == room:
                    conn.send(protocol.system(f"you are already in #{room}"))
                else:
                    conn.send(
                        protocol.welcome(
                            session.name, room, self.hub.names_in(room), self.node_id
                        )
                    )

            case "who":
                conn.send(protocol.who(self.hub.roster()))

            case "ping":
                conn.send(protocol.pong(message.get("token")))

            case "stats":
                conn.send({"type": "stats", **self.stats()})

            case "quit":
                conn.send(protocol.system("goodbye"))
                return False

            case _:
                conn.send(
                    protocol.error("unknown_type", f"unsupported message type {kind!r}")
                )

        return True
