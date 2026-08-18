"""The routing core: who is connected, which room they are in, and where a
message has to go.

The hub holds two maps:

``_local``
    name -> :class:`Session`, the clients whose sockets this process owns.

``_remote``
    name -> :class:`RemoteUser`, a *replica* of the users owned by sibling
    processes, kept up to date by presence events on the bus.

In single-process mode ``_remote`` stays empty and the bus is a no-op, so all of
the replication logic costs nothing. In multi-process mode the replica is what
lets ``/who`` list everybody and ``/w`` find a user who is attached to a
different process.

Delivery is deliberately synchronous and never awaits. ``Connection.send``
queues into a bounded outbox, so a fan-out to 5,000 clients is 5,000 cheap
``put_nowait`` calls. A client whose outbox has overflowed is recorded and
evicted in the background rather than being allowed to stall the fan-out.
"""

from __future__ import annotations

import asyncio
import logging
import time
from dataclasses import dataclass, field
from typing import Any, Iterable

from netlib import Connection, ConnectionClosed, SlowConsumer

from . import protocol
from .bus import Bus, LocalBus

__all__ = ["Hub", "Session", "RemoteUser", "NameTaken"]

log = logging.getLogger("chat.hub")


class NameTaken(Exception):
    """Someone is already using that nickname."""


@dataclass(slots=True)
class Session:
    """A client owned by this process."""

    conn: Connection
    name: str
    room: str = protocol.DEFAULT_ROOM
    joined_at: float = field(default_factory=time.time)
    messages_sent: int = 0

    @property
    def address(self) -> str:
        peer = self.conn.peer
        if isinstance(peer, tuple) and len(peer) >= 2:
            return f"{peer[0]}:{peer[1]}"
        return str(peer)


@dataclass(slots=True)
class RemoteUser:
    """A user owned by a sibling process, known via the bus."""

    name: str
    room: str
    node: str


class Hub:
    def __init__(self, bus: Bus | None = None, *, node_id: str = "0") -> None:
        self.node_id = node_id
        self.bus: Bus = bus if bus is not None else LocalBus(node_id)
        self._local: dict[str, Session] = {}
        self._remote: dict[str, RemoteUser] = {}
        self._evicting: set[str] = set()

        # counters used by the benchmark harness and the /stats view
        self.messages_routed = 0
        self.messages_delivered = 0
        self.evictions = 0

    def attach(self) -> None:
        """Subscribe to the bus. Call once, from inside the event loop."""
        self.bus.bind(self._on_remote_event)

    # ------------------------------------------------------------------ #
    # membership
    # ------------------------------------------------------------------ #

    @property
    def local_count(self) -> int:
        return len(self._local)

    @property
    def total_count(self) -> int:
        return len(self._local) + len(self._remote)

    def is_taken(self, name: str) -> bool:
        key = name.casefold()
        return any(n.casefold() == key for n in self._local) or any(
            n.casefold() == key for n in self._remote
        )

    def add(self, session: Session) -> None:
        if self.is_taken(session.name):
            raise NameTaken(f"nickname '{session.name}' is already in use")
        self._local[session.name] = session
        self._publish("join", name=session.name, room=session.room)
        self.broadcast(
            session.room,
            protocol.system(f"{session.name} joined #{session.room}"),
            exclude=session.name,
        )

    def remove(self, session: Session) -> None:
        if self._local.pop(session.name, None) is None:
            return
        self._publish("leave", name=session.name, room=session.room)
        self.broadcast(
            session.room, protocol.system(f"{session.name} left #{session.room}")
        )

    def rename(self, session: Session, new_name: str) -> str:
        if new_name == session.name:
            return new_name
        if self.is_taken(new_name):
            raise NameTaken(f"nickname '{new_name}' is already in use")
        old = session.name
        del self._local[old]
        session.name = new_name
        self._local[new_name] = session
        self._publish("rename", name=old, new_name=new_name, room=session.room)
        # The renamer gets an explicit confirmation from the server, so leave
        # them out of the room announcement rather than telling them twice.
        self.broadcast(
            session.room,
            protocol.system(f"{old} is now known as {new_name}"),
            exclude=new_name,
        )
        return old

    def move(self, session: Session, room: str) -> str:
        previous = session.room
        if room == previous:
            return previous
        # Announce the departure to the room being left, but not to the mover —
        # they are about to receive a welcome for the new room.
        self.broadcast(
            previous,
            protocol.system(f"{session.name} left #{previous}"),
            exclude=session.name,
        )
        session.room = room
        self._publish("move", name=session.name, room=room, previous=previous)
        self.broadcast(
            room, protocol.system(f"{session.name} joined #{room}"), exclude=session.name
        )
        return previous

    # ------------------------------------------------------------------ #
    # routing
    # ------------------------------------------------------------------ #

    def broadcast(
        self, room: str, message: dict[str, Any], *, exclude: str | None = None
    ) -> int:
        """Deliver to every local member of ``room`` and replicate to siblings."""
        delivered = self._deliver_local(room, message, exclude=exclude)
        self._publish("say", room=room, exclude=exclude, message=message)
        self.messages_routed += 1
        return delivered

    def _deliver_local(
        self, room: str, message: dict[str, Any], *, exclude: str | None = None
    ) -> int:
        delivered = 0
        overflowed: list[Session] = []
        for session in self._local.values():
            if session.room != room or session.name == exclude:
                continue
            try:
                session.conn.send(message)
                delivered += 1
            except SlowConsumer:
                overflowed.append(session)
            except ConnectionClosed:
                pass
        for session in overflowed:
            self._schedule_eviction(session, "outbound queue overflow")
        self.messages_delivered += delivered
        return delivered

    def send_private(self, sender: str, target: str, text: str) -> bool:
        """Route a DM. Returns ``False`` if the target is nowhere to be found."""
        message = protocol.dm(sender, target, text)
        session = self._lookup_local(target)
        if session is not None:
            self._send_one(session, message)
            self.messages_routed += 1
            return True

        remote = self._lookup_remote(target)
        if remote is not None:
            self._publish("dm", target=remote.name, message=message)
            self.messages_routed += 1
            return True
        return False

    def send_to(self, session: Session, message: dict[str, Any]) -> None:
        """Send a single message to one local session."""
        self._send_one(session, message)

    def _send_one(self, session: Session, message: dict[str, Any]) -> None:
        try:
            session.conn.send(message)
            self.messages_delivered += 1
        except SlowConsumer:
            self._schedule_eviction(session, "outbound queue overflow")
        except ConnectionClosed:
            pass

    def _lookup_local(self, name: str) -> Session | None:
        key = name.casefold()
        for candidate, session in self._local.items():
            if candidate.casefold() == key:
                return session
        return None

    def _lookup_remote(self, name: str) -> RemoteUser | None:
        key = name.casefold()
        for candidate, user in self._remote.items():
            if candidate.casefold() == key:
                return user
        return None

    def roster(self, room: str | None = None) -> list[dict[str, str]]:
        """Everyone visible from this node, local and remote, sorted by name."""
        entries = [
            {"name": s.name, "room": s.room, "node": self.node_id}
            for s in self._local.values()
        ]
        entries += [
            {"name": u.name, "room": u.room, "node": u.node} for u in self._remote.values()
        ]
        if room is not None:
            entries = [e for e in entries if e["room"] == room]
        return sorted(entries, key=lambda e: e["name"].casefold())

    def names_in(self, room: str) -> list[str]:
        return [e["name"] for e in self.roster(room)]

    def stats(self) -> dict[str, Any]:
        return {
            "node": self.node_id,
            "local_users": self.local_count,
            "total_users": self.total_count,
            "messages_routed": self.messages_routed,
            "messages_delivered": self.messages_delivered,
            "evictions": self.evictions,
        }

    # ------------------------------------------------------------------ #
    # eviction
    # ------------------------------------------------------------------ #

    def _schedule_eviction(self, session: Session, reason: str) -> None:
        if session.name in self._evicting:
            return
        self._evicting.add(session.name)
        self.evictions += 1
        log.warning("evicting %s (%s): %s", session.name, session.address, reason)
        asyncio.create_task(self._evict(session), name=f"evict-{session.name}")

    async def _evict(self, session: Session) -> None:
        try:
            self.remove(session)
            await session.conn.aclose()
        except Exception:
            log.exception("failed to evict %s", session.name)
        finally:
            self._evicting.discard(session.name)

    # ------------------------------------------------------------------ #
    # bus replication
    # ------------------------------------------------------------------ #

    def _publish(self, kind: str, **payload: Any) -> None:
        if isinstance(self.bus, LocalBus):
            return  # nothing to replicate in single-process mode
        self.bus.publish({"kind": kind, **payload})

    def _on_remote_event(self, event: dict[str, Any]) -> None:
        """Apply an event published by a sibling process. Runs on the loop."""
        kind = event.get("kind")
        node = event.get("_node", "?")
        try:
            match kind:
                case "say":
                    self._deliver_local(
                        event["room"], event["message"], exclude=event.get("exclude")
                    )
                case "dm":
                    session = self._lookup_local(event["target"])
                    if session is not None:
                        self._send_one(session, event["message"])
                case "join":
                    self._remote[event["name"]] = RemoteUser(
                        event["name"], event["room"], node
                    )
                case "leave":
                    self._remote.pop(event["name"], None)
                case "rename":
                    self._remote.pop(event["name"], None)
                    self._remote[event["new_name"]] = RemoteUser(
                        event["new_name"], event["room"], node
                    )
                case "move":
                    user = self._remote.get(event["name"])
                    if user is not None:
                        user.room = event["room"]
                case _:
                    log.debug("ignoring unknown bus event %r", kind)
        except KeyError:
            log.exception("malformed bus event: %r", event)

    def local_sessions(self) -> Iterable[Session]:
        return tuple(self._local.values())
