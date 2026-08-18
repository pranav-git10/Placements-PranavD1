"""Routing tests, including slow-client eviction and cross-node replication.

These use a fake connection instead of a socket, so they exercise the routing
decisions directly and run in milliseconds.
"""

import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from chat import protocol
from chat.hub import Hub, NameTaken, Session
from netlib import ConnectionClosed, SlowConsumer


class FakeConn:
    """Stand-in for netlib.Connection with a controllable outbox capacity."""

    def __init__(self, capacity: int | None = None) -> None:
        self.sent: list[dict] = []
        self.capacity = capacity
        self.closed = False
        self.peer = ("127.0.0.1", 55555)

    def send(self, message):
        if self.closed:
            raise ConnectionClosed("closed")
        if self.capacity is not None and len(self.sent) >= self.capacity:
            raise SlowConsumer("full")
        self.sent.append(message)

    async def aclose(self):
        self.closed = True

    def kinds(self) -> list[str]:
        return [m.get("type") for m in self.sent]

    def texts(self) -> list[str]:
        return [m.get("text") for m in self.sent if m.get("type") == "say"]


class RecordingBus:
    """Captures published events so a sibling hub can replay them."""

    def __init__(self, node_id: str) -> None:
        self.node_id = node_id
        self.events: list[dict] = []

    def publish(self, event):
        self.events.append({**event, "_node": self.node_id})

    def bind(self, on_event):
        self._on_event = on_event

    def close(self):
        pass


def make_session(hub: Hub, name: str, room: str = "lobby", capacity=None) -> Session:
    session = Session(conn=FakeConn(capacity), name=name, room=room)
    hub.add(session)
    return session


class TestMembership(unittest.IsolatedAsyncioTestCase):
    async def test_add_and_count(self):
        hub = Hub()
        make_session(hub, "alice")
        make_session(hub, "bob")
        self.assertEqual(hub.local_count, 2)
        self.assertEqual(hub.total_count, 2)

    async def test_duplicate_name_rejected(self):
        hub = Hub()
        make_session(hub, "alice")
        with self.assertRaises(NameTaken):
            make_session(hub, "alice")

    async def test_duplicate_name_is_case_insensitive(self):
        hub = Hub()
        make_session(hub, "Alice")
        self.assertTrue(hub.is_taken("alice"))
        self.assertTrue(hub.is_taken("ALICE"))

    async def test_remove_announces_departure(self):
        hub = Hub()
        alice = make_session(hub, "alice")
        bob = make_session(hub, "bob")
        hub.remove(alice)
        self.assertEqual(hub.local_count, 1)
        self.assertTrue(any("left" in m.get("text", "") for m in bob.conn.sent))

    async def test_join_notifies_existing_members_only(self):
        hub = Hub()
        alice = make_session(hub, "alice")
        bob = make_session(hub, "bob")
        # alice hears about bob; bob does not hear about his own arrival
        self.assertTrue(any("bob joined" in m.get("text", "") for m in alice.conn.sent))
        self.assertFalse(any("bob joined" in m.get("text", "") for m in bob.conn.sent))


class TestRouting(unittest.IsolatedAsyncioTestCase):
    async def test_broadcast_reaches_same_room(self):
        hub = Hub()
        alice = make_session(hub, "alice")
        bob = make_session(hub, "bob")
        hub.broadcast("lobby", protocol.say("alice", "lobby", "hi"), exclude="alice")
        self.assertIn("hi", bob.conn.texts())
        self.assertNotIn("hi", alice.conn.texts())

    async def test_broadcast_does_not_cross_rooms(self):
        hub = Hub()
        make_session(hub, "alice", room="lobby")
        carol = make_session(hub, "carol", room="dev")
        hub.broadcast("lobby", protocol.say("alice", "lobby", "lobby-only"))
        self.assertNotIn("lobby-only", carol.conn.texts())

    async def test_private_message_to_local_user(self):
        hub = Hub()
        make_session(hub, "alice")
        bob = make_session(hub, "bob")
        self.assertTrue(hub.send_private("alice", "bob", "psst"))
        dms = [m for m in bob.conn.sent if m.get("type") == "dm"]
        self.assertEqual(len(dms), 1)
        self.assertEqual(dms[0]["text"], "psst")
        self.assertEqual(dms[0]["from"], "alice")

    async def test_private_message_to_unknown_user_fails(self):
        hub = Hub()
        make_session(hub, "alice")
        self.assertFalse(hub.send_private("alice", "nobody", "hello?"))

    async def test_rename_updates_lookup(self):
        hub = Hub()
        alice = make_session(hub, "alice")
        make_session(hub, "bob")
        old = hub.rename(alice, "alicia")
        self.assertEqual(old, "alice")
        self.assertTrue(hub.is_taken("alicia"))
        self.assertFalse(hub.is_taken("alice"))
        self.assertTrue(hub.send_private("bob", "alicia", "hi"))

    async def test_rename_to_taken_name_rejected(self):
        hub = Hub()
        alice = make_session(hub, "alice")
        make_session(hub, "bob")
        with self.assertRaises(NameTaken):
            hub.rename(alice, "bob")
        self.assertEqual(alice.name, "alice")

    async def test_move_changes_delivery(self):
        hub = Hub()
        alice = make_session(hub, "alice", room="lobby")
        carol = make_session(hub, "carol", room="dev")
        hub.move(alice, "dev")
        hub.broadcast("dev", protocol.say("carol", "dev", "in-dev"), exclude="carol")
        self.assertIn("in-dev", alice.conn.texts())

    async def test_roster_is_sorted_and_room_filtered(self):
        hub = Hub()
        make_session(hub, "carol", room="dev")
        make_session(hub, "alice", room="lobby")
        make_session(hub, "bob", room="lobby")
        self.assertEqual([e["name"] for e in hub.roster()], ["alice", "bob", "carol"])
        self.assertEqual(hub.names_in("lobby"), ["alice", "bob"])


class TestSlowConsumerEviction(unittest.IsolatedAsyncioTestCase):
    async def test_slow_client_is_evicted_and_others_still_receive(self):
        """The whole point of the bounded outbox: one stuck client cannot
        stall the fan-out for everybody else."""
        import asyncio

        hub = Hub()
        # capacity 1 is consumed by the "joined" notice, so the next send fails
        slow = make_session(hub, "slow", capacity=1)
        fast = make_session(hub, "fast")

        hub.broadcast("lobby", protocol.say("someone", "lobby", "payload"))

        self.assertIn("payload", fast.conn.texts())  # unaffected
        self.assertEqual(hub.evictions, 1)
        await asyncio.sleep(0)  # let the eviction task run
        await asyncio.sleep(0)
        self.assertFalse(hub.is_taken("slow"))
        self.assertTrue(slow.conn.closed)


class TestBusReplication(unittest.IsolatedAsyncioTestCase):
    """Two hubs standing in for two worker processes sharing a port."""

    def _pair(self):
        bus_a, bus_b = RecordingBus("0"), RecordingBus("1")
        hub_a, hub_b = Hub(bus_a, node_id="0"), Hub(bus_b, node_id="1")
        hub_a.attach()
        hub_b.attach()
        return hub_a, bus_a, hub_b, bus_b

    @staticmethod
    def _flush(bus, target_hub):
        """Deliver everything the origin published to the sibling hub."""
        for event in bus.events:
            target_hub._on_remote_event(event)
        bus.events.clear()

    async def test_message_crosses_nodes(self):
        hub_a, bus_a, hub_b, bus_b = self._pair()
        make_session(hub_a, "alice")
        remote_bob = make_session(hub_b, "bob")
        self._flush(bus_a, hub_b)
        self._flush(bus_b, hub_a)

        hub_a.broadcast("lobby", protocol.say("alice", "lobby", "cross-node"), exclude="alice")
        self._flush(bus_a, hub_b)
        self.assertIn("cross-node", remote_bob.conn.texts())

    async def test_roster_includes_remote_users(self):
        hub_a, bus_a, hub_b, bus_b = self._pair()
        make_session(hub_a, "alice")
        make_session(hub_b, "bob")
        self._flush(bus_a, hub_b)
        self._flush(bus_b, hub_a)

        self.assertEqual([e["name"] for e in hub_a.roster()], ["alice", "bob"])
        self.assertEqual(hub_a.total_count, 2)
        self.assertEqual(hub_a.local_count, 1)

    async def test_name_conflict_detected_across_nodes(self):
        hub_a, bus_a, hub_b, bus_b = self._pair()
        make_session(hub_a, "alice")
        self._flush(bus_a, hub_b)
        with self.assertRaises(NameTaken):
            make_session(hub_b, "alice")

    async def test_dm_routed_to_remote_node(self):
        hub_a, bus_a, hub_b, bus_b = self._pair()
        make_session(hub_a, "alice")
        bob = make_session(hub_b, "bob")
        self._flush(bus_a, hub_b)
        self._flush(bus_b, hub_a)

        self.assertTrue(hub_a.send_private("alice", "bob", "remote dm"))
        self._flush(bus_a, hub_b)
        dms = [m for m in bob.conn.sent if m.get("type") == "dm"]
        self.assertEqual([m["text"] for m in dms], ["remote dm"])

    async def test_remote_departure_clears_roster(self):
        hub_a, bus_a, hub_b, bus_b = self._pair()
        make_session(hub_a, "alice")
        bob = make_session(hub_b, "bob")
        self._flush(bus_a, hub_b)
        self._flush(bus_b, hub_a)
        self.assertTrue(hub_a.is_taken("bob"))

        hub_b.remove(bob)
        self._flush(bus_b, hub_a)
        self.assertFalse(hub_a.is_taken("bob"))


if __name__ == "__main__":
    unittest.main()
