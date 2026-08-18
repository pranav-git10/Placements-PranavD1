"""End-to-end tests: a real server on a real socket, real clients.

Everything binds port 0 so the suite never collides with a running server or
with a parallel test run.
"""

import asyncio
import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import netlib
from chat import protocol
from chat.server import ChatServer
from netlib import Connection

TIMEOUT = 5.0


async def recv_of(conn: Connection, kind: str, timeout: float = TIMEOUT) -> dict:
    """Read until a message of type ``kind`` arrives."""
    async with asyncio.timeout(timeout):
        while True:
            message = await conn.recv()
            if message.get("type") == kind:
                return message


async def assert_silent(conn: Connection, seconds: float = 0.25) -> None:
    """Fail if anything arrives within ``seconds``."""
    try:
        message = await asyncio.wait_for(conn.recv(), timeout=seconds)
    except asyncio.TimeoutError:
        return
    raise AssertionError(f"expected silence, received {message!r}")


class ChatServerTestCase(unittest.IsolatedAsyncioTestCase):
    message_rate = 0.0  # unthrottled unless a subclass says otherwise

    async def asyncSetUp(self) -> None:
        self.server = ChatServer("127.0.0.1", 0, message_rate=self.message_rate)
        await self.server.start()
        self.port = self.server.port
        self._serve = asyncio.create_task(self.server.transport.serve_forever())
        self._open: list[Connection] = []

    async def asyncTearDown(self) -> None:
        for conn in self._open:
            await conn.aclose()
        self._serve.cancel()
        try:
            await self._serve
        except (asyncio.CancelledError, Exception):
            pass
        await self.server.stop()

    async def join(self, name: str, room: str = protocol.DEFAULT_ROOM):
        conn = await netlib.connect("127.0.0.1", self.port)
        self._open.append(conn)
        conn.send({"type": "hello", "name": name, "room": room})
        welcome = await recv_of(conn, "welcome")
        return conn, welcome


class TestHandshake(ChatServerTestCase):
    async def test_welcome_carries_identity_and_roster(self):
        conn, welcome = await self.join("alice")
        self.assertEqual(welcome["name"], "alice")
        self.assertEqual(welcome["room"], "lobby")
        self.assertIn("alice", welcome["users"])

    async def test_first_message_must_be_hello(self):
        conn = await netlib.connect("127.0.0.1", self.port)
        self._open.append(conn)
        conn.send({"type": "say", "text": "too early"})
        error = await recv_of(conn, "error")
        self.assertEqual(error["code"], "expected_hello")

    async def test_invalid_name_is_rejected(self):
        conn = await netlib.connect("127.0.0.1", self.port)
        self._open.append(conn)
        conn.send({"type": "hello", "name": "not valid!"})
        error = await recv_of(conn, "error")
        self.assertEqual(error["code"], "invalid_name")

    async def test_duplicate_name_is_given_a_suffix(self):
        await self.join("alice")
        _, welcome = await self.join("alice")
        self.assertEqual(welcome["name"], "alice-2")


class TestMessaging(ChatServerTestCase):
    async def test_room_message_reaches_other_members(self):
        alice, _ = await self.join("alice")
        bob, _ = await self.join("bob")
        alice.send({"type": "say", "text": "hello room"})
        message = await recv_of(bob, "say")
        self.assertEqual(message["from"], "alice")
        self.assertEqual(message["text"], "hello room")

    async def test_sender_does_not_echo_to_itself(self):
        alice, _ = await self.join("alice")
        bob, _ = await self.join("bob")
        await recv_of(alice, "system")  # "bob joined"
        alice.send({"type": "say", "text": "solo"})
        await recv_of(bob, "say")
        await assert_silent(alice)

    async def test_rooms_are_isolated(self):
        alice, _ = await self.join("alice", room="lobby")
        carol, _ = await self.join("carol", room="dev")
        alice.send({"type": "say", "text": "lobby only"})
        await assert_silent(carol, 0.4)

    async def test_join_moves_the_client(self):
        alice, _ = await self.join("alice", room="lobby")
        carol, _ = await self.join("carol", room="dev")
        alice.send({"type": "join", "room": "dev"})
        welcome = await recv_of(alice, "welcome")
        self.assertEqual(welcome["room"], "dev")
        self.assertIn("carol", welcome["users"])

        carol.send({"type": "say", "text": "now visible"})
        message = await recv_of(alice, "say")
        self.assertEqual(message["text"], "now visible")

    async def test_empty_message_is_rejected(self):
        alice, _ = await self.join("alice")
        alice.send({"type": "say", "text": "   "})
        error = await recv_of(alice, "error")
        self.assertEqual(error["code"], "invalid_message")

    async def test_overlong_message_is_rejected(self):
        alice, _ = await self.join("alice")
        alice.send({"type": "say", "text": "x" * (protocol.MAX_TEXT_LENGTH + 1)})
        error = await recv_of(alice, "error")
        self.assertEqual(error["code"], "invalid_message")

    async def test_unknown_message_type_is_rejected(self):
        alice, _ = await self.join("alice")
        alice.send({"type": "teleport"})
        error = await recv_of(alice, "error")
        self.assertEqual(error["code"], "unknown_type")


class TestPrivateMessaging(ChatServerTestCase):
    async def test_dm_is_delivered_and_echoed(self):
        alice, _ = await self.join("alice")
        bob, _ = await self.join("bob")
        alice.send({"type": "dm", "to": "bob", "text": "just for you"})

        received = await recv_of(bob, "dm")
        self.assertEqual(received["from"], "alice")
        self.assertEqual(received["text"], "just for you")

        echo = await recv_of(alice, "dm")  # sender sees a copy
        self.assertEqual(echo["to"], "bob")

    async def test_dm_does_not_leak_to_third_party(self):
        alice, _ = await self.join("alice")
        bob, _ = await self.join("bob")
        carol, _ = await self.join("carol")
        # carol joined last, so she has had no join notices of her own to read
        alice.send({"type": "dm", "to": "bob", "text": "secret"})
        await recv_of(bob, "dm")  # the DM has definitely been routed by now
        await assert_silent(carol, 0.4)

    async def test_dm_to_unknown_user_reports_error(self):
        alice, _ = await self.join("alice")
        alice.send({"type": "dm", "to": "ghost", "text": "anyone?"})
        error = await recv_of(alice, "error")
        self.assertEqual(error["code"], "no_such_user")

    async def test_cannot_dm_yourself(self):
        alice, _ = await self.join("alice")
        alice.send({"type": "dm", "to": "alice", "text": "hi me"})
        error = await recv_of(alice, "error")
        self.assertEqual(error["code"], "invalid_target")


class TestRenameAndRoster(ChatServerTestCase):
    async def test_who_lists_everyone(self):
        alice, _ = await self.join("alice")
        await self.join("bob")
        await self.join("carol", room="dev")
        alice.send({"type": "who"})
        roster = await recv_of(alice, "who")
        self.assertEqual(roster["count"], 3)
        self.assertEqual([e["name"] for e in roster["users"]], ["alice", "bob", "carol"])
        rooms = {e["name"]: e["room"] for e in roster["users"]}
        self.assertEqual(rooms["carol"], "dev")

    async def test_rename_is_announced_and_routable(self):
        alice, _ = await self.join("alice")
        bob, _ = await self.join("bob")
        alice.send({"type": "nick", "name": "alicia"})

        notice = await recv_of(bob, "system")
        self.assertIn("alicia", notice["text"])

        bob.send({"type": "dm", "to": "alicia", "text": "new name works"})
        received = await recv_of(alice, "dm")
        self.assertEqual(received["text"], "new name works")

    async def test_rename_to_taken_name_is_refused(self):
        alice, _ = await self.join("alice")
        await self.join("bob")
        alice.send({"type": "nick", "name": "bob"})
        error = await recv_of(alice, "error")
        self.assertEqual(error["code"], "name_taken")

    async def test_departure_is_announced(self):
        alice, _ = await self.join("alice")
        bob, _ = await self.join("bob")
        await bob.aclose()
        # alice still has bob's *join* notice queued ahead of the departure
        async with asyncio.timeout(TIMEOUT):
            while True:
                notice = await recv_of(alice, "system")
                if "left" in notice["text"]:
                    break
        self.assertIn("bob", notice["text"])


class TestProbes(ChatServerTestCase):
    async def test_ping_returns_the_same_token(self):
        alice, _ = await self.join("alice")
        alice.send({"type": "ping", "token": "abc123"})
        pong = await recv_of(alice, "pong")
        self.assertEqual(pong["token"], "abc123")

    async def test_stats_reports_connected_users(self):
        alice, _ = await self.join("alice")
        await self.join("bob")
        alice.send({"type": "stats"})
        stats = await recv_of(alice, "stats")
        self.assertEqual(stats["local_users"], 2)
        self.assertGreaterEqual(stats["connections_accepted"], 2)


class TestRateLimiting(ChatServerTestCase):
    message_rate = 5.0

    async def test_flooding_is_throttled(self):
        alice, _ = await self.join("alice")
        await self.join("bob")
        for index in range(60):
            alice.send({"type": "say", "text": f"flood {index}"})
        error = await recv_of(alice, "error")
        self.assertEqual(error["code"], "rate_limited")


class TestConcurrency(ChatServerTestCase):
    async def test_many_clients_all_receive_a_broadcast(self):
        """50 concurrent clients, one broadcast, everybody gets it exactly once."""
        listeners = []
        for index in range(50):
            conn, _ = await self.join(f"user{index:03d}")
            listeners.append(conn)

        speaker, _ = await self.join("speaker")
        speaker.send({"type": "say", "text": "broadcast to all"})

        results = await asyncio.gather(
            *(recv_of(conn, "say", timeout=10.0) for conn in listeners)
        )
        self.assertEqual(len(results), 50)
        self.assertTrue(all(m["text"] == "broadcast to all" for m in results))
        self.assertTrue(all(m["from"] == "speaker" for m in results))

    async def test_server_survives_an_abrupt_disconnect_mid_broadcast(self):
        alice, _ = await self.join("alice")
        bob, _ = await self.join("bob")
        carol, _ = await self.join("carol")
        await bob.aclose()  # vanish without saying goodbye

        alice.send({"type": "say", "text": "still working"})
        message = await recv_of(carol, "say")
        self.assertEqual(message["text"], "still working")


if __name__ == "__main__":
    unittest.main()
