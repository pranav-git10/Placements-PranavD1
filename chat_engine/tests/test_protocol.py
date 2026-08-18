"""Validation and command-parsing tests."""

import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from chat import protocol


class TestNames(unittest.TestCase):
    def test_accepts_reasonable_names(self):
        for name in ("alice", "bob_2", "x.y", "a-b", "A1"):
            self.assertEqual(protocol.normalise_name(name), name)

    def test_strips_surrounding_whitespace(self):
        self.assertEqual(protocol.normalise_name("  alice \n"), "alice")

    def test_rejects_empty_and_whitespace(self):
        for bad in ("", "   ", "\t"):
            with self.assertRaises(protocol.InvalidName):
                protocol.normalise_name(bad)

    def test_rejects_control_and_separator_characters(self):
        for bad in ("has space", "new\nline", "semi;colon", "a\x00b"):
            with self.assertRaises(protocol.InvalidName):
                protocol.normalise_name(bad)

    def test_rejects_overlong_names(self):
        with self.assertRaises(protocol.InvalidName):
            protocol.normalise_name("a" * (protocol.MAX_NAME_LENGTH + 1))

    def test_rejects_reserved_names(self):
        for bad in ("server", "SYSTEM", "Admin"):
            with self.assertRaises(protocol.InvalidName):
                protocol.normalise_name(bad)

    def test_rejects_non_strings(self):
        for bad in (None, 42, ["alice"]):
            with self.assertRaises(protocol.InvalidName):
                protocol.normalise_name(bad)


class TestText(unittest.TestCase):
    def test_rejects_blank_messages(self):
        with self.assertRaises(ValueError):
            protocol.validate_text("   ")

    def test_rejects_overlong_messages(self):
        with self.assertRaises(ValueError):
            protocol.validate_text("x" * (protocol.MAX_TEXT_LENGTH + 1))

    def test_accepts_normal_text(self):
        self.assertEqual(protocol.validate_text("  hi there "), "hi there")


class TestCommandParsing(unittest.TestCase):
    def test_plain_text_becomes_say(self):
        self.assertEqual(
            protocol.parse_command("hello world"), {"type": "say", "text": "hello world"}
        )

    def test_blank_line_is_ignored(self):
        self.assertIsNone(protocol.parse_command("   "))

    def test_nick(self):
        self.assertEqual(
            protocol.parse_command("/nick alice"), {"type": "nick", "name": "alice"}
        )

    def test_private_message_keeps_spaces_in_body(self):
        self.assertEqual(
            protocol.parse_command("/w bob hello there friend"),
            {"type": "dm", "to": "bob", "text": "hello there friend"},
        )

    def test_msg_is_an_alias_for_w(self):
        self.assertEqual(
            protocol.parse_command("/msg bob hi"),
            {"type": "dm", "to": "bob", "text": "hi"},
        )

    def test_who_join_quit_help(self):
        self.assertEqual(protocol.parse_command("/who"), {"type": "who"})
        self.assertEqual(
            protocol.parse_command("/join dev"), {"type": "join", "room": "dev"}
        )
        self.assertEqual(protocol.parse_command("/quit"), {"type": "quit"})
        self.assertEqual(protocol.parse_command("/help"), {"type": "help"})

    def test_commands_are_case_insensitive(self):
        self.assertEqual(protocol.parse_command("/WHO"), {"type": "who"})

    def test_missing_arguments_report_usage(self):
        for bad in ("/nick", "/w", "/w bob", "/join"):
            with self.assertRaises(ValueError):
                protocol.parse_command(bad)

    def test_unknown_command_is_rejected(self):
        with self.assertRaises(ValueError) as ctx:
            protocol.parse_command("/frobnicate")
        self.assertIn("unknown command", str(ctx.exception))


class TestBuilders(unittest.TestCase):
    def test_say_shape(self):
        message = protocol.say("alice", "lobby", "hi")
        self.assertEqual(message["type"], "say")
        self.assertEqual(message["from"], "alice")
        self.assertEqual(message["room"], "lobby")
        self.assertIn("ts", message)

    def test_who_counts_entries(self):
        message = protocol.who([{"name": "a", "room": "lobby"}])
        self.assertEqual(message["count"], 1)


if __name__ == "__main__":
    unittest.main()
