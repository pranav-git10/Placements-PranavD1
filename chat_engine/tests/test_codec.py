"""Framing tests: the wire format is where silent corruption would come from."""

import asyncio
import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from netlib import codec


class TestEncodeDecode(unittest.TestCase):
    def test_roundtrip(self):
        message = {"type": "say", "text": "hello", "n": 42, "ok": True}
        frame = codec.encode(message)
        self.assertEqual(codec.decode(frame[codec.HEADER_SIZE :]), message)

    def test_header_declares_payload_length(self):
        frame = codec.encode({"a": 1})
        declared = int.from_bytes(frame[: codec.HEADER_SIZE], "big")
        self.assertEqual(declared, len(frame) - codec.HEADER_SIZE)

    def test_unicode_survives(self):
        message = {"text": "héllo — 日本語 🎉"}
        frame = codec.encode(message)
        self.assertEqual(codec.decode(frame[codec.HEADER_SIZE :]), message)

    def test_oversized_outbound_is_refused(self):
        with self.assertRaises(codec.FrameTooLarge):
            codec.encode({"text": "x" * 100}, max_frame_size=16)

    def test_malformed_json_raises_protocol_error(self):
        with self.assertRaises(codec.ProtocolError):
            codec.decode(b"{not json")

    def test_non_object_payload_raises(self):
        with self.assertRaises(codec.ProtocolError):
            codec.decode(b"[1, 2, 3]")


class TestReadFrame(unittest.IsolatedAsyncioTestCase):
    async def _reader_with(self, data: bytes) -> asyncio.StreamReader:
        reader = asyncio.StreamReader()
        reader.feed_data(data)
        reader.feed_eof()
        return reader

    async def test_reads_messages_back_to_back(self):
        """Two frames in one buffer must not bleed into each other."""
        first = {"type": "say", "text": "one"}
        second = {"type": "say", "text": "two"}
        reader = await self._reader_with(codec.encode(first) + codec.encode(second))
        self.assertEqual(await codec.read_frame(reader), first)
        self.assertEqual(await codec.read_frame(reader), second)

    async def test_eof_raises_incomplete_read(self):
        reader = await self._reader_with(b"")
        with self.assertRaises(asyncio.IncompleteReadError):
            await codec.read_frame(reader)

    async def test_truncated_payload_raises(self):
        frame = codec.encode({"type": "say", "text": "hello"})
        reader = await self._reader_with(frame[:-3])
        with self.assertRaises(asyncio.IncompleteReadError):
            await codec.read_frame(reader)

    async def test_oversized_announcement_refused_before_allocating(self):
        """A hostile peer announcing a huge frame is rejected on the header."""
        header = (2**31).to_bytes(codec.HEADER_SIZE, "big")
        reader = await self._reader_with(header)
        with self.assertRaises(codec.FrameTooLarge):
            await codec.read_frame(reader)


if __name__ == "__main__":
    unittest.main()
