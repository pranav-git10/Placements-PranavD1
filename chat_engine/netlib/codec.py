"""Wire format for the netlib transport.

Every message on the wire is a *frame*::

    +--------------------+----------------------------+
    | 4-byte big-endian  | UTF-8 JSON payload         |
    | payload length     | (exactly `length` bytes)   |
    +--------------------+----------------------------+

Length prefixing is what makes the stream self-delimiting: TCP gives you a byte
stream with no message boundaries, so a reader that just calls ``read(n)`` will
happily hand you half a message or two-and-a-bit messages glued together. The
prefix lets the reader ask for exactly the right number of bytes.

``MAX_FRAME_SIZE`` is a denial-of-service guard. Without it a peer can announce a
4 GiB frame and force the server to allocate a buffer for it before a single byte
of payload arrives.
"""

from __future__ import annotations

import json
import struct
from typing import Any, Mapping

__all__ = [
    "HEADER_SIZE",
    "MAX_FRAME_SIZE",
    "ProtocolError",
    "FrameTooLarge",
    "encode",
    "decode",
    "read_frame",
]

_HEADER = struct.Struct("!I")
HEADER_SIZE: int = _HEADER.size
MAX_FRAME_SIZE: int = 1 << 20  # 1 MiB


class ProtocolError(Exception):
    """The peer sent something that is not a well-formed frame."""


class FrameTooLarge(ProtocolError):
    """A frame exceeded the negotiated maximum size."""


def encode(message: Mapping[str, Any], *, max_frame_size: int = MAX_FRAME_SIZE) -> bytes:
    """Serialise ``message`` into a length-prefixed frame."""
    payload = json.dumps(message, separators=(",", ":")).encode("utf-8")
    if len(payload) > max_frame_size:
        raise FrameTooLarge(f"outbound frame is {len(payload)} bytes (limit {max_frame_size})")
    return _HEADER.pack(len(payload)) + payload


def decode(payload: bytes) -> dict[str, Any]:
    """Parse a frame payload into a message dict."""
    try:
        message = json.loads(payload)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ProtocolError(f"payload is not valid JSON: {exc}") from exc
    if not isinstance(message, dict):
        raise ProtocolError(f"expected a JSON object, got {type(message).__name__}")
    return message


async def read_frame(reader, *, max_frame_size: int = MAX_FRAME_SIZE) -> dict[str, Any]:
    """Read exactly one frame from an :class:`asyncio.StreamReader`.

    Raises :class:`asyncio.IncompleteReadError` when the peer disconnects, which
    callers treat as a clean end-of-stream.
    """
    header = await reader.readexactly(HEADER_SIZE)
    (length,) = _HEADER.unpack(header)
    if length > max_frame_size:
        # Refuse before allocating: this is the whole point of the limit.
        raise FrameTooLarge(f"peer announced a {length} byte frame (limit {max_frame_size})")
    payload = await reader.readexactly(length) if length else b""
    return decode(payload)
