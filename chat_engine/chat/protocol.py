"""Chat protocol: message builders, validation rules, and command parsing.

Keeping the protocol in one module means the server, the CLI client and the
benchmark harness all agree on the wire vocabulary without importing each other.

Client -> server
    hello  {name}            introduce yourself (must be the first message)
    say    {text}            send to your current room
    dm     {to, text}        private message
    nick   {name}            rename yourself
    who    {}                list active users
    join   {room}            switch rooms
    ping   {token}           latency probe

Server -> client
    welcome {name, room, users, node}
    say     {from, room, text, ts}
    dm      {from, to, text, ts}
    system  {text}
    who     {users: [{name, room}], count}
    error   {code, text}
    pong    {token}
"""

from __future__ import annotations

import re
import time
from typing import Any, Final

__all__ = [
    "DEFAULT_ROOM",
    "MAX_NAME_LENGTH",
    "MAX_TEXT_LENGTH",
    "InvalidName",
    "normalise_name",
    "validate_text",
    "say",
    "dm",
    "system",
    "error",
    "welcome",
    "who",
    "pong",
    "parse_command",
    "HELP_TEXT",
]

DEFAULT_ROOM: Final[str] = "lobby"
MAX_NAME_LENGTH: Final[int] = 24
MAX_TEXT_LENGTH: Final[int] = 4096
MAX_ROOM_LENGTH: Final[int] = 32

_NAME_RE = re.compile(r"^[A-Za-z0-9_.-]+$")
_RESERVED_NAMES = frozenset({"server", "system", "admin", "all", "me"})


class InvalidName(ValueError):
    """A requested nickname or room name is not acceptable."""


def normalise_name(raw: Any, *, kind: str = "name") -> str:
    """Validate and canonicalise a nickname or room name."""
    if not isinstance(raw, str):
        raise InvalidName(f"{kind} must be a string")
    name = raw.strip()
    limit = MAX_NAME_LENGTH if kind == "name" else MAX_ROOM_LENGTH
    if not name:
        raise InvalidName(f"{kind} cannot be empty")
    if len(name) > limit:
        raise InvalidName(f"{kind} cannot be longer than {limit} characters")
    if not _NAME_RE.match(name):
        raise InvalidName(f"{kind} may only contain letters, digits, '_', '.' and '-'")
    if kind == "name" and name.lower() in _RESERVED_NAMES:
        raise InvalidName(f"'{name}' is reserved")
    return name


def validate_text(raw: Any) -> str:
    """Validate a chat message body."""
    if not isinstance(raw, str):
        raise ValueError("text must be a string")
    text = raw.strip()
    if not text:
        raise ValueError("message is empty")
    if len(text) > MAX_TEXT_LENGTH:
        raise ValueError(f"message exceeds {MAX_TEXT_LENGTH} characters")
    return text


# --------------------------------------------------------------------- #
# server -> client builders
# --------------------------------------------------------------------- #


def _now() -> float:
    return round(time.time(), 3)


def say(sender: str, room: str, text: str) -> dict[str, Any]:
    return {"type": "say", "from": sender, "room": room, "text": text, "ts": _now()}


def dm(sender: str, target: str, text: str) -> dict[str, Any]:
    return {"type": "dm", "from": sender, "to": target, "text": text, "ts": _now()}


def system(text: str) -> dict[str, Any]:
    return {"type": "system", "text": text, "ts": _now()}


def error(code: str, text: str) -> dict[str, Any]:
    return {"type": "error", "code": code, "text": text}


def welcome(name: str, room: str, users: list[str], node: str) -> dict[str, Any]:
    return {
        "type": "welcome",
        "name": name,
        "room": room,
        "users": users,
        "node": node,
        "ts": _now(),
    }


def who(entries: list[dict[str, str]]) -> dict[str, Any]:
    return {"type": "who", "users": entries, "count": len(entries)}


def pong(token: Any) -> dict[str, Any]:
    return {"type": "pong", "token": token}


# --------------------------------------------------------------------- #
# client-side command parsing
# --------------------------------------------------------------------- #

HELP_TEXT = """\
Commands
  /nick <name>          change your display name
  /w <user> <message>   send a private message
  /msg <user> <message> alias for /w
  /who                  list everyone currently connected
  /join <room>          move to another room
  /help                 show this help
  /quit                 disconnect
Anything else is sent to your current room."""


def parse_command(line: str) -> dict[str, Any] | None:
    """Turn a line typed by the user into a protocol message.

    Returns ``None`` for a blank line, and ``{"type": "quit"}`` for ``/quit``
    (handled locally by the client rather than sent to the server).
    Raises :class:`ValueError` with a human-readable message on bad usage.
    """
    line = line.strip()
    if not line:
        return None

    if not line.startswith("/"):
        return {"type": "say", "text": validate_text(line)}

    head, _, rest = line[1:].partition(" ")
    command = head.lower()
    rest = rest.strip()

    match command:
        case "nick":
            if not rest:
                raise ValueError("usage: /nick <name>")
            return {"type": "nick", "name": normalise_name(rest)}
        case "w" | "msg":
            target, _, body = rest.partition(" ")
            if not target or not body.strip():
                raise ValueError(f"usage: /{command} <user> <message>")
            return {
                "type": "dm",
                "to": normalise_name(target),
                "text": validate_text(body),
            }
        case "who":
            return {"type": "who"}
        case "join":
            if not rest:
                raise ValueError("usage: /join <room>")
            return {"type": "join", "room": normalise_name(rest, kind="room")}
        case "help":
            return {"type": "help"}
        case "quit" | "exit":
            return {"type": "quit"}
        case _:
            raise ValueError(f"unknown command '/{command}' — try /help")
