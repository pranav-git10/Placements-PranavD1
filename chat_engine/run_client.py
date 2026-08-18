#!/usr/bin/env python3
"""Connect to the chat server.

    python run_client.py --name alice
    python run_client.py --name bob --room dev --host 192.168.1.10

Once connected:
    hello everyone            send to your room
    /w alice hi there         private message
    /nick alice2              rename yourself
    /who                      list active users
    /join dev                 switch rooms
    /help  /quit
"""

from __future__ import annotations

import argparse
import asyncio
import getpass
import os
import re
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from chat import protocol
from chat.client import run_client


def default_name() -> str:
    try:
        raw = getpass.getuser()
    except Exception:
        raw = "guest"
    cleaned = re.sub(r"[^A-Za-z0-9_.-]", "", raw)[: protocol.MAX_NAME_LENGTH]
    return cleaned or "guest"


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Terminal chat client.")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8765)
    parser.add_argument("--name", default=None, help="your nickname")
    parser.add_argument("--room", default=protocol.DEFAULT_ROOM)
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    name = args.name or default_name()
    try:
        name = protocol.normalise_name(name)
        room = protocol.normalise_name(args.room, kind="room")
    except protocol.InvalidName as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2

    try:
        return asyncio.run(run_client(args.host, args.port, name, room))
    except KeyboardInterrupt:
        return 0


if __name__ == "__main__":
    raise SystemExit(main())
