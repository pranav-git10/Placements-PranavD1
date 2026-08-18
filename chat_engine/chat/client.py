"""Interactive terminal client.

The part people usually get wrong: a chat client has to wait on *two* things at
once — the socket and the keyboard — and neither may block the other. Here two
tasks run concurrently in a :class:`asyncio.TaskGroup`; whichever finishes first
tears down the other.

Reading stdin without blocking the event loop is done with
``loop.connect_read_pipe`` on POSIX, which turns stdin into a real
:class:`asyncio.StreamReader`. Windows does not support that for console
handles, so there is a daemon-thread fallback that pushes lines onto an
``asyncio.Queue`` via ``call_soon_threadsafe``.
"""

from __future__ import annotations

import asyncio
import contextlib
import sys
import threading
from datetime import datetime
from typing import Any, AsyncIterator

import netlib
from netlib import Connection

from . import protocol

__all__ = ["ChatClient", "run_client"]


class _Style:
    """ANSI colours, disabled automatically when stdout is not a terminal."""

    def __init__(self, enabled: bool) -> None:
        self.enabled = enabled

    def _wrap(self, code: str, text: str) -> str:
        return f"\033[{code}m{text}\033[0m" if self.enabled else text

    def dim(self, text: str) -> str:
        return self._wrap("2", text)

    def bold(self, text: str) -> str:
        return self._wrap("1", text)

    def cyan(self, text: str) -> str:
        return self._wrap("36", text)

    def yellow(self, text: str) -> str:
        return self._wrap("33", text)

    def magenta(self, text: str) -> str:
        return self._wrap("35", text)

    def red(self, text: str) -> str:
        return self._wrap("31", text)

    def green(self, text: str) -> str:
        return self._wrap("32", text)


async def _stdin_lines() -> AsyncIterator[str]:
    """Yield lines from stdin without blocking the event loop."""
    loop = asyncio.get_running_loop()
    try:
        reader = asyncio.StreamReader()
        await loop.connect_read_pipe(
            lambda: asyncio.StreamReaderProtocol(reader), sys.stdin
        )
    except (NotImplementedError, ValueError, OSError):
        # Windows console, or stdin is not a pipe we can adopt.
        queue: asyncio.Queue[str | None] = asyncio.Queue()

        def pump() -> None:
            for line in sys.stdin:
                loop.call_soon_threadsafe(queue.put_nowait, line)
            loop.call_soon_threadsafe(queue.put_nowait, None)

        threading.Thread(target=pump, name="stdin-reader", daemon=True).start()
        while (line := await queue.get()) is not None:
            yield line
        return

    while True:
        raw = await reader.readline()
        if not raw:
            return
        yield raw.decode("utf-8", errors="replace")


class ChatClient:
    def __init__(self, name: str, *, room: str = protocol.DEFAULT_ROOM) -> None:
        self.name = name
        self.room = room
        self.style = _Style(sys.stdout.isatty())
        self._conn: Connection | None = None
        self._stop = asyncio.Event()

    # ------------------------------------------------------------------ #

    async def run(self, host: str, port: int) -> int:
        try:
            conn = await netlib.connect(host, port)
        except (OSError, asyncio.TimeoutError) as exc:
            print(self.style.red(f"cannot reach {host}:{port} — {exc}"), file=sys.stderr)
            return 1

        self._conn = conn
        conn.send({"type": "hello", "name": self.name, "room": self.room})
        self._info(f"connected to {host}:{port} — /help for commands")

        try:
            async with asyncio.TaskGroup() as tg:
                socket_task = tg.create_task(self._pump_socket(), name="socket-reader")
                stdin_task = tg.create_task(self._pump_stdin(), name="stdin-reader")
                # Whichever side finishes first ends the session: a dropped
                # connection should not leave us blocked on the keyboard, and
                # /quit should not leave us blocked on the socket. A child that
                # is cancelled explicitly is not treated as a group error.
                socket_task.add_done_callback(lambda _: stdin_task.cancel())
                stdin_task.add_done_callback(lambda _: socket_task.cancel())
        except* Exception as group:
            for exc in group.exceptions:
                if not isinstance(
                    exc, (asyncio.CancelledError, asyncio.IncompleteReadError)
                ):
                    print(self.style.red(f"error: {exc}"), file=sys.stderr)
        finally:
            await conn.aclose()

        self._info("disconnected")
        return 0

    # ------------------------------------------------------------------ #

    async def _pump_socket(self) -> None:
        assert self._conn is not None
        try:
            async for message in self._conn:
                self._render(message)
        finally:
            self._stop.set()

    async def _pump_stdin(self) -> None:
        assert self._conn is not None
        async for line in _stdin_lines():
            if self._stop.is_set():
                return
            try:
                message = protocol.parse_command(line)
            except ValueError as exc:
                self._warn(str(exc))
                continue

            if message is None:
                continue
            if message["type"] == "quit":
                with contextlib.suppress(Exception):
                    self._conn.send({"type": "quit"})
                return
            if message["type"] == "help":
                print(self.style.dim(protocol.HELP_TEXT))
                continue

            try:
                self._conn.send(message)
            except netlib.SlowConsumer:
                self._warn("send buffer full — you are typing faster than the link")
            except netlib.ConnectionClosed:
                return

    # ------------------------------------------------------------------ #
    # rendering
    # ------------------------------------------------------------------ #

    def _stamp(self, ts: float | None = None) -> str:
        moment = datetime.fromtimestamp(ts) if ts else datetime.now()
        return self.style.dim(moment.strftime("%H:%M:%S"))

    def _info(self, text: str) -> None:
        print(f"{self._stamp()} {self.style.green('*')} {text}")

    def _warn(self, text: str) -> None:
        print(f"{self._stamp()} {self.style.yellow('!')} {text}")

    def _render(self, message: dict[str, Any]) -> None:
        kind = message.get("type")
        stamp = self._stamp(message.get("ts"))

        match kind:
            case "say":
                who = self.style.cyan(f"<{message['from']}>")
                print(f"{stamp} {who} {message['text']}")
            case "dm":
                if message.get("from") == self.name:
                    label = self.style.magenta(f"[-> {message['to']}]")
                else:
                    label = self.style.magenta(f"[{message['from']} -> you]")
                print(f"{stamp} {label} {message['text']}")
            case "system":
                print(f"{stamp} {self.style.dim('*')} {self.style.dim(message['text'])}")
            case "welcome":
                self.name = message["name"]
                self.room = message["room"]
                users = message.get("users", [])
                others = [u for u in users if u != self.name]
                print(
                    f"{stamp} {self.style.green('*')} you are "
                    f"{self.style.bold(self.name)} in "
                    f"{self.style.bold('#' + self.room)} "
                    f"({len(users)} online, node {message.get('node', '?')})"
                )
                if others:
                    print(f"{stamp} {self.style.dim('* here now: ' + ', '.join(others))}")
            case "who":
                users = message.get("users", [])
                print(f"{stamp} {self.style.bold(f'{len(users)} user(s) online')}")
                for entry in users:
                    marker = " (you)" if entry["name"] == self.name else ""
                    print(
                        f"    {self.style.cyan(entry['name']):<24} "
                        f"{self.style.dim('#' + entry['room'])}{marker}"
                    )
            case "stats":
                print(f"{stamp} {self.style.bold('server stats')}")
                for key, value in message.items():
                    if key != "type":
                        print(f"    {key:<22} {value}")
            case "error":
                self._warn(f"{message.get('text')} [{message.get('code')}]")
            case "pong":
                pass
            case _:
                print(f"{stamp} {self.style.dim(str(message))}")


async def run_client(host: str, port: int, name: str, room: str) -> int:
    return await ChatClient(name, room=room).run(host, port)
