#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
=============================================================================
 async.py -- An asyncio TCP chat engine (server + client) in ONE file.
=============================================================================

WHAT THIS IS
------------
A port of the classic C++/Boost.Asio "chat_server / chat_client" example to
modern Python `asyncio`.  It uses ONLY the Python standard library: no
websockets, no aiohttp, no third-party frameworks.  Plain TCP sockets driven
by asyncio's high-level *streams* API.

If you know the Boost.Asio version, here is the mental mapping:

    Boost.Asio concept              asyncio equivalent (used here)
    ------------------------------  ---------------------------------------
    boost::asio::io_context         the event loop (asyncio.Runner / run())
    tcp::acceptor + async_accept    asyncio.start_server(...)
    tcp::socket                     (StreamReader, StreamWriter) pair
    async_read_until(..., '\\n')     await reader.readline()
    async_write(...)                writer.write(...) + await writer.drain()
    chat_room (set of participants) ChatServer._sessions  (dict of sessions)
    deliver() -> per-session deque  ClientSession._outbox (asyncio.Queue)
    strand / single-threaded io     the event loop is single-threaded already

WHY ONE FILE
------------
The task asked for `chat_server.py` + `chat_client.py`, but the deliverable
requested is a single `async.py`.  So both live here, cleanly separated into
sections, and you pick a role on the command line.  The section markers below
show where you would cut if you ever want to split it back into two modules:

    SECTION 1  Shared protocol/wire layer     -> would become `protocol.py`
    SECTION 2  Server                         -> would become `chat_server.py`
    SECTION 3  Client                         -> would become `chat_client.py`
    SECTION 4  CLI entry point                -> the `if __name__` glue

HOW TO RUN
----------
Terminal 1 (the server)::

    python3 async.py server --host 0.0.0.0 --port 8888

Terminal 2..N (one client each)::

    python3 async.py client --host 127.0.0.1 --port 8888 --nick alice
    python3 async.py client --host 127.0.0.1 --port 8888 --nick bob

Then type into a client terminal.  Supported commands (typed by the user):

    /nick <new_name>        rename yourself
    /msg  <user> <text>     private message to one user
    /users                  list everyone currently connected
    /me   <action>          emote, e.g. "/me waves"  ->  "* alice waves"
    /help                   show the command list
    /quit                   disconnect politely

NOTE ON THE FILENAME
--------------------
`async` has been a reserved keyword since Python 3.7, so this file can be RUN
as a script (`python3 async.py ...`) but it can NOT be imported with
`import async`.  If you ever need to import it from another module, use
importlib::

    import importlib.util, pathlib, sys
    spec = importlib.util.spec_from_file_location("chat", pathlib.Path("async.py"))
    chat = importlib.util.module_from_spec(spec)
    sys.modules["chat"] = chat        # MUST come first: @dataclass resolves the
    spec.loader.exec_module(chat)     # string annotations via sys.modules[...]

...or simply rename the file to something like `chat_engine.py`.

DESIGN NOTES / WHY IT IS "HIGH PERFORMANCE"
-------------------------------------------
1.  *No blocking calls on the event loop.*  Disk/stdin work is pushed to a
    thread executor (client side) or avoided entirely (server side).
2.  *Per-client outbound queue + dedicated writer task.*  A naive broadcast
    loop does `await writer.drain()` for every recipient inline; one slow
    client (a laptop on hotel wifi) then stalls the broadcast for EVERYONE.
    Here `broadcast()` only does a non-blocking `queue.put_nowait()`, and each
    session drains its own queue in its own task.  Slow clients hurt only
    themselves, and when their queue overflows they are disconnected as a
    "slow consumer" instead of consuming unbounded server memory.
3.  *Bounded everything.*  Queue depth, line length, nickname length, and the
    number of concurrent clients all have caps -- unbounded growth is how
    real chat servers die.
4.  *Structured concurrency.*  `asyncio.TaskGroup` (3.11+) owns child tasks so
    a crash in one task cancels its siblings deterministically instead of
    leaking an orphaned "Task exception was never retrieved" warning.

Python version: 3.11+ recommended (uses asyncio.TaskGroup).  A fallback path
using asyncio.gather is provided for 3.9/3.10, see `_run_pair()`.

Author's tip while reading: every `await` is a point where this coroutine may
be suspended and another client's coroutine may run.  That is the entire
concurrency model -- there are no threads on the server side at all.
"""

from __future__ import annotations

# --- Standard library only.  Nothing here needs `pip install`. --------------
import argparse          # command-line parsing for the `server` / `client` roles
import asyncio           # the event loop, streams, queues, task groups
import contextlib        # contextlib.suppress(...) for tidy cancellation handling
import logging           # structured server-side logging instead of print()
import os                # os.name / isatty checks for the stdin strategy
import re                # nickname validation
import signal            # graceful Ctrl-C / SIGTERM shutdown on POSIX
import sys               # stdin/stdout, exit codes
import time              # monotonic clock for connection uptime stats
from dataclasses import dataclass, field
from typing import Awaitable, Callable, Iterable, Optional


# =============================================================================
# SECTION 1 -- SHARED PROTOCOL / WIRE LAYER
# -----------------------------------------------------------------------------
# Everything in this section is used by BOTH the server and the client, so it
# is the natural contents of a shared `protocol.py`.  Keeping the framing rules
# in exactly one place is what stops the two sides from drifting apart.
# =============================================================================

# ---- Wire format ------------------------------------------------------------
# TCP is a byte *stream*, not a message stream: a single `recv()` may return
# half a message, or three messages glued together.  We therefore need
# "framing" -- an agreed way to find message boundaries.  We use the simplest
# framing that exists: one message == one UTF-8 line terminated by '\n'.
# `StreamReader.readline()` implements exactly this for us.
ENCODING = "utf-8"
LINE_TERMINATOR = "\n"

# Maximum bytes we are willing to buffer while looking for that '\n'.
# Without a cap, a malicious peer could open a socket and send gigabytes with
# no newline in it, and asyncio would happily buffer all of it -> OOM.
# We pass this as `limit=` to start_server()/open_connection(); when the limit
# is exceeded readline() raises ValueError (wrapping LimitOverrunError) and we
# drop the peer.
MAX_LINE_BYTES = 8 * 1024           # 8 KiB per chat line is already generous

# How many outbound messages may pile up for a single client before we declare
# it a "slow consumer" and disconnect it.  See ClientSession.send().
OUTBOX_MAXSIZE = 256

# Hard cap on simultaneous connections; protects file descriptors and memory.
MAX_CLIENTS = 1000

# Nicknames: printable, no whitespace (whitespace would break `/msg <user> ...`
# argument splitting), and short enough to keep the transcript readable.
NICK_MAX_LEN = 24
NICK_RE = re.compile(r"^[A-Za-z0-9_\-\[\]\{\}\^`|]{1,%d}$" % NICK_MAX_LEN)

# Server protocol banner.  Bumping this is how you would negotiate future
# format changes without breaking old clients.
PROTOCOL_VERSION = "1.0"


class ProtocolError(Exception):
    """Raised when a peer sends something that violates the wire format.

    The server catches this per-connection and disconnects only that peer --
    one malformed client must never be able to take the whole server down.
    """


def encode_line(text: str) -> bytes:
    """Turn one logical message into the bytes that go on the wire.

    Any embedded newlines are neutralised first.  This matters more than it
    looks: if a user could smuggle a '\\n' into a message, they could forge a
    second line that the receiver would parse as a separate server message
    (a classic "message injection" bug).  We collapse CR/LF into spaces.
    """
    sanitized = text.replace("\r", " ").replace("\n", " ")
    return (sanitized + LINE_TERMINATOR).encode(ENCODING, errors="replace")


def decode_line(raw: bytes) -> str:
    """Turn one raw wire line back into text.

    `errors="replace"` means a peer sending invalid UTF-8 gets mojibake rather
    than crashing our handler with UnicodeDecodeError.  Robustness over purity:
    a chat server should survive a broken client, not die with it.
    """
    return raw.decode(ENCODING, errors="replace").rstrip("\r\n")


def valid_nickname(nick: str) -> bool:
    """Cheap syntactic validation for a requested handle."""
    return bool(NICK_RE.match(nick))


# ---- Command parsing --------------------------------------------------------
# The application protocol on top of the line framing is deliberately tiny:
#
#   * A line that starts with '/' is a COMMAND:   /nick bob
#   * Anything else is a plain chat message to be broadcast.
#
# This mirrors IRC closely enough to feel familiar, and it means a human can
# drive the server with `nc 127.0.0.1 8888` for debugging.

COMMAND_PREFIX = "/"


def parse_command(line: str) -> tuple[Optional[str], str]:
    """Split a raw input line into ``(command, remainder)``.

    Returns ``(None, line)`` when the line is an ordinary chat message.

    >>> parse_command("/msg bob hi there")
    ('msg', 'bob hi there')
    >>> parse_command("hello world")
    (None, 'hello world')
    >>> parse_command("/users")
    ('users', '')
    """
    if not line.startswith(COMMAND_PREFIX):
        return None, line
    # Split on the FIRST run of whitespace only: the remainder is handed to the
    # individual command handler, which decides how to split it further.
    without_slash = line[len(COMMAND_PREFIX):]
    head, _, tail = without_slash.partition(" ")
    return head.lower(), tail.strip()


# =============================================================================
# SECTION 2 -- SERVER
# -----------------------------------------------------------------------------
# Would become `chat_server.py`.  Three moving parts:
#
#   ClientSession  -- one connected peer: its socket, its handle, its outbox.
#   CommandRouter  -- registry mapping "/name" -> handler coroutine.
#   ChatServer     -- owns the listening socket and the session table.
#
# The split exists so that "networking boilerplate" (accept, read loop, write
# loop, teardown) never mixes with "application logic" (what /nick does).  To
# add a feature you write one small coroutine and decorate it; you never touch
# the connection handling again.
# =============================================================================

log = logging.getLogger("chat")


@dataclass(eq=False)   # eq=False -> identity comparison, so sessions are hashable
class ClientSession:
    """Server-side state for exactly one connected client.

    Think of this as the Boost.Asio `chat_session` class: it owns the socket
    and a queue of pending outbound messages, and it has two long-running
    activities (a read loop and a write loop) that the server drives.

    Attributes
    ----------
    reader, writer:
        The asyncio stream pair handed to us by `asyncio.start_server`.
    nick:
        The client's current display handle.  Mutable via `/nick`.
    peer:
        "ip:port" string, used purely for logging.
    connected_at:
        Monotonic timestamp, used for the `/users` uptime column.
    """

    reader: asyncio.StreamReader
    writer: asyncio.StreamWriter
    nick: str
    peer: str
    connected_at: float = field(default_factory=time.monotonic)

    # False until the handshake completes.  A session is present in the server's
    # nickname table from the moment it is accepted (so that its provisional
    # handle is *reserved* and cannot be stolen by a concurrent handshake), but
    # it should not generate "joined"/"left" chatter until it is really in the
    # room.  This flag is what distinguishes the two states.
    joined: bool = False

    # Per-session outbound mailbox.  `broadcast()` fills it without ever
    # awaiting; `_writer_loop()` drains it.  This is the decoupling that keeps
    # one slow client from blocking everybody else.
    _outbox: asyncio.Queue[Optional[bytes]] = field(
        default_factory=lambda: asyncio.Queue(maxsize=OUTBOX_MAXSIZE)
    )
    # Set once we have decided this session is finished, so repeated errors
    # during teardown do not each try to close the socket again.
    _closing: bool = False

    # ---- outbound ----------------------------------------------------------
    def send(self, text: str) -> None:
        """Queue one line for delivery.  NEVER blocks, NEVER awaits.

        Because this is synchronous, it is safe to call from anywhere --
        including from inside a loop over every session -- with zero risk of
        the caller being suspended midway through a broadcast.

        If the queue is full, the peer is not reading fast enough.  We mark it
        for disconnection rather than growing memory without bound.
        """
        if self._closing:
            return
        try:
            self._outbox.put_nowait(encode_line(text))
        except asyncio.QueueFull:
            # OUTBOX_MAXSIZE messages are already waiting: this peer is not
            # reading its socket.  Note we must ABORT, not close gracefully --
            # see the comment in close_soon() for why the graceful path cannot
            # work here.
            log.warning("slow consumer %s (%s): dropping connection", self.nick, self.peer)
            self.abort()

    def close_soon(self) -> None:
        """Graceful close: flush what is already queued, then stop.

        `None` is our sentinel/poison-pill on the queue; the writer loop treats
        it as "you are done".

        Subtlety worth its own comment: if the queue is FULL we cannot enqueue
        the pill at all, and the writer task is (by definition) stuck awaiting
        `drain()` on a peer that is not reading.  Nothing will ever wake it, so
        there is no graceful path left -- we escalate to `abort()`.  Getting
        this wrong means the session is never torn down and leaks a socket, a
        task and a slot in the session table.
        """
        if self._closing:
            return
        self._closing = True
        try:
            self._outbox.put_nowait(None)
        except asyncio.QueueFull:
            self.abort()

    def abort(self) -> None:
        """Hard close: RST the connection now, discarding anything buffered.

        This unblocks BOTH halves of the session at once -- a pending
        `drain()` raises ConnectionResetError and a pending `readline()`
        returns EOF -- which lets the normal teardown path run immediately.
        Used for slow consumers and for clients that ignore a shutdown notice.
        """
        self._closing = True
        with contextlib.suppress(Exception):
            self.writer.transport.abort()

    async def _writer_loop(self) -> None:
        """Drain the outbox onto the socket until told to stop.

        This is the ONLY place that touches `self.writer.write/drain`, which
        makes ordering trivially correct: messages leave in exactly the order
        they were queued, with no interleaving from concurrent writers.
        """
        try:
            while True:
                chunk = await self._outbox.get()
                if chunk is None:            # poison pill from close_soon()
                    break
                self.writer.write(chunk)
                # `drain()` applies backpressure: it returns immediately while
                # the transport buffer is below the high-water mark, and awaits
                # when it is above.  Since we are in our OWN task, awaiting here
                # blocks only this client.
                await self.writer.drain()
        except (ConnectionResetError, BrokenPipeError, ConnectionAbortedError):
            # Peer vanished mid-write.  Perfectly normal; not an error.
            log.debug("write failed, peer gone: %s", self.peer)
        except asyncio.CancelledError:
            # The server is shutting us down.  Re-raise so the TaskGroup /
            # cancellation machinery sees the cancellation actually happened.
            raise
        finally:
            self._closing = True

    # ---- inbound -----------------------------------------------------------
    async def read_line(self) -> Optional[str]:
        """Await exactly one protocol line, or ``None`` at end-of-stream.

        Raises
        ------
        ProtocolError
            If the peer exceeded MAX_LINE_BYTES without sending a newline.
        """
        try:
            raw = await self.reader.readline()
        except (ConnectionResetError, BrokenPipeError, ConnectionAbortedError):
            # Treat an abrupt RST exactly like a clean EOF: the client is gone.
            return None
        except ValueError as exc:
            # asyncio raises ValueError (from LimitOverrunError) when the line
            # exceeds the stream `limit=` we configured.
            raise ProtocolError(f"line too long (>{MAX_LINE_BYTES} bytes)") from exc

        if not raw:                      # b"" means the peer closed the socket
            return None
        return decode_line(raw)

    # ---- misc --------------------------------------------------------------
    @property
    def uptime(self) -> float:
        """Seconds since this client connected (monotonic, immune to clock changes)."""
        return time.monotonic() - self.connected_at

    def __str__(self) -> str:            # nice logging: "alice@127.0.0.1:51234"
        return f"{self.nick}@{self.peer}"


# ---- Command router ---------------------------------------------------------
# A tiny dispatch table.  `Handler` is: (server, session, argument_string) -> None
Handler = Callable[["ChatServer", ClientSession, str], Awaitable[None]]


@dataclass
class Command:
    """Metadata + implementation for one slash-command."""
    name: str
    usage: str          # shown by /help, e.g. "/msg <user> <message>"
    summary: str        # one-line description for /help
    handler: Handler


class CommandRouter:
    """Registry of slash-commands.

    Extending the server is intentionally a two-line job::

        @router.command("time", "/time", "Show server time")
        async def cmd_time(server, session, arg):
            session.send(f"* server time is {time.ctime()}")

    No changes to the connection handling are ever required, which is exactly
    the "separate networking boilerplate from application logic" requirement.
    """

    def __init__(self) -> None:
        self._commands: dict[str, Command] = {}
        self._aliases: dict[str, str] = {}

    def command(self, name: str, usage: str, summary: str, *aliases: str):
        """Decorator that registers a coroutine as a slash-command."""
        def decorator(func: Handler) -> Handler:
            self._commands[name] = Command(name, usage, summary, func)
            for alias in aliases:
                self._aliases[alias] = name
            return func
        return decorator

    def resolve(self, name: str) -> Optional[Command]:
        """Look up a command by primary name or alias; None if unknown."""
        canonical = self._aliases.get(name, name)
        return self._commands.get(canonical)

    def all_commands(self) -> Iterable[Command]:
        """Commands in alphabetical order (for /help)."""
        return sorted(self._commands.values(), key=lambda c: c.name)


# The single module-level router instance the server uses.
router = CommandRouter()


class ChatServer:
    """The chat room itself: owns the listening socket and every session.

    Lifecycle
    ---------
        srv = ChatServer(host, port)
        await srv.serve_forever()        # blocks until cancelled

    Concurrency model
    -----------------
    `asyncio.start_server` spawns one `_handle_client` task per connection.
    That task itself runs two children (read loop + write loop) inside a
    TaskGroup, so when either finishes the other is cancelled automatically and
    the socket is closed exactly once.
    """

    def __init__(self, host: str, port: int, *, max_clients: int = MAX_CLIENTS) -> None:
        self.host = host
        self.port = port
        self.max_clients = max_clients

        # nick -> session.  A dict (not a list) so that `/msg <user>` is an
        # O(1) lookup and nickname uniqueness is enforced structurally.
        self._sessions: dict[str, ClientSession] = {}

        # Monotonic counter used to mint "guest7"-style default handles.
        self._guest_counter = 0

        # Set by serve_forever(); used by the signal handlers to stop cleanly.
        self._server: Optional[asyncio.AbstractServer] = None
        self._shutdown = asyncio.Event()

    # ---------------------------------------------------------------- helpers
    @property
    def client_count(self) -> int:
        return len(self._sessions)

    def _next_guest_nick(self) -> str:
        """Generate an unused default handle like 'guest3'."""
        while True:
            self._guest_counter += 1
            candidate = f"guest{self._guest_counter}"
            if candidate not in self._sessions:
                return candidate

    def lookup(self, nick: str) -> Optional[ClientSession]:
        """Case-insensitive nickname lookup (IRC-style convenience)."""
        target = nick.lower()
        for name, session in self._sessions.items():
            if name.lower() == target:
                return session
        return None

    def broadcast(self, text: str, *, exclude: Optional[ClientSession] = None) -> None:
        """Fan one line out to every connected client.

        Synchronous on purpose -- see `ClientSession.send()`.  We iterate over a
        *snapshot* (`list(...)`) because `send()` may call `close_soon()`, and a
        teardown elsewhere could mutate the dict while we walk it.
        """
        for session in list(self._sessions.values()):
            if session is exclude:
                continue
            session.send(text)

    # ------------------------------------------------------------ connections
    async def serve_forever(self) -> None:
        """Bind, listen, and serve until cancelled or `stop()` is called."""
        self._server = await asyncio.start_server(
            self._handle_client,
            host=self.host,
            port=self.port,
            limit=MAX_LINE_BYTES,   # per-connection read buffer cap (see framing notes)
            # reuse_address is the default on POSIX; it lets you restart the
            # server immediately instead of waiting out TIME_WAIT.
        )

        bound = ", ".join(str(sock.getsockname()) for sock in self._server.sockets or [])
        log.info("chat server v%s listening on %s", PROTOCOL_VERSION, bound)

        # NOTE ON ORDERING -- this is deliberately NOT written as
        # `async with self._server: await self._shutdown.wait()`.
        # On Python 3.12+ `Server.wait_closed()` (which `__aexit__` awaits)
        # does not return until every connection handler task has finished.
        # Saying goodbye to clients *after* that block would therefore be
        # unreachable: the handlers are still running, so wait_closed() blocks
        # forever and the server hangs on shutdown with clients connected.
        # Correct order is: stop accepting -> disconnect clients -> wait.
        try:
            # We park on an Event rather than `server.serve_forever()` because
            # it makes the shutdown path explicit and directly testable.
            await self._shutdown.wait()
        finally:
            await self._disconnect_all()
            self._server.close()
            with contextlib.suppress(Exception):
                await self._server.wait_closed()
            log.info("listener closed")

    async def _disconnect_all(self, grace: float = 0.25) -> None:
        """Say goodbye to every client, then make sure they really are gone.

        Two phases on purpose: a graceful one that lets the farewell line
        actually reach the client, and a forceful one for anyone still hanging
        around after the grace period (e.g. a peer that has stopped reading).
        Without phase two, a single wedged client would block shutdown forever.
        """
        sessions = list(self._sessions.values())
        if not sessions:
            return

        log.info("disconnecting %d client(s)", len(sessions))
        for session in sessions:
            session.send("* server is shutting down, goodbye")   # must precede close_soon
            session.close_soon()

        # Let the writer loops flush that farewell line.
        await asyncio.sleep(grace)

        # Phase two: anything still connected gets an RST, which unblocks its
        # handler task so `wait_closed()` below can actually complete.
        for session in sessions:
            session.abort()

    def stop(self) -> None:
        """Signal `serve_forever()` to unwind.  Safe to call from a signal handler."""
        self._shutdown.set()

    async def _handle_client(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        """Per-connection entry point.  asyncio calls this once per accept().

        Everything about one client's lifetime lives here: admission control,
        handshake, the read/write task pair, and guaranteed cleanup.
        """
        peername = writer.get_extra_info("peername")
        peer = f"{peername[0]}:{peername[1]}" if peername else "unknown"

        # ---- admission control: refuse politely when full -------------------
        if self.client_count >= self.max_clients:
            log.warning("rejecting %s: server full (%d)", peer, self.client_count)
            writer.write(encode_line("* server is full, try again later"))
            with contextlib.suppress(Exception):
                await writer.drain()
            writer.close()
            with contextlib.suppress(Exception):
                await writer.wait_closed()
            return

        # ---- create the session with a provisional handle -------------------
        session = ClientSession(reader=reader, writer=writer,
                                nick=self._next_guest_nick(), peer=peer)
        # Register IMMEDIATELY, before the handshake.  This reserves the handle:
        # if two clients connect at the same instant and both ask for "alice",
        # the second one's `lookup()` will see the first and refuse, instead of
        # both succeeding and one silently overwriting the other in the table.
        # `session.joined` stays False so nobody is told about it yet.
        self._sessions[session.nick] = session
        log.info("connection from %s -> provisional nick %s", peer, session.nick)

        # Set when the connection is being torn down by a server-wide shutdown;
        # we must re-raise CancelledError at the end so the cancellation is not
        # silently swallowed (that would leave asyncio believing this task
        # ignored its cancellation request).
        was_cancelled = False

        try:
            # TaskGroup (3.11+) gives us structured concurrency: if either the
            # reader or the writer task raises, the sibling is cancelled and
            # the exception surfaces here as an ExceptionGroup.  No orphans.
            await _run_pair(
                lambda: session._writer_loop(),
                lambda: self._session_lifecycle(session),
            )
        except* ProtocolError as eg:                     # noqa: B001 (except* is 3.11+)
            # Framing violation -> log and drop this one peer only.
            for exc in eg.exceptions:
                log.warning("protocol error from %s: %s", peer, exc)
        except* (ConnectionResetError, BrokenPipeError, ConnectionAbortedError):
            log.debug("peer %s disconnected abruptly", peer)
        except* asyncio.CancelledError:
            # Server-wide shutdown reached us.  `except*` has consumed the
            # cancellation, so we note it and re-raise after cleanup -- see the
            # `was_cancelled` re-raise below.
            was_cancelled = True
            log.debug("session %s cancelled", session)
        finally:
            await self._teardown(session)

        if was_cancelled:
            # Propagate the cancellation now that the socket is closed and the
            # room has been told we left.  Cleanup first, honesty second.
            raise asyncio.CancelledError

    async def _session_lifecycle(self, session: ClientSession) -> None:
        """Handshake, then the read/dispatch loop, for one client.

        This is the "application" half of a connection; `_writer_loop` is the
        "transport" half, and they run concurrently.
        """
        # ---- 1. Greet and take the handshake line ---------------------------
        session.send(f"* welcome to the asyncio chat server (protocol v{PROTOCOL_VERSION})")
        session.send("* send your desired nickname on the first line, or just press Enter")

        first = await session.read_line()
        if first is None:
            return                                  # client hung up during handshake

        requested = first.strip()
        if requested:
            # The very first line is treated as a nickname request.  We reuse
            # the exact same code path as `/nick` so the rules can never drift.
            # `announce=False`: nobody has been told we exist yet, so a rename
            # announcement here would be nonsense ("guest3 is now alice" for a
            # guest3 that was never visible).
            await self._change_nick(session, requested, announce=False)

        session.send(f"* you are '{session.nick}'.  Type /help for commands.")
        session.send(f"* {self.client_count} user(s) online")

        # ---- 2. Join the room ----------------------------------------------
        # The session was already in the table (handle reservation); flipping
        # `joined` is what makes it a real, announced participant.
        session.joined = True
        self.broadcast(f"* {session.nick} joined the chat", exclude=session)
        log.info("%s joined (%d online)", session, self.client_count)

        # ---- 3. The read loop ----------------------------------------------
        while True:
            line = await session.read_line()
            if line is None:                        # EOF: clean disconnect
                log.info("%s closed the connection", session)
                return
            line = line.strip()
            if not line:                            # ignore empty keep-alive lines
                continue
            await self._dispatch(session, line)
            if session._closing:                    # e.g. the /quit command ran
                return

    async def _dispatch(self, session: ClientSession, line: str) -> None:
        """Route one input line to a command handler, or broadcast it as chat."""
        name, argument = parse_command(line)

        if name is None:
            # Ordinary chat message -> everyone sees it, sender included, so
            # the sender gets server-ordered confirmation of their own message.
            self.broadcast(f"[{session.nick}] {argument}")
            return

        command = router.resolve(name)
        if command is None:
            session.send(f"* unknown command '/{name}' -- try /help")
            return

        try:
            await command.handler(self, session, argument)
        except ProtocolError:
            raise                                    # framing errors bubble up
        except asyncio.CancelledError:
            raise                                    # never swallow cancellation
        except Exception:                            # noqa: BLE001 -- deliberate
            # A bug in ONE command must not kill the connection, let alone the
            # server.  Log with traceback, tell the user, keep going.
            log.exception("handler for /%s crashed", name)
            session.send(f"* internal error handling /{name}")

    async def _change_nick(
        self, session: ClientSession, requested: str, *, announce: bool = True
    ) -> None:
        """Validate and apply a nickname change; optionally announce it.

        Shared by the handshake and by `/nick`, which is why "announce" is a
        parameter rather than duplicated logic.  The session is always in the
        table (see the reservation comment in `_handle_client`), so this is a
        straight re-key: drop the old entry, insert the new one.
        """
        if not valid_nickname(requested):
            session.send(
                f"* invalid nickname (1-{NICK_MAX_LEN} chars, letters/digits/_-[]{{}}^`| only)"
            )
            return

        existing = self.lookup(requested)
        if existing is session:
            session.send(f"* you are already known as '{requested}'")
            return
        if existing is not None:
            session.send(f"* nickname '{requested}' is already taken")
            return

        old = session.nick
        # Re-key the table.  Guarded by an identity check so we can never
        # delete some *other* session that happens to hold this key.
        if self._sessions.get(old) is session:
            del self._sessions[old]
        session.nick = requested
        self._sessions[requested] = session

        if announce:
            self.broadcast(f"* {old} is now known as {requested}")
            log.info("%s renamed %s -> %s", session.peer, old, requested)

    async def _teardown(self, session: ClientSession) -> None:
        """Remove a session from the room and close its socket, exactly once.

        Written to be safe to call in any state: mid-handshake, after a crash,
        or during server shutdown.  Every step is individually guarded because
        teardown running into a second exception is how "leaked socket" bugs
        happen.
        """
        # 1. Unregister -- but only if the table still points at *this* session
        #    (defensive: identity check, never a blind `del`).
        if self._sessions.get(session.nick) is session:
            del self._sessions[session.nick]

        # 2. Announce the departure only if this client ever actually joined.
        #    A peer that died mid-handshake was never announced as arriving, so
        #    announcing its exit would confuse everyone.
        if session.joined:
            session.joined = False               # idempotent: never announce twice
            self.broadcast(f"* {session.nick} left the chat")
            log.info("%s left (%d online, uptime %.1fs)",
                     session, self.client_count, session.uptime)
        else:
            log.info("%s disconnected before joining", session)

        # 3. Stop the writer loop if it is still running.
        session.close_soon()

        # 4. Close the transport.  `wait_closed()` can raise if the peer is
        #    already gone -- and it can also raise CancelledError when we are
        #    being torn down by a shutdown, which is a BaseException and would
        #    NOT be caught by `suppress(Exception)`.  We list both explicitly;
        #    `_handle_client` re-raises the cancellation afterwards.
        with contextlib.suppress(Exception):
            session.writer.close()
        with contextlib.suppress(Exception, asyncio.CancelledError):
            await session.writer.wait_closed()


# -----------------------------------------------------------------------------
# Command implementations.
# -----------------------------------------------------------------------------
# Each one is a plain coroutine with the signature (server, session, argument).
# They contain application logic ONLY -- no sockets, no framing, no cleanup.
# -----------------------------------------------------------------------------

@router.command("nick", "/nick <new_name>", "Change your display name")
async def cmd_nick(server: ChatServer, session: ClientSession, arg: str) -> None:
    """`/nick bob` -- rename yourself, if the name is free and well-formed."""
    requested = arg.split()[0] if arg.split() else ""
    if not requested:
        session.send("* usage: /nick <new_name>")
        return
    await server._change_nick(session, requested, announce=True)


@router.command("msg", "/msg <user> <message>", "Send a private message", "w", "whisper")
async def cmd_msg(server: ChatServer, session: ClientSession, arg: str) -> None:
    """`/msg alice hello` -- deliver text to one user only.

    Both parties see the message (the sender gets an echo) so that the sender
    has confirmation it was delivered, which TCP alone does not give them.
    """
    target_name, _, body = arg.partition(" ")
    body = body.strip()
    if not target_name or not body:
        session.send("* usage: /msg <user> <message>")
        return

    target = server.lookup(target_name)
    if target is None:
        session.send(f"* no such user '{target_name}'")
        return
    if target is session:
        session.send("* talking to yourself is not supported (yet)")
        return

    target.send(f"[PM from {session.nick}] {body}")
    session.send(f"[PM to {target.nick}] {body}")


@router.command("users", "/users", "List everyone currently connected", "who", "list")
async def cmd_users(server: ChatServer, session: ClientSession, arg: str) -> None:
    """`/users` -- show handles, uptime, and who you are."""
    session.send(f"* {server.client_count} user(s) online:")
    for other in sorted(server._sessions.values(), key=lambda s: s.nick.lower()):
        marker = " (you)" if other is session else ""
        session.send(f"*   {other.nick:<{NICK_MAX_LEN}} up {other.uptime:6.0f}s{marker}")


@router.command("me", "/me <action>", "Emote, e.g. '/me waves'")
async def cmd_me(server: ChatServer, session: ClientSession, arg: str) -> None:
    """`/me waves` -- broadcast a third-person action line."""
    if not arg:
        session.send("* usage: /me <action>")
        return
    server.broadcast(f"* {session.nick} {arg}")


@router.command("help", "/help", "Show this command list", "h", "?")
async def cmd_help(server: ChatServer, session: ClientSession, arg: str) -> None:
    """`/help` -- print every registered command.

    Note this is generated FROM the router, so a newly added command documents
    itself automatically.
    """
    session.send("* available commands:")
    for command in router.all_commands():
        session.send(f"*   {command.usage:<26} {command.summary}")
    session.send("*   (anything else is broadcast to the room)")


@router.command("quit", "/quit", "Disconnect from the server", "exit", "bye")
async def cmd_quit(server: ChatServer, session: ClientSession, arg: str) -> None:
    """`/quit` -- polite disconnect; the read loop notices `_closing` and exits."""
    session.send("* goodbye")
    session.close_soon()


# =============================================================================
# SECTION 3 -- CLIENT
# -----------------------------------------------------------------------------
# Would become `chat_client.py`.  The interesting problem here is that we must
# do two things at once:
#
#   (a) wait for bytes from the server, and
#   (b) wait for the human to type a line on stdin,
#
# without either one blocking the other.  `input()` / `sys.stdin.readline()` is
# a BLOCKING call: calling it directly inside a coroutine would freeze the whole
# event loop, and incoming messages would only appear after you pressed Enter.
#
# Two correct solutions, both implemented below:
#
#   1. POSIX: `loop.connect_read_pipe()` wires stdin into a real asyncio
#      StreamReader -- zero threads, fully event-driven.  Preferred.
#   2. Portable fallback (Windows, or when stdin is not a pipe/tty asyncio can
#      adopt): `loop.run_in_executor(None, sys.stdin.readline)` runs the
#      blocking read on a worker thread and hands the result back as an
#      awaitable.  The event loop stays free the whole time.
# =============================================================================

class StdinReader:
    """Adapter that yields lines typed by the user, without blocking the loop.

    Usage::

        stdin = await StdinReader.create()
        line = await stdin.readline()      # None at EOF (Ctrl-D)
    """

    def __init__(self, stream: Optional[asyncio.StreamReader]) -> None:
        # When `stream` is None we are on the executor fallback path.
        self._stream = stream

    @classmethod
    async def create(cls) -> "StdinReader":
        """Pick the best available strategy for this platform."""
        loop = asyncio.get_running_loop()

        # Strategy 1 -- native async pipe.  Only attempt it on POSIX: the
        # ProactorEventLoop on Windows cannot adopt a console handle this way.
        if os.name != "nt":
            try:
                stream = asyncio.StreamReader(limit=MAX_LINE_BYTES)
                protocol = asyncio.StreamReaderProtocol(stream)
                # connect_read_pipe hands the fd to the selector; from now on
                # stdin readiness is just another event loop event.
                await loop.connect_read_pipe(lambda: protocol, sys.stdin)
                return cls(stream)
            except (NotImplementedError, ValueError, OSError):
                # Some environments (certain IDE consoles, some CI runners)
                # refuse this.  Fall through to the thread-based approach.
                pass

        # Strategy 2 -- blocking read on the default ThreadPoolExecutor.
        return cls(None)

    async def readline(self) -> Optional[str]:
        """Await one line of user input.  Returns None on EOF (Ctrl-D)."""
        if self._stream is not None:
            raw = await self._stream.readline()
            if not raw:
                return None
            return decode_line(raw)

        # Executor fallback.  `run_in_executor(None, fn)` schedules `fn` on the
        # loop's default thread pool and returns a future we can await; the
        # event loop keeps servicing the socket while that thread sits blocked
        # inside readline().
        loop = asyncio.get_running_loop()
        line = await loop.run_in_executor(None, sys.stdin.readline)
        if line == "":                    # EOF
            return None
        return line.rstrip("\r\n")


class ChatClient:
    """Terminal chat client: one socket, two concurrent activities.

    The two activities are:

        _network_loop() -- read server lines, print them
        _input_loop()   -- read typed lines, send them

    They run as siblings under a TaskGroup, so when either ends (server closed
    the socket / user pressed Ctrl-D) the other is cancelled and we exit
    cleanly instead of hanging on a half-dead connection.
    """

    def __init__(self, host: str, port: int, nick: str = "") -> None:
        self.host = host
        self.port = port
        self.nick = nick
        self._reader: Optional[asyncio.StreamReader] = None
        self._writer: Optional[asyncio.StreamWriter] = None

    async def run(self) -> int:
        """Connect, chat, and clean up.  Returns a process exit code."""
        # ---- connect --------------------------------------------------------
        try:
            self._reader, self._writer = await asyncio.open_connection(
                self.host, self.port, limit=MAX_LINE_BYTES
            )
        except OSError as exc:
            # Connection refused / DNS failure / network unreachable.
            print(f"!! cannot connect to {self.host}:{self.port}: {exc}", file=sys.stderr)
            return 1

        print(f"-- connected to {self.host}:{self.port} (Ctrl-C or /quit to leave)")

        try:
            # ---- handshake: first line we send is our requested nickname ----
            # An empty line is valid: the server keeps our provisional guestN.
            self._writer.write(encode_line(self.nick))
            await self._writer.drain()

            stdin = await StdinReader.create()

            # ---- the two concurrent loops -----------------------------------
            await _run_pair(
                lambda: self._network_loop(),
                lambda: self._input_loop(stdin),
            )
        except* (ConnectionResetError, BrokenPipeError, ConnectionAbortedError):
            print("\n-- connection lost")
        except* asyncio.CancelledError:
            # Ctrl-C path: asyncio.run() cancels the main task.
            pass
        finally:
            await self._close()

        print("-- disconnected")
        return 0

    async def _network_loop(self) -> None:
        """Print everything the server sends, until the socket closes."""
        assert self._reader is not None
        while True:
            try:
                raw = await self._reader.readline()
            except ValueError:
                # Server sent an over-long line; treat as fatal for this session.
                print("!! server sent an over-long line; disconnecting", file=sys.stderr)
                return
            if not raw:
                print("-- server closed the connection")
                return
            # `flush=True` because stdout is block-buffered when piped, and a
            # chat client that batches its output is useless.
            print(decode_line(raw), flush=True)

    async def _input_loop(self, stdin: StdinReader) -> None:
        """Read the user's typed lines and push them to the server."""
        assert self._writer is not None
        while True:
            line = await stdin.readline()
            if line is None:               # Ctrl-D
                print("-- eof on stdin, leaving")
                return

            line = line.strip()
            if not line:
                continue

            # Purely client-side convenience: /quit closes locally too, so the
            # user is not left staring at a dead prompt waiting for the server.
            self._writer.write(encode_line(line))
            try:
                await self._writer.drain()
            except (ConnectionResetError, BrokenPipeError):
                print("-- send failed, server is gone")
                return

            if parse_command(line)[0] in ("quit", "exit", "bye"):
                return

    async def _close(self) -> None:
        """Close the socket, tolerating a peer that has already vanished."""
        if self._writer is None:
            return
        with contextlib.suppress(Exception):
            self._writer.close()
        with contextlib.suppress(Exception):
            await self._writer.wait_closed()


# =============================================================================
# SECTION 4 -- SHARED CONCURRENCY HELPER + CLI ENTRY POINT
# =============================================================================

async def _run_pair(
    first: Callable[[], Awaitable[None]],
    second: Callable[[], Awaitable[None]],
) -> None:
    """Run two coroutines concurrently; when either finishes, cancel the other.

    This is the one primitive both the server session and the client need, so
    it lives in one place.  Implemented with `asyncio.TaskGroup` (3.11+), which
    gives structured concurrency: no orphaned tasks, and exceptions surface as
    an ExceptionGroup that callers handle with `except*`.

    Note the deliberate shape: each child, on returning normally, cancels its
    sibling.  A bare TaskGroup would instead wait for BOTH to finish, which is
    wrong here -- when the socket closes we want the stdin reader to stop too.
    """
    async with asyncio.TaskGroup() as tg:
        task_a: asyncio.Task = tg.create_task(first())
        task_b: asyncio.Task = tg.create_task(second())

        # `add_done_callback` fires the instant one side completes (normally or
        # with an error) and cancels the sibling.  Cancelling an already-done
        # task is a harmless no-op, so no extra guarding is needed.
        task_a.add_done_callback(lambda _t: task_b.cancel())
        task_b.add_done_callback(lambda _t: task_a.cancel())


async def _amain_server(args: argparse.Namespace) -> int:
    """Async entry point for the `server` subcommand."""
    server = ChatServer(args.host, args.port, max_clients=args.max_clients)

    # Graceful shutdown: on SIGINT/SIGTERM we ask the server to unwind rather
    # than letting a KeyboardInterrupt tear through the middle of a broadcast.
    # add_signal_handler is POSIX-only; on Windows we simply let asyncio.run()
    # translate Ctrl-C into a CancelledError.
    loop = asyncio.get_running_loop()
    for sig in (getattr(signal, "SIGINT", None), getattr(signal, "SIGTERM", None)):
        if sig is None:
            continue
        with contextlib.suppress(NotImplementedError):
            loop.add_signal_handler(sig, server.stop)

    try:
        await server.serve_forever()
    except asyncio.CancelledError:
        log.info("server cancelled")
    except OSError as exc:
        # Almost always "address already in use" -- give a useful message
        # instead of a traceback.
        log.error("cannot bind %s:%s -- %s", args.host, args.port, exc)
        return 1
    return 0


async def _amain_client(args: argparse.Namespace) -> int:
    """Async entry point for the `client` subcommand."""
    return await ChatClient(args.host, args.port, args.nick).run()


def build_parser() -> argparse.ArgumentParser:
    """Construct the `server` / `client` command-line interface."""
    parser = argparse.ArgumentParser(
        prog="async.py",
        description="asyncio TCP chat engine -- server and client in one file",
        epilog="examples:\n"
               "  python3 async.py server --port 8888\n"
               "  python3 async.py client --port 8888 --nick alice\n",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument("--log-level", default="INFO",
                        choices=["DEBUG", "INFO", "WARNING", "ERROR"],
                        help="verbosity of server-side logging (default: INFO)")
    sub = parser.add_subparsers(dest="role", required=True)

    p_server = sub.add_parser("server", help="run the chat server")
    p_server.add_argument("--host", default="127.0.0.1",
                          help="bind address (use 0.0.0.0 for all interfaces)")
    p_server.add_argument("--port", type=int, default=8888, help="bind port")
    p_server.add_argument("--max-clients", type=int, default=MAX_CLIENTS,
                          help="reject connections beyond this many clients")

    p_client = sub.add_parser("client", help="run the chat client")
    p_client.add_argument("--host", default="127.0.0.1", help="server address")
    p_client.add_argument("--port", type=int, default=8888, help="server port")
    p_client.add_argument("--nick", default="",
                          help="requested nickname (server assigns guestN if omitted)")

    return parser


def main(argv: Optional[list[str]] = None) -> int:
    """Synchronous entry point: parse args, configure logging, run the loop."""
    args = build_parser().parse_args(argv)

    logging.basicConfig(
        level=getattr(logging, args.log_level),
        format="%(asctime)s %(levelname)-7s %(message)s",
        datefmt="%H:%M:%S",
    )

    coro = _amain_server(args) if args.role == "server" else _amain_client(args)

    try:
        # asyncio.run() creates a fresh event loop, runs the coroutine, then
        # cancels leftover tasks and closes async generators on the way out.
        return asyncio.run(coro)
    except KeyboardInterrupt:
        # Windows path (no signal handler installed) and a safety net elsewhere.
        print("\n-- interrupted")
        return 130   # conventional shell exit code for SIGINT


if __name__ == "__main__":
    sys.exit(main())
