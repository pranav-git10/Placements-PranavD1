"""Multi-process deployment: real parallelism despite the GIL.

A single Python process runs one event loop on one core. That is enough for tens
of thousands of *idle* connections, but routing, JSON encoding and socket writes
are CPU work, and the GIL means threads will not spread that work across cores.
Processes will.

Two ways to get connections into N worker processes:

``handoff`` (default, portable)
    The parent owns the one listening socket, accepts every connection, and
    passes the accepted file descriptor to a worker over a Unix socketpair using
    ``SCM_RIGHTS`` (``socket.send_fds``). Round-robin, so distribution is exact
    rather than up to the kernel. Works on macOS and Linux.

``reuseport``
    Every worker binds the same port with ``SO_REUSEPORT`` and the kernel
    decides who gets each connection. No parent bottleneck, but the behaviour is
    platform-dependent: **Linux 3.9+ load-balances across listeners, macOS/BSD
    does not** — there, one worker receives every connection and the other
    workers sit idle. Measured, not assumed: see the README.

Whichever dispatch is used, clients in one room end up spread across processes,
so workers replicate messages and presence to each other over
:class:`~chat.bus.ProcessBus`.

    parent   accept loop ──fd──> worker i
             broker thread <── inbound queue <── every worker
                           ──> outbound queue i ──> worker i
"""

from __future__ import annotations

import asyncio
import logging
import multiprocessing as mp
import os
import signal
import socket
import threading
from typing import Any

from .bus import ProcessBus, run_broker
from .server import ChatServer

__all__ = ["run_cluster", "DISPATCH_MODES"]

log = logging.getLogger("chat.cluster")

QUEUE_SIZE = 20_000
DISPATCH_MODES = ("handoff", "reuseport")


# --------------------------------------------------------------------- #
# parent side
# --------------------------------------------------------------------- #


def _accept_and_distribute(
    listener: socket.socket, channels: list[socket.socket], stop: threading.Event
) -> None:
    """Accept connections and hand each one to the next worker, round-robin.

    Runs on a thread in the parent. ``accept`` and ``send_fds`` are both cheap
    compared with everything the worker then does with the connection, so the
    parent does not become the bottleneck.
    """
    listener.settimeout(0.2)
    index = 0
    handed = 0
    while not stop.is_set():
        try:
            conn, _addr = listener.accept()
        except (TimeoutError, socket.timeout):
            continue
        except OSError:
            break

        # Try workers in turn: if one has died, its socketpair is broken and we
        # move on rather than dropping the client.
        delivered = False
        for attempt in range(len(channels)):
            target = channels[(index + attempt) % len(channels)]
            try:
                socket.send_fds(target, [b"c"], [conn.fileno()])
                delivered = True
                break
            except OSError:
                continue
        index += 1
        if delivered:
            handed += 1
        else:
            log.error("no worker accepted the connection; closing it")
        conn.close()  # the worker holds its own duplicate of the fd now
    log.info("dispatcher stopped after handing off %d connection(s)", handed)


# --------------------------------------------------------------------- #
# worker side
# --------------------------------------------------------------------- #


def _serve_handed_off(server: ChatServer, channel: socket.socket) -> None:
    """Watch the Unix channel for incoming file descriptors.

    ``add_reader`` wires the raw fd into the event loop, so the worker stays
    fully asynchronous: no thread, no polling.
    """
    loop = asyncio.get_running_loop()
    channel.setblocking(False)

    def on_readable() -> None:
        try:
            message, fds, _flags, _addr = socket.recv_fds(channel, 1, 1)
        except BlockingIOError:
            return
        except OSError:
            loop.remove_reader(channel.fileno())
            return

        if not message and not fds:  # parent closed the channel
            loop.remove_reader(channel.fileno())
            return

        for fd in fds:
            sock = socket.socket(fileno=fd)
            loop.create_task(server.transport.adopt(sock))

    loop.add_reader(channel.fileno(), on_readable)


def _worker_main(
    node_id: str,
    host: str,
    port: int,
    dispatch: str,
    inbound: Any,
    outbound: Any,
    channel: socket.socket | None,
    options: dict[str, Any],
    log_level: int,
) -> None:
    """Entry point for each worker process."""
    logging.basicConfig(
        level=log_level,
        format=f"%(asctime)s [node {node_id}] %(levelname)s %(name)s: %(message)s",
        datefmt="%H:%M:%S",
    )
    handoff = dispatch == "handoff"
    bus = ProcessBus(node_id, inbound, outbound)
    server = ChatServer(
        host,
        port,
        node_id=node_id,
        bus=bus,
        reuse_port=not handoff,
        bind=not handoff,
        **options,
    )

    async def main() -> None:
        loop = asyncio.get_running_loop()
        shutdown = asyncio.Event()
        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                loop.add_signal_handler(sig, shutdown.set)
            except (NotImplementedError, ValueError):
                pass

        await server.start()
        if handoff:
            assert channel is not None
            _serve_handed_off(server, channel)
            log.info("worker %s ready for handoffs (pid %d)", node_id, os.getpid())
            await shutdown.wait()
        else:
            log.info("worker %s listening (pid %d)", node_id, os.getpid())
            serve = asyncio.create_task(server.transport.serve_forever())
            await shutdown.wait()
            serve.cancel()
        await server.stop()

    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
    finally:
        bus.close()
        log.info("worker %s stopped", node_id)


# --------------------------------------------------------------------- #
# launcher
# --------------------------------------------------------------------- #


def run_cluster(
    host: str,
    port: int,
    workers: int,
    *,
    dispatch: str = "handoff",
    log_level: int = logging.INFO,
    backlog: int = 512,
    **options: Any,
) -> None:
    """Run ``workers`` server processes plus the parent's broker/dispatcher."""
    if workers < 1:
        raise ValueError("workers must be >= 1")
    if dispatch not in DISPATCH_MODES:
        raise ValueError(f"dispatch must be one of {DISPATCH_MODES}")

    ctx = mp.get_context("spawn")
    inbound = ctx.Queue(maxsize=QUEUE_SIZE)
    outbounds = {str(i): ctx.Queue(maxsize=QUEUE_SIZE) for i in range(workers)}

    stop = threading.Event()
    threads: list[threading.Thread] = []
    listener: socket.socket | None = None
    parent_channels: list[socket.socket] = []
    worker_channels: list[socket.socket | None] = [None] * workers

    if dispatch == "handoff":
        listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        listener.bind((host, port))
        listener.listen(backlog)
        port = listener.getsockname()[1]  # resolve port 0
        for index in range(workers):
            parent_end, child_end = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
            parent_channels.append(parent_end)
            worker_channels[index] = child_end

    broker = threading.Thread(
        target=run_broker, args=(inbound, outbounds, stop), name="bus-broker", daemon=True
    )
    broker.start()
    threads.append(broker)

    processes: list[Any] = []
    for index in range(workers):
        node_id = str(index)
        proc = ctx.Process(
            target=_worker_main,
            args=(
                node_id,
                host,
                port,
                dispatch,
                inbound,
                outbounds[node_id],
                worker_channels[index],
                options,
                log_level,
            ),
            name=f"chat-worker-{node_id}",
            daemon=False,
        )
        proc.start()
        processes.append(proc)

    # The children hold their own duplicates now; the parent's copies would
    # otherwise keep the channels open after a worker exits.
    for child_end in worker_channels:
        if child_end is not None:
            child_end.close()

    if dispatch == "handoff":
        assert listener is not None
        dispatcher = threading.Thread(
            target=_accept_and_distribute,
            args=(listener, parent_channels, stop),
            name="fd-dispatcher",
            daemon=True,
        )
        dispatcher.start()
        threads.append(dispatcher)

    log.info(
        "cluster up: %d workers on %s:%d via %s dispatch (pids %s)",
        workers,
        host,
        port,
        dispatch,
        ", ".join(str(p.pid) for p in processes),
    )

    try:
        for proc in processes:
            proc.join()
    except KeyboardInterrupt:
        log.info("shutting down cluster")
    finally:
        stop.set()
        for proc in processes:
            if proc.is_alive():
                proc.terminate()
        for proc in processes:
            proc.join(timeout=10)
        if listener is not None:
            listener.close()
        for parent_end in parent_channels:
            parent_end.close()
        for queue in (inbound, *outbounds.values()):
            queue.close()
        log.info("cluster stopped")
