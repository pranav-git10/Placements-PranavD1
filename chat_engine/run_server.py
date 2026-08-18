#!/usr/bin/env python3
"""Start the chat server.

    python run_server.py                          # single process
    python run_server.py --workers 4              # SO_REUSEPORT, 4 processes
    python run_server.py --host 0.0.0.0 --port 9000
    python run_server.py --rate-limit 0           # no throttle (benchmarking)
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import os
import signal
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from chat.cluster import DISPATCH_MODES, run_cluster
from chat.server import ChatServer

log = logging.getLogger("chat")


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Real-time asynchronous chat server (standard library only)."
    )
    parser.add_argument("--host", default="127.0.0.1", help="bind address")
    parser.add_argument("--port", type=int, default=8765, help="bind port")
    parser.add_argument(
        "--workers",
        type=int,
        default=1,
        help="number of server processes sharing the port via SO_REUSEPORT",
    )
    parser.add_argument(
        "--dispatch",
        default="handoff",
        choices=list(DISPATCH_MODES),
        help=(
            "how workers receive connections. 'handoff': the parent accepts and "
            "passes file descriptors round-robin (portable, works on macOS). "
            "'reuseport': every worker binds the port and the kernel decides "
            "(Linux only — macOS/BSD sends everything to one worker)"
        ),
    )
    parser.add_argument(
        "--rate-limit",
        type=float,
        default=50.0,
        dest="message_rate",
        help="messages per second per client (0 disables)",
    )
    parser.add_argument(
        "--send-queue",
        type=int,
        default=256,
        dest="send_queue_size",
        help="per-client outbound queue depth before eviction",
    )
    parser.add_argument(
        "--max-connections",
        type=int,
        default=10_000,
        dest="connection_limit",
        help="reject new connections beyond this many",
    )
    parser.add_argument(
        "--log-level",
        default="INFO",
        choices=["DEBUG", "INFO", "WARNING", "ERROR"],
    )
    return parser.parse_args(argv)


async def _run_single(args: argparse.Namespace) -> None:
    server = ChatServer(
        args.host,
        args.port,
        message_rate=args.message_rate,
        send_queue_size=args.send_queue_size,
        connection_limit=args.connection_limit,
    )

    loop = asyncio.get_running_loop()
    shutdown = asyncio.Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, shutdown.set)
        except (NotImplementedError, ValueError):
            pass  # Windows

    await server.start()
    log.info("chat server ready on %s:%d (pid %d)", args.host, args.port, os.getpid())
    log.info("connect with: python run_client.py --name alice")

    serve = asyncio.create_task(server.transport.serve_forever())
    await shutdown.wait()
    log.info("shutting down: %s", server.stats())
    serve.cancel()
    await server.stop()


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    level = getattr(logging, args.log_level)
    logging.basicConfig(
        level=level,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
        datefmt="%H:%M:%S",
    )

    if args.workers > 1:
        run_cluster(
            args.host,
            args.port,
            args.workers,
            dispatch=args.dispatch,
            log_level=level,
            message_rate=args.message_rate,
            send_queue_size=args.send_queue_size,
            connection_limit=args.connection_limit,
        )
        return 0

    try:
        asyncio.run(_run_single(args))
    except KeyboardInterrupt:
        pass
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
