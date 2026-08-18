#!/usr/bin/env python3
"""Load generator and latency profiler for the chat server.

Start a server with throttling off, then point this at it::

    python run_server.py --rate-limit 0                     # 1 process
    python run_server.py --rate-limit 0 --workers 4         # 4 processes
    python bench.py --clients 200 --messages 50 --rooms 4

What gets measured
------------------

*Fan-out throughput* — the number the server actually has to sustain. Each
``say`` from one client is delivered to every other client in the room, so N
clients in one room turn M sent messages into ``M x (N-1)`` deliveries. Ingress
rate flatters the server; egress rate is the real load.

*Latency, idle and under load* — round-trip time of a ``ping``/``pong`` probe.
Measured once on a quiet server and again while the full load is running. The
gap between the two is where queueing shows up, and p99 is where it shows up
first — the mean will happily hide a stalled event loop.

Runs entirely on the standard library; no dependencies to install.
"""

from __future__ import annotations

import argparse
import asyncio
import os
import statistics
import sys
import time
from dataclasses import dataclass, field

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import netlib
from netlib import Connection


# --------------------------------------------------------------------- #
# statistics helpers
# --------------------------------------------------------------------- #


def percentile(values: list[float], fraction: float) -> float:
    """Nearest-rank percentile. Clearer than interpolation for tail latency."""
    if not values:
        return float("nan")
    ordered = sorted(values)
    index = min(len(ordered) - 1, max(0, round(fraction * len(ordered) + 0.5) - 1))
    return ordered[index]


@dataclass
class Latency:
    samples: list[float] = field(default_factory=list)

    def add(self, seconds: float) -> None:
        self.samples.append(seconds * 1000.0)  # store as milliseconds

    def summary(self) -> dict[str, float]:
        if not self.samples:
            return {}
        return {
            "n": len(self.samples),
            "mean": statistics.fmean(self.samples),
            "p50": percentile(self.samples, 0.50),
            "p95": percentile(self.samples, 0.95),
            "p99": percentile(self.samples, 0.99),
            "max": max(self.samples),
        }


# --------------------------------------------------------------------- #
# load client
# --------------------------------------------------------------------- #


class BenchClient:
    """A scripted client: counts inbound messages and answers its own pings."""

    def __init__(self, index: int, room: str, name: str | None = None) -> None:
        self.index = index
        self.name = name or f"bench{index:05d}"
        self.room = room
        self.conn: Connection | None = None
        self.received = 0
        self.errors = 0
        self.last_received_at = 0.0
        self._welcome = asyncio.Event()
        self._pending: dict[str, asyncio.Future[float]] = {}
        self._stats: asyncio.Future[dict] | None = None
        self._reader_task: asyncio.Task[None] | None = None
        self._ping_counter = 0

    async def connect(self, host: str, port: int) -> None:
        self.conn = await netlib.connect(host, port, send_queue_size=1024)
        self.conn.send({"type": "hello", "name": self.name, "room": self.room})
        self._reader_task = asyncio.create_task(self._read_loop(), name=f"bench-{self.index}")
        await asyncio.wait_for(self._welcome.wait(), timeout=30.0)

    async def _read_loop(self) -> None:
        assert self.conn is not None
        try:
            async for message in self.conn:
                kind = message.get("type")
                if kind == "say" or kind == "dm":
                    self.received += 1
                    self.last_received_at = time.perf_counter()
                elif kind == "pong":
                    future = self._pending.pop(str(message.get("token")), None)
                    if future is not None and not future.done():
                        future.set_result(time.perf_counter())
                elif kind == "welcome":
                    self.name = message.get("name", self.name)
                    self._welcome.set()
                elif kind == "stats":
                    if self._stats is not None and not self._stats.done():
                        self._stats.set_result(message)
                elif kind == "error":
                    self.errors += 1
        except (asyncio.IncompleteReadError, ConnectionResetError, BrokenPipeError):
            pass
        finally:
            self._welcome.set()  # unblock connect() even on failure

    async def ping(self, timeout: float = 10.0) -> float | None:
        """Round-trip time in seconds, or ``None`` on timeout."""
        assert self.conn is not None
        self._ping_counter += 1
        token = f"{self.index}-{self._ping_counter}"
        loop = asyncio.get_running_loop()
        future: asyncio.Future[float] = loop.create_future()
        self._pending[token] = future
        sent_at = time.perf_counter()
        try:
            self.conn.send({"type": "ping", "token": token})
            arrived = await asyncio.wait_for(future, timeout=timeout)
            return arrived - sent_at
        except (asyncio.TimeoutError, netlib.SlowConsumer, netlib.ConnectionClosed):
            self._pending.pop(token, None)
            return None

    async def fetch_stats(self, timeout: float = 10.0) -> dict | None:
        """Ask the server for its own counters (evictions, connections, ...)."""
        assert self.conn is not None
        loop = asyncio.get_running_loop()
        self._stats = loop.create_future()
        try:
            self.conn.send({"type": "stats"})
            return await asyncio.wait_for(self._stats, timeout=timeout)
        except (asyncio.TimeoutError, netlib.SlowConsumer, netlib.ConnectionClosed):
            return None

    async def blast(self, count: int, pace: float, payload: str) -> int:
        """Send ``count`` room messages. ``pace`` is msgs/sec (0 = as fast as possible)."""
        assert self.conn is not None
        interval = 1.0 / pace if pace > 0 else 0.0
        sent = 0
        for _ in range(count):
            try:
                self.conn.send({"type": "say", "text": payload})
                sent += 1
            except netlib.SlowConsumer:
                await asyncio.sleep(0.005)  # local outbox full: let the writer catch up
                continue
            except netlib.ConnectionClosed:
                break
            if interval:
                await asyncio.sleep(interval)
            elif sent % 32 == 0:
                await asyncio.sleep(0)  # yield so the reader task can drain
        return sent

    async def close(self) -> None:
        if self._reader_task is not None:
            self._reader_task.cancel()
        if self.conn is not None:
            await self.conn.aclose()


# --------------------------------------------------------------------- #
# phases
# --------------------------------------------------------------------- #


async def connect_all(
    clients: list[BenchClient], host: str, port: int, batch: int
) -> list[BenchClient]:
    """Connect in batches so we do not overrun the accept backlog."""
    live: list[BenchClient] = []
    for start in range(0, len(clients), batch):
        chunk = clients[start : start + batch]
        results = await asyncio.gather(
            *(c.connect(host, port) for c in chunk), return_exceptions=True
        )
        for client, outcome in zip(chunk, results):
            if isinstance(outcome, BaseException):
                print(f"  ! {client.name} failed to connect: {outcome}", file=sys.stderr)
            else:
                live.append(client)
        print(f"  connected {len(live)}/{len(clients)}", end="\r", flush=True)
    print(" " * 40, end="\r")
    return live


async def measure_latency(
    probes: list[BenchClient], rounds: int, gap: float = 0.01
) -> Latency:
    latency = Latency()
    for _ in range(rounds):
        results = await asyncio.gather(*(p.ping() for p in probes))
        for rtt in results:
            if rtt is not None:
                latency.add(rtt)
        await asyncio.sleep(gap)
    return latency


async def measure_latency_until(probes: list[BenchClient], stop: asyncio.Event) -> Latency:
    """Ping continuously until ``stop`` is set — used during the load phase."""
    latency = Latency()
    while not stop.is_set():
        results = await asyncio.gather(*(p.ping() for p in probes))
        for rtt in results:
            if rtt is not None:
                latency.add(rtt)
        await asyncio.sleep(0.01)
    return latency


async def wait_for_quiescence(
    clients: list[BenchClient], idle_for: float = 1.0, timeout: float = 120.0
) -> float:
    """Block until no client has received anything for ``idle_for`` seconds.

    Returns the timestamp of the final delivery, which is the honest end of the
    run: the server is still fanning out long after the last ``say`` was sent.
    """
    deadline = time.perf_counter() + timeout
    while time.perf_counter() < deadline:
        last = max((c.last_received_at for c in clients), default=0.0)
        if last and (time.perf_counter() - last) >= idle_for:
            return last
        await asyncio.sleep(0.1)
    return max((c.last_received_at for c in clients), default=time.perf_counter())


# --------------------------------------------------------------------- #
# report
# --------------------------------------------------------------------- #


def print_latency(title: str, latency: Latency) -> None:
    summary = latency.summary()
    if not summary:
        print(f"  {title:<22} no samples")
        return
    print(
        f"  {title:<22} n={int(summary['n']):<6} "
        f"mean {summary['mean']:6.2f} ms   "
        f"p50 {summary['p50']:6.2f}   "
        f"p95 {summary['p95']:6.2f}   "
        f"p99 {summary['p99']:6.2f}   "
        f"max {summary['max']:7.2f}"
    )


def rule(title: str = "") -> None:
    print(f"\n{title}\n" + "-" * 72 if title else "-" * 72)


async def run_benchmark(args: argparse.Namespace) -> int:
    payload = "x" * args.size
    clients = [BenchClient(i, f"bench{i % args.rooms}") for i in range(args.clients)]

    # An observer sits alone in its own room, so it receives none of the fan-out.
    # It exists to ask the server for its counters at the end of the run.
    observer = BenchClient(-1, "observer", name="observer")
    try:
        await observer.connect(args.host, args.port)
    except Exception as exc:
        print(f"  ! observer failed to connect: {exc}", file=sys.stderr)

    rule(f"connecting {args.clients} clients to {args.host}:{args.port}")
    connect_started = time.perf_counter()
    live = await connect_all(clients, args.host, args.port, args.connect_batch)
    connect_elapsed = time.perf_counter() - connect_started
    if not live:
        print("no clients connected — is the server running?", file=sys.stderr)
        return 1
    print(
        f"  {len(live)} connected in {connect_elapsed:.2f}s "
        f"({len(live) / connect_elapsed:,.0f} conn/s)"
    )

    per_room = max(1, len(live) // args.rooms)
    probes = live[: min(args.probes, len(live))]

    # ---- idle latency -------------------------------------------------- #
    rule("phase 1: latency on an idle server")
    idle_latency = await measure_latency(probes, args.probe_rounds)
    print_latency("idle ping RTT", idle_latency)

    # ---- throughput ---------------------------------------------------- #
    rule(f"phase 2: {args.messages} messages/client across {args.rooms} room(s)")
    for client in live:
        client.received = 0
        client.last_received_at = 0.0

    stop_probing = asyncio.Event()
    probe_task = asyncio.create_task(measure_latency_until(probes, stop_probing))

    send_started = time.perf_counter()
    sent_counts = await asyncio.gather(
        *(c.blast(args.messages, args.pace, payload) for c in live)
    )
    send_finished = time.perf_counter()

    last_delivery = await wait_for_quiescence(live, idle_for=args.quiesce)
    stop_probing.set()
    load_latency = await probe_task

    total_sent = sum(sent_counts)
    total_received = sum(c.received for c in live)
    total_errors = sum(c.errors for c in live)
    expected = total_sent * (per_room - 1)

    send_elapsed = max(send_finished - send_started, 1e-9)
    fanout_elapsed = max(last_delivery - send_started, 1e-9)

    rule("results")
    print(f"  clients                {len(live)} across {args.rooms} room(s)"
          f" (~{per_room}/room)")
    print(f"  payload                {args.size} bytes")
    print(f"  messages sent          {total_sent:,}")
    print(f"  deliveries received    {total_received:,}")
    shortfall = 0.0
    if expected > 0:
        shortfall = 100.0 * (1.0 - min(total_received / expected, 1.0))
        print(f"  deliveries expected    {expected:,}  (shortfall {shortfall:.2f}%)")
    if total_errors:
        print(f"  protocol errors        {total_errors:,}")

    server_stats = await observer.fetch_stats() if observer.conn else None
    if server_stats:
        print(
            f"  server evictions       {server_stats.get('evictions', 0):,}"
            f"   (node {server_stats.get('node')}, "
            f"{server_stats.get('local_users')} users on this worker)"
        )
        if server_stats.get("evictions"):
            print(
                "    note: clients whose outbound queue overflowed were dropped on\n"
                "    purpose — that is the backpressure policy, not a crash. Lower\n"
                "    --pace, raise the server's --send-queue, or spread over more\n"
                "    --rooms to run below saturation."
            )
    elif shortfall > 5.0:
        print("    note: high shortfall usually means slow-consumer eviction kicked in.")
    print()
    print(f"  send window            {send_elapsed:.2f} s")
    print(f"  fan-out window         {fanout_elapsed:.2f} s")
    print(f"  ingress rate           {total_sent / send_elapsed:,.0f} msg/s")
    print(f"  egress (fan-out) rate  {total_received / fanout_elapsed:,.0f} msg/s")
    print()
    print_latency("idle ping RTT", idle_latency)
    print_latency("under-load ping RTT", load_latency)

    rule("teardown")
    await asyncio.gather(
        *(c.close() for c in [*live, observer]), return_exceptions=True
    )
    print(f"  closed {len(live)} connections\n")
    return 0


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Benchmark the chat server: fan-out throughput and tail latency."
    )
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8765)
    parser.add_argument("--clients", type=int, default=100, help="concurrent connections")
    parser.add_argument("--messages", type=int, default=20, help="messages per client")
    parser.add_argument("--rooms", type=int, default=4, help="spread clients over N rooms")
    parser.add_argument("--size", type=int, default=64, help="payload size in bytes")
    parser.add_argument(
        "--pace",
        type=float,
        default=10.0,
        help=(
            "msgs/sec per client (0 = unthrottled). The default models chatty but "
            "realistic users; 0 drives the server to saturation, where the "
            "slow-consumer policy starts evicting clients on purpose."
        ),
    )
    parser.add_argument("--probes", type=int, default=5, help="clients used for latency")
    parser.add_argument("--probe-rounds", type=int, default=40, help="idle ping rounds")
    parser.add_argument(
        "--connect-batch", type=int, default=50, help="connections opened per batch"
    )
    parser.add_argument(
        "--quiesce",
        type=float,
        default=1.0,
        help="seconds of silence that marks the end of fan-out",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    if args.rooms < 1:
        print("--rooms must be >= 1", file=sys.stderr)
        return 2
    try:
        return asyncio.run(run_benchmark(args))
    except KeyboardInterrupt:
        print("\ninterrupted")
        return 130


if __name__ == "__main__":
    raise SystemExit(main())
