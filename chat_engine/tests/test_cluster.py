"""Multi-process smoke test: does a message actually cross a process boundary?

This is the claim that multi-process mode has to earn. Clients connecting to the
same SO_REUSEPORT port are spread across workers by the kernel, so if the bus is
broken, two users in the same room will simply not see each other.

Spawning processes is slow, so this is kept out of the unit suite and run
directly::

    python tests/test_cluster.py
"""

from __future__ import annotations

import asyncio
import os
import signal
import socket
import subprocess
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import netlib

WORKERS = 4
CLIENTS = 12
ROOM = "crossnode"
DISPATCH = os.environ.get("CHAT_DISPATCH", "handoff")


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


async def wait_for_port(port: int, timeout: float = 15.0) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            _, writer = await asyncio.open_connection("127.0.0.1", port)
            writer.close()
            return True
        except OSError:
            await asyncio.sleep(0.1)
    return False


async def run_checks(port: int) -> int:
    if not await wait_for_port(port):
        print("FAIL: cluster never came up", file=sys.stderr)
        return 1

    conns = []
    nodes = {}
    for index in range(CLIENTS):
        conn = await netlib.connect("127.0.0.1", port)
        conn.send({"type": "hello", "name": f"user{index:02d}", "room": ROOM})
        while True:
            message = await asyncio.wait_for(conn.recv(), timeout=10)
            if message["type"] == "welcome":
                nodes[f"user{index:02d}"] = message["node"]
                break
        conns.append(conn)

    failures = 0
    distinct = sorted(set(nodes.values()))
    print(f"  {CLIENTS} clients landed on node(s): {', '.join(distinct)}", flush=True)
    if len(distinct) < 2:
        if DISPATCH == "reuseport" and sys.platform != "linux":
            # Known and expected: SO_REUSEPORT only load-balances on Linux.
            print(
                f"  SKIP: SO_REUSEPORT does not load-balance on {sys.platform}; "
                "all connections went to one worker. Use --dispatch handoff here."
            )
        else:
            # Handoff dispatch is round-robin, so one node means the dispatcher
            # is broken and nothing below would actually exercise the bus.
            print(
                "  FAIL: all clients landed on one worker — the cross-node path "
                "was never exercised",
                file=sys.stderr,
            )
            failures += 1

    # Let presence replication settle across the bus.
    await asyncio.sleep(1.0)

    # 1. roster convergence: every node should know about every user
    conns[0].send({"type": "who"})
    roster = None
    async with asyncio.timeout(10):
        while True:
            message = await conns[0].recv()
            if message["type"] == "who":
                roster = message
                break
    listed = {entry["name"] for entry in roster["users"]}
    expected = set(nodes)
    if not expected.issubset(listed):
        print(f"  FAIL: /who missing {sorted(expected - listed)}", file=sys.stderr)
        failures += 1
    else:
        print(f"  ok: /who sees all {roster['count']} users from every node")

    # 2. broadcast crosses processes
    for conn in conns[1:]:
        while True:  # drain queued join notices
            try:
                await asyncio.wait_for(conn.recv(), timeout=0.2)
            except asyncio.TimeoutError:
                break

    conns[0].send({"type": "say", "text": "hello across processes"})
    received = 0
    for conn in conns[1:]:
        try:
            async with asyncio.timeout(10):
                while True:
                    message = await conn.recv()
                    if message["type"] == "say":
                        assert message["text"] == "hello across processes"
                        received += 1
                        break
        except (asyncio.TimeoutError, TimeoutError):
            pass
    if received != CLIENTS - 1:
        print(
            f"  FAIL: broadcast reached {received}/{CLIENTS - 1} clients", file=sys.stderr
        )
        failures += 1
    else:
        print(f"  ok: broadcast reached all {received} other clients across workers")

    # 3. DM crosses processes — pick a target on a different node if possible
    origin_node = nodes["user00"]
    target = next(
        (name for name, node in nodes.items() if node != origin_node), "user01"
    )
    target_index = int(target[4:])
    conns[0].send({"type": "dm", "to": target, "text": "private across processes"})
    try:
        async with asyncio.timeout(10):
            while True:
                message = await conns[target_index].recv()
                if message["type"] == "dm":
                    assert message["text"] == "private across processes"
                    break
        print(f"  ok: DM from user00 (node {origin_node}) reached {target} "
              f"(node {nodes[target]})")
    except (asyncio.TimeoutError, TimeoutError):
        print(f"  FAIL: DM to {target} was never delivered", file=sys.stderr)
        failures += 1

    for conn in conns:
        await conn.aclose()
    return failures


def main() -> int:
    port = free_port()
    root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    # Launched as a subprocess rather than a multiprocessing.Process: the
    # cluster spawns its own workers, and nesting spawn inside spawn deadlocks.
    proc = subprocess.Popen(
        [
            sys.executable,
            "-u",
            os.path.join(root, "run_server.py"),
            "--host", "127.0.0.1",
            "--port", str(port),
            "--workers", str(WORKERS),
            "--dispatch", DISPATCH,
            "--rate-limit", "0",
            "--log-level", "WARNING",
        ],
        cwd=root,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        start_new_session=True,  # own process group, so we can kill every worker
    )
    print(f"cluster: {WORKERS} workers on port {port}", flush=True)
    try:
        failures = asyncio.run(run_checks(port))
    finally:
        try:
            os.killpg(os.getpgid(proc.pid), signal.SIGTERM)
        except (ProcessLookupError, PermissionError):
            proc.terminate()
        try:
            proc.wait(timeout=15)
        except subprocess.TimeoutExpired:
            os.killpg(os.getpgid(proc.pid), signal.SIGKILL)

    if failures:
        print(f"\n{failures} check(s) FAILED", flush=True)
        return 1
    print("\nall cross-process checks passed", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
