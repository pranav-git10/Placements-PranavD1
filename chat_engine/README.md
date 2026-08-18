# Real-Time Messaging Engine — asyncio, multi-process, zero dependencies

A modular TCP/IP networking library and the multi-room chat server built on top
of it. Written in pure Python against the standard library: **there is nothing
to `pip install`.** If you have Python 3.11+, you can run it.

```bash
python run_server.py                 # terminal 1
python run_client.py --name alice    # terminal 2
python run_client.py --name bob      # terminal 3
```

---

## What it does

- **Reusable network library** (`netlib/`) that knows nothing about chat —
  length-prefixed framing, a connection type that owns its own write queue, an
  accept loop, and graceful shutdown. The chat app is one consumer of it; the
  benchmark harness is another.
- **Asynchronous multi-client server** — one `asyncio` event loop handles every
  connection concurrently. No thread per client.
- **Real-time messaging** with rooms, private messages, live nickname changes
  and an active-user roster.
- **Multi-process mode** that spreads work across CPU cores, with measured
  evidence that it fixes tail latency the GIL would otherwise impose.
- **Backpressure and slow-client eviction**, so one stalled client cannot hold
  up the broadcast for everyone else.
- **74 unit + integration tests** and a load-generating benchmark harness.

## Client commands

| Command | Effect |
|---|---|
| *(any text)* | send to your current room |
| `/w <user> <msg>` | private message (alias `/msg`) |
| `/nick <name>` | change your display name |
| `/who` | list every connected user and their room |
| `/join <room>` | move to another room |
| `/help`, `/quit` | help, disconnect |

---

## Architecture

```
netlib/                     application-agnostic transport
  codec.py        4-byte big-endian length prefix + UTF-8 JSON payload
  connection.py   duplex message channel with a bounded outbox
  server.py       accept loop, connection registry, graceful drain
  client.py       the dialling side

chat/                       the application
  protocol.py     wire vocabulary, validation, command parsing
  hub.py          routing core: rooms, roster, fan-out, eviction
  server.py       per-connection state machine and dispatch
  client.py       interactive terminal client
  bus.py          cross-process replication
  cluster.py      multi-process launcher and FD dispatcher
```

~3,700 lines including tests.

### Framing

TCP is a byte stream with no message boundaries — a naive `read()` returns half
a message, or two glued together. Every frame is therefore a 4-byte big-endian
length followed by exactly that many bytes of JSON. The reader asks for the
header, learns the length, then asks for exactly that much payload.

A `MAX_FRAME_SIZE` cap is enforced **on the header, before allocating**.
Otherwise a hostile peer announcing a 4 GiB frame would make the server reserve
the buffer before a single byte of payload arrived.

### Backpressure: the central design decision

`Connection.send()` is **synchronous and non-blocking**. It drops the message
into a bounded queue and returns; a dedicated writer task drains that queue and
performs the actual `await drain()`.

This matters because a broadcast is a loop over every client in a room. If
`send` awaited the socket, one client on a slow link — or one that stopped
reading entirely — would stall the broadcast for *everybody*. Instead that
client's own queue fills, `SlowConsumer` is raised for it alone, and the hub
evicts it in the background while everyone else carries on.

This is deliberately visible under saturation. Driving 100 clients in a single
room at full tilt (`--pace 0`) produces a **92.7% delivery shortfall and mass
eviction** — the server shedding load on purpose rather than growing unbounded
queues until it dies. Tune with `--send-queue` and `--rate-limit`.

### Concurrency: why processes, not threads

Python's GIL means threads will not spread CPU work — message routing, JSON
encoding, socket writes — across cores. So the parallel mode uses **processes**,
each running its own event loop. Clients in one room then land on different
processes, so workers replicate messages and presence to each other over a
`multiprocessing` queue bus.

The bus is the one place threads are genuinely useful here: a background reader
thread blocks on `queue.get()` (which must never run on the event loop) and
hands each event back with `loop.call_soon_threadsafe` — the only asyncio API
that is safe to call from another thread.

### Getting connections into workers

Two dispatch strategies, both implemented:

**`handoff` (default, portable).** The parent owns the single listening socket,
accepts every connection, and passes the accepted file descriptor to a worker
over a Unix socketpair using `SCM_RIGHTS` (`socket.send_fds`). Round-robin, so
distribution is exact rather than left to the kernel.

**`reuseport`.** Every worker binds the same port with `SO_REUSEPORT` and the
kernel picks the recipient. No parent bottleneck — but the behaviour is
platform-dependent, and this is not a theoretical caveat:

> Measured, 200 connections to a 4-worker cluster on **macOS 26.6 / Apple M3**:
>
> | dispatch | node 0 | node 1 | node 2 | node 3 |
> |---|---|---|---|---|
> | `reuseport` | **200** | 0 | 0 | 0 |
> | `handoff` | **50** | **50** | **50** | **50** |
>
> Linux 3.9+ load-balances across `SO_REUSEPORT` listeners. macOS/BSD does not —
> one worker receives everything and the rest sit idle. `handoff` is the default
> precisely because it behaves identically on both.

---

## Measured results

Apple M3 (8 cores), macOS 26.6, Python 3.14.6, loopback. 120 clients spread over
4 rooms, 64-byte payloads. Each client sends at a fixed rate; because every
message fans out to ~29 room-mates, offered load is roughly 30× the send rate.

Latency is round-trip `ping`/`pong` measured **while the full load is running**.

| Offered load | 1 process — p95 / p99 | 4 processes — p95 / p99 | Loss |
|---:|---:|---:|---:|
| 53k msg/s | 0.60 / **16.9** ms | 0.51 / **4.1** ms | 0% |
| 102k msg/s | 0.84 / **13.9** ms | 0.34 / **3.9** ms | 0% |
| 171k msg/s | 1.73 / **33.0** ms | 1.25 / **5.8** ms | 0% |
| 194k msg/s | 1.00 / **191.2** ms | 1.78 / **11.7** ms | 0% |

Idle latency for reference: p50 0.30 ms, p99 0.46 ms.

**What this shows.** Both configurations sustain the offered throughput with zero
message loss up to ~200k deliveries/second. Throughput is *not* where they
differ — the load is paced, and both keep up. The difference is the **tail**. As
load rises, the single event loop spends longer stretches busy fanning out, and
a probe that arrives mid-fan-out waits: p99 degrades 17 ms → 191 ms, a 11×
collapse. Spreading the same work across 4 processes holds p99 at 11.7 ms — a
**16× better tail at the top of the range** — because no single loop is ever
saturated.

The mean hides all of this (it stays near 1–3 ms throughout). That is the point
of measuring percentiles: the average says the server is fine while one user in
a hundred waits a fifth of a second.

### Reproduce

```bash
python run_server.py --rate-limit 0 --send-queue 2048                    # 1 process
python run_server.py --rate-limit 0 --send-queue 2048 --workers 4        # 4 processes
python bench.py --clients 120 --messages 140 --rooms 4 --pace 70
```

`--pace 0` removes throttling entirely and drives the server to saturation,
where the eviction policy takes over.

---

## Testing

```bash
python -m unittest discover -s tests -v   # 74 tests, ~2s
python tests/test_cluster.py              # multi-process, spawns real processes
```

- `test_codec.py` — framing: back-to-back frames, truncation, EOF, oversize guard
- `test_protocol.py` — name/message validation and command parsing
- `test_hub.py` — routing, rename, room moves, **slow-consumer eviction**, and
  cross-node replication using two hubs standing in for two workers
- `test_integration.py` — real sockets: handshake, broadcast, room isolation, DM
  privacy, rename, rate limiting, 50 concurrent clients, abrupt disconnects
- `test_cluster.py` — spawns a 4-worker cluster and proves a broadcast and a DM
  genuinely cross a process boundary

Two bugs found this way, both fixed:
- an evicted client's handler kept calling `send()` on its closed connection,
  escaping as an unhandled traceback instead of an ordinary disconnect;
- `SO_REUSEPORT` silently failing to distribute on macOS, which is what motivated
  the `handoff` dispatcher.

---

## Server options

```
--host / --port            bind address (default 127.0.0.1:8765)
--workers N                run N processes (default 1)
--dispatch handoff|reuseport   how workers receive connections
--rate-limit R             messages/sec per client, token bucket (0 disables)
--send-queue N             per-client outbound depth before eviction
--max-connections N        reject beyond this many
--log-level                DEBUG | INFO | WARNING | ERROR
```

Other hardening: 30-second handshake timeout, 15-minute idle timeout, reserved
nicknames, automatic `-2` suffixing on name collisions, `TCP_NODELAY` (chat is
latency-sensitive and Nagle would hold small messages back), and graceful
shutdown on SIGINT/SIGTERM that drains queued messages before closing sockets.

---

## Protocol

Client → server: `hello`, `say`, `dm`, `nick`, `join`, `who`, `ping`, `stats`, `quit`
Server → client: `welcome`, `say`, `dm`, `system`, `who`, `error`, `pong`, `stats`

Every message is a JSON object with a `type` field. Unknown types get a
structured `error` back rather than closing the connection.

---

## Resume bullets

> **Real-Time Python Messaging Engine — asyncio, multiprocessing, zero dependencies**
>
> - Built a modular TCP/IP network library encapsulating core networking logic
>   for reusable server-client communication: length-prefixed binary framing,
>   bounded-queue connections, and graceful shutdown, in pure standard-library
>   Python with no third-party dependencies.
> - Implemented an asynchronous multi-room chat server on a single `asyncio`
>   event loop, sustaining **200,000 message deliveries/second with zero loss**
>   across 120 concurrent clients.
> - Scaled past the GIL with a multi-process architecture — parent-side
>   `SCM_RIGHTS` file-descriptor handoff for exact round-robin distribution, plus
>   a queue-based inter-process bus for cross-node message and presence
>   replication — **cutting p99 latency under load from 191 ms to 11.7 ms (16×)**.
> - Designed per-client backpressure with bounded outbound queues and automatic
>   slow-consumer eviction, preventing a single stalled client from stalling
>   broadcast fan-out to all others.
> - Implemented client-side features including private messaging, live user
>   renaming, room switching, and active client listing; validated with 74 unit
>   and integration tests plus a custom load-generating benchmark harness.

Shorter, if space is tight:

> - Built a reusable async TCP/IP library and multi-room chat server in pure
>   standard-library Python (`asyncio`), sustaining 200k message deliveries/sec
>   across 120 clients with zero loss.
> - Scaled across CPU cores with `SCM_RIGHTS` FD handoff and a multiprocessing
>   message bus, cutting p99 latency under load 191 ms → 11.7 ms.
> - Designed bounded-queue backpressure with slow-consumer eviction; 74 tests and
>   a custom benchmark harness.
