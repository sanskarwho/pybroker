# PyBroker

[![CI](https://github.com/sanskarwho/pybroker/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/sanskarwho/pybroker/actions/workflows/ci.yml)
![Python 3.11+](https://img.shields.io/badge/python-3.11%2B-blue)
[![License: MIT](https://img.shields.io/badge/license-MIT-green)](LICENSE)

A durable message broker written from scratch in pure Python, with no runtime dependencies.
Producers publish messages to named queues, and consumers receive and acknowledge them. With the
default settings, a confirmed message is on disk before the producer hears "OK", so it survives a crash.

- **Fast with safe defaults:** 11,301 messages/s with 100 producers, every message fsynced before it is confirmed.
- **Tested by breaking it:** no confirmed message was lost across 60 random kills and 40 forced failovers.
- **Documented decisions:** [17 short records](docs/decisions/) explain each design choice and its trade-offs.

> **Status: complete.** Every feature below is built and tested. It is a learning project, not a replacement
> for RabbitMQ: failover is manual, and everything is held in memory as well as on disk.

## Why this exists

Systems like RabbitMQ, SQS and Kafka sit between the parts of an application so that a slow or
broken part does not drag down the rest. This project rebuilds the core of that idea from
scratch, to understand the hard parts: handling many connections, surviving crashes, and
delivering messages reliably.

## Architecture

```mermaid
flowchart LR
    P[Producers] --> S[Network server]
    subgraph Broker
        S --> R[Router]
        R --> Q[Queues]
        Q <--> W[(Write-ahead log)]
        Q --> D[Dispatcher]
    end
    D -->|deliver| C[Consumers]
    C -.->|ack| D
```

A message's trip: a producer sends it, the server reads it, the router picks a queue, the queue
saves it to the log and holds it, the dispatcher delivers it, and the consumer's ack removes it.
Details and crash behaviour are in [docs/architecture.md](docs/architecture.md).

## Features

Core
- [x] Length-prefixed wire protocol
- [x] Asyncio server handling many clients
- [x] Router with direct routing
- [x] In-memory named queues
- [x] Acks, nacks and redelivery
- [x] Python client library

Reliability
- [x] Write-ahead log with checksums and crash recovery
- [x] Log compaction
- [x] Ack timeouts, retries with backoff, dead-letter queue
- [x] Prefetch limits and backpressure
- [x] Delayed messages

Extras
- [x] Topic routing and consumer groups
- [x] Stats endpoint
- [x] TLS and token authentication
- [x] Replication to followers, with manual failover
- [x] Tests that kill the broker at chosen and at random moments
- [x] Benchmarks

## Quickstart

The client library ([details](docs/architecture.md#client-library)):

```python
from pybroker.client import Client

client = await Client.connect("127.0.0.1", 5555)
async with client:
    await client.publish("emails", {"to": "asha"})

    subscription = await client.subscribe("emails", prefetch=10)
    async for message in subscription:
        send_email(message.body)  # must be safe to do twice
        await message.ack()
```

> **Consumers must be idempotent.** Delivery is at-least-once: after a crash, a disconnect or a
> lost ack, the same message is delivered again, and handling it twice must do no harm.

Run the broker:

```
pybroker serve --port 5555 --data-dir data       # --fsync always (default) | batch | never
```

A message that fails (a `nack()`, no ack within 30 s, or a lost consumer) is retried with growing
delays. After 5 attempts it moves to the dead-letter queue, which you read like any other:
`client.subscribe("emails.dlq")` ([ADR 0011](docs/decisions/0011-retries-and-dead-letters.md)).

To let any number of applications react to an event, publish it to a topic. Each queue bound to a
matching pattern gets a copy, and the consumers of one queue share its messages
([ADR 0014](docs/decisions/0014-topics-and-consumer-groups.md)):

```python
await client.bind("billing", "orders.*")  # * is one word, # is any number of words
await client.bind("audit", "#")
copies = await client.publish_topic("orders.created", {"order": 17})  # 2
```

To deliver a message later, publish it with a delay in seconds. It survives restarts, and the
time spent down counts ([ADR 0013](docs/decisions/0013-delayed-messages.md)):

```python
await client.publish("reminders", {"to": "asha"}, delay=600)
```

When consumers fall too far behind, `publish()` raises `QueueFullError` instead of letting the
broker run out of memory. Nothing was stored, so wait and try again
([ADR 0012](docs/decisions/0012-refuse-publishes-when-full.md)).

To use it over a network, turn on TLS and a shared token
([ADR 0016](docs/decisions/0016-tls-and-a-shared-token.md)):

```
python -c "import secrets; print(secrets.token_urlsafe(32))" > token
pybroker serve --host 0.0.0.0 --tls-cert cert.pem --tls-key key.pem --auth-token-file token
```

```python
tls = ssl.create_default_context(cafile="cert.pem")
client = await Client.connect("broker.example", 5555, token=token, tls=tls)
```

To survive the loss of a whole machine, keep a copy on another one. An `OK` then means that the message is on both
disks ([ADR 0017](docs/decisions/0017-replication.md)):

```
pybroker serve --port 5555 --data-dir a --replicas 1          # the primary
pybroker serve --data-dir b --follow 127.0.0.1:5555           # the follower
pybroker serve --port 5555 --data-dir b                       # later: take over from the primary
```

See what it is doing, with rates per second ([ADR 0015](docs/decisions/0015-stats-command.md)):

```
pybroker stats --watch 2       # or --json
```

## Performance

On one laptop (Intel i5-12450H, SSD, Windows 11, Python 3.12), with bodies of about 230 bytes, median of 5 runs:

| fsync policy | 1 producer | 10 producers | 100 producers |
|---|---|---|---|
| `always` (default) | 598 msg/s | 5,864 msg/s | 11,301 msg/s |
| `batch` | 933 msg/s | 6,873 msg/s | 11,675 msg/s |
| `never` | 2,906 msg/s | 7,160 msg/s | 11,782 msg/s |
| `always` and 1 replica | 509 msg/s | 3,508 msg/s | 9,745 msg/s |

One producer waits for an fsync per message. Many producers share each fsync (group commit), so under load
the safe default is almost as fast as no fsync at all. Latencies, consumers, recovery times and the limits of these
numbers are in [benchmarks/README.md](benchmarks/README.md).

## Durability

An `OK` for a publish means the message is in the write-ahead log and fsynced, so it survives a
crash and a restart ([ADR 0009](docs/decisions/0009-write-ahead-log.md)). If the log is damaged
anywhere but its last record, the broker refuses to start rather than guess.

## Project layout

```
src/pybroker/    the broker and client library
tests/           unit and integration tests
tests/crash/     tests that kill the broker mid-run (pytest -m crash)
benchmarks/      scripts behind the numbers in this README
docs/            architecture, protocol and design decisions
```

## Development

```
python -m venv .venv
source .venv/bin/activate          # Windows: .venv\Scripts\activate
pip install -e ".[dev]"
pytest
```

## Documentation

- [Architecture and failure behaviour](docs/architecture.md)
- [Wire protocol](docs/protocol.md)
- [Design decisions](docs/decisions/)
