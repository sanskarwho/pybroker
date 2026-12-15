"""Kill the broker at random moments under load, again and again, and check its promises.

The other crash tests kill it at steps someone thought of. This one kills it
wherever it happens to be, on the same data directory each time, so damage done in
one round would show up in a later one. Meanwhile producers publish to a queue, with
a delay, and to a topic; consumers ack, reject and abandon messages; and segments are
so small that compaction runs all the time.

Every publish carries a number, and the test writes down what the clients were told:

- ``OK`` for a publish: that message must be delivered, or still be on a queue at the end.
- ``OK`` for an ack: that message must never be delivered again.
- No reply: either is fine, and it counts for nothing.

Run more of it, or repeat a failure, with::

    PYBROKER_KILL_ROUNDS=50 PYBROKER_KILL_SEED=123 pytest tests/crash/test_random_kills.py
"""

from __future__ import annotations

import asyncio
import os
import random
from dataclasses import dataclass, field

import pytest
from broker_process import BrokerProcess, StartBroker, connect

from pybroker.client import Client, ConnectionLostError, Message, OutcomeUnknownError
from pybroker.protocol import JsonValue

pytestmark = [pytest.mark.crash, pytest.mark.slow]

ROUNDS = int(os.environ.get("PYBROKER_KILL_ROUNDS", "6"))
SEED = int(os.environ.get("PYBROKER_KILL_SEED", "0")) or random.SystemRandom().randrange(1, 10**9)
DRAIN_TIMEOUT = 60.0

QUEUES = ("direct", "group-a", "group-b", "direct.dlq", "group-a.dlq", "group-b.dlq")
Copy = tuple[str, JsonValue]  # the queue a message was published to, and its body


def copy_of(message: Message) -> Copy:
    """The same name for a message before and after it moved to its dead-letter queue."""
    return message.queue.removesuffix(".dlq"), message.body


@dataclass
class Told:
    """What the clients know for certain, over all rounds."""

    published: set[Copy] = field(default_factory=set)  # got an OK
    acked: set[Copy] = field(default_factory=set)  # the ack got an OK
    maybe_acked: set[Copy] = field(default_factory=set)  # an ack was sent, no reply
    came_back: set[Copy] = field(default_factory=set)  # delivered after an OK for its ack
    next_number: int = 0

    def number(self) -> int:
        self.next_number += 1
        return self.next_number


async def produce(client: Client, told: Told, rng: random.Random) -> None:
    while True:
        n = told.number()
        kind = rng.choice(("plain", "delayed", "topic"))
        if kind == "topic":
            if await client.publish_topic("news.today", n) == 2:
                told.published |= {("group-a", n), ("group-b", n)}
        else:
            await client.publish("direct", n, delay=rng.random() if kind == "delayed" else 0)
            told.published.add(("direct", n))


async def ack(message: Message, told: Told) -> None:
    copy = copy_of(message)
    try:
        if await message.ack():
            told.acked.add(copy)
    except OutcomeUnknownError:
        told.maybe_acked.add(copy)
        raise


async def consume(client: Client, queue: str, told: Told, rng: random.Random) -> None:
    async for message in await client.subscribe(queue, prefetch=rng.randint(1, 20)):
        if copy_of(message) in told.acked:
            told.came_back.add(copy_of(message))
        action = rng.random()
        if action < 0.8:
            await ack(message, told)
        elif action < 0.9:
            await message.nack(requeue=True)
        else:
            await message.nack(requeue=False)


async def one_round(broker: BrokerProcess, told: Told, rng: random.Random) -> None:
    """Put the broker under load, kill it at a random moment, let the clients notice."""
    clients = [await connect(broker) for _ in range(6)]
    await clients[0].bind("group-a", "news.*")
    await clients[0].bind("group-b", "#")
    work = [asyncio.create_task(produce(client, told, rng)) for client in clients[:3]]
    for client, queue in zip(clients[3:], QUEUES, strict=False):
        work.append(asyncio.create_task(consume(client, queue, told, rng)))
    await asyncio.sleep(rng.uniform(0.05, 1.5))
    await asyncio.to_thread(broker.kill)
    for result in await asyncio.gather(*work, return_exceptions=True):
        assert isinstance(result, ConnectionLostError), repr(result)
    for client in clients:
        await client.close()


async def drain(broker: BrokerProcess, told: Told) -> set[Copy]:
    """Ack everything left on every queue, and return what that was."""
    left: set[Copy] = set()

    async def empty(client: Client, queue: str) -> None:
        async for message in await client.subscribe(queue, prefetch=50):
            copy = copy_of(message)
            if copy in told.acked:
                told.came_back.add(copy)
            left.add(copy)
            await message.ack()

    async with await connect(broker) as client:
        readers = [asyncio.create_task(empty(client, queue)) for queue in QUEUES]
        async with asyncio.timeout(DRAIN_TIMEOUT):
            while (await client.stats())["pending_bytes"]:
                await asyncio.sleep(0.05)
        for reader in readers:
            assert not reader.done(), reader
            reader.cancel()
        await asyncio.gather(*readers, return_exceptions=True)
    return left


async def test_nothing_promised_is_broken(start_broker: StartBroker) -> None:
    print(f"PYBROKER_KILL_SEED={SEED}")  # shown by pytest if the test fails
    rng = random.Random(SEED)
    told = Told()
    options = ("--segment-bytes", "20000", "--compact-after", "2", "--retry-base", "0.05")
    for _ in range(ROUNDS):
        # A kill spares what the OS holds, so every policy must keep every promise.
        policy = rng.choice(("always", "batch", "never"))
        await one_round(start_broker("--fsync", policy, *options), told, rng)

    left = await drain(start_broker(*options), told)
    lost = told.published - told.acked - told.maybe_acked - left
    print(f"{len(told.published)} published, {len(told.acked)} acked, {len(left)} left")
    assert not lost, f"{len(lost)} messages with an OK are gone, for example {min(lost, key=str)}"
    assert not told.came_back, f"{len(told.came_back)} acked messages were delivered again"
    assert told.published and told.acked, "the load never got going, so nothing was tested"
