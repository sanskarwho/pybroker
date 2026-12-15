"""A producer faster than its consumer, over real connections and a real log."""

from __future__ import annotations

import asyncio
from dataclasses import replace

import pytest
from helpers import TIMEOUT

from pybroker.broker import Broker
from pybroker.client import Client, QueueFullError
from pybroker.config import BrokerConfig
from pybroker.server import Server
from pybroker.storage import WriteAheadLog

LIMIT = 20
TOTAL = 200


async def test_a_fast_producer_cannot_outgrow_the_limit(
    config: BrokerConfig, log: WriteAheadLog
) -> None:
    config = replace(config, max_queue_messages=LIMIT)
    broker = Broker(config, log)
    server = Server(config, broker)
    await server.start()
    producer = await Client.connect("127.0.0.1", server.port)
    consumer = await Client.connect("127.0.0.1", server.port)
    refusals = 0
    most_held = 0
    received: list[object] = []

    async def produce() -> None:
        nonlocal refusals, most_held
        for n in range(TOTAL):
            while True:
                try:
                    await producer.publish("q", n)
                    break
                except QueueFullError:
                    refusals += 1
                    await asyncio.sleep(0.01)
            most_held = max(most_held, len(broker.dispatcher.queue("q") or ()))

    async def consume() -> None:
        await asyncio.sleep(0.5)  # late, so the queue is sure to fill up first
        async for message in await consumer.subscribe("q", prefetch=5):
            received.append(message.body)
            await message.ack()
            if len(received) == TOTAL:
                return

    async with asyncio.timeout(TIMEOUT * 6):
        await asyncio.gather(produce(), consume())
    assert refusals > 0
    assert most_held == LIMIT  # it filled up, and never went further
    assert received == list(range(TOTAL))  # nothing lost, repeated or reordered by retrying
    assert broker.limits.pending_bytes == 0
    await producer.close()
    await consumer.close()
    await server.close()


async def test_a_refused_publish_leaves_the_client_usable(
    config: BrokerConfig, log: WriteAheadLog
) -> None:
    config = replace(config, max_queue_messages=1)
    server = Server(config, Broker(config, log))
    await server.start()
    async with await Client.connect("127.0.0.1", server.port) as client:
        await client.publish("q", 1)
        with pytest.raises(QueueFullError) as info:
            await client.publish("q", 2)
        assert (info.value.code, info.value.fatal) == ("QUEUE_FULL", False)
        message = await anext(await client.subscribe("q"))
        assert await message.ack()
        await client.publish("q", 2)
    await server.close()
