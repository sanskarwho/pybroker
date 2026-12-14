"""The whole broker over real sockets: server, router, queues and dispatcher."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from dataclasses import replace

import pytest
from helpers import TIMEOUT, Client, Connect

from pybroker.broker import Broker
from pybroker.config import BrokerConfig
from pybroker.protocol import Ack, Deliver, Err, Ok, Publish, Subscribe
from pybroker.server import Server
from pybroker.storage import WriteAheadLog


@pytest.fixture
async def server(config: BrokerConfig, log: WriteAheadLog) -> AsyncIterator[Server]:
    server = Server(config, Broker(replace(config, max_queues=2), log))
    await server.start()
    yield server
    async with asyncio.timeout(TIMEOUT):
        await server.close()


@pytest.fixture
async def connect(server: Server) -> AsyncIterator[Connect]:
    clients: list[Client] = []

    async def _connect() -> Client:
        client = Client(*await asyncio.open_connection("127.0.0.1", server.port))
        await client.hello()
        clients.append(client)
        return client

    yield _connect
    for client in clients:
        client.writer.close()


async def publish(client: Client, rid: int, queue: str = "q") -> str:
    await client.send(Publish(rid=rid, queue=queue, body={"n": rid}))
    reply = await client.receive()
    assert isinstance(reply, Ok) and reply.id is not None
    return reply.id


async def test_the_ok_for_subscribe_comes_before_the_first_deliver(connect: Connect) -> None:
    producer, consumer = await connect(), await connect()
    ids = [await publish(producer, rid) for rid in range(3)]
    # Messages are already waiting, so delivery could start at once. It must
    # still come after the OK, or the client would see a DELIVER for a
    # subscription it has not been told about.
    await consumer.send(Subscribe(rid=10, queue="q", prefetch=10))
    assert await consumer.receive() == Ok(rid=10)
    delivered = [await consumer.receive() for _ in ids]
    assert [d.id for d in delivered if isinstance(d, Deliver)] == ids


async def test_publish_deliver_ack_round_trip(connect: Connect) -> None:
    client = await connect()
    await client.send(Subscribe(rid=1, queue="q", prefetch=1))
    assert await client.receive() == Ok(rid=1)
    message_id = await publish(client, rid=2)
    assert await client.receive() == Deliver(queue="q", id=message_id, body={"n": 2}, attempt=1)

    await client.send(Ack(rid=3, id=message_id))
    assert await client.receive() == Ok(rid=3)
    await client.send(Ack(rid=4, id=message_id))
    reply = await client.receive()
    assert isinstance(reply, Err)
    assert (reply.rid, reply.code, reply.fatal) == (4, "UNKNOWN_MESSAGE", False)
    await publish(client, rid=5)  # the connection is still usable


async def test_a_dead_consumers_messages_go_to_another(connect: Connect) -> None:
    producer, doomed, survivor = await connect(), await connect(), await connect()
    await doomed.send(Subscribe(rid=1, queue="q", prefetch=2))
    assert await doomed.receive() == Ok(rid=1)
    ids = [await publish(producer, rid) for rid in range(2)]
    for _ in ids:
        assert isinstance(await doomed.receive(), Deliver)

    doomed.writer.transport.abort()  # the consumer crashes without acking

    await survivor.send(Subscribe(rid=1, queue="q", prefetch=2))
    assert await survivor.receive() == Ok(rid=1)
    redelivered = [await survivor.receive() for _ in ids]
    assert [(d.id, d.attempt) for d in redelivered if isinstance(d, Deliver)] == [
        (ids[0], 2),
        (ids[1], 2),
    ]


async def test_subscribe_at_the_queue_cap_fails_but_the_connection_carries_on(
    connect: Connect,
) -> None:
    client = await connect()
    await publish(client, rid=1, queue="a")
    await publish(client, rid=2, queue="b")
    await client.send(Subscribe(rid=3, queue="c", prefetch=1))
    reply = await client.receive()
    assert isinstance(reply, Err)
    assert (reply.rid, reply.code, reply.fatal) == (3, "QUEUE_LIMIT", False)
    await publish(client, rid=4, queue="a")
