"""Tests for the command handler: router, queues and dispatcher together, no network."""

from __future__ import annotations

import asyncio
import re
from dataclasses import replace
from typing import cast

import pytest

from pybroker.broker import Broker
from pybroker.config import BrokerConfig
from pybroker.protocol import Ack, Deliver, Err, Nack, Ok, Publish, Reply, Subscribe
from pybroker.server import Connection


class FakeConnection:
    def __init__(self) -> None:
        self.sent: list[Reply] = []

    async def send(self, reply: Reply) -> None:
        self.sent.append(reply)

    def close(self) -> None:
        pass


def fake() -> Connection:
    # The broker only uses send() and close(), and identity.
    return cast(Connection, FakeConnection())


def sent(connection: Connection) -> list[Reply]:
    return cast(FakeConnection, connection).sent


async def settle() -> None:
    for _ in range(10):
        await asyncio.sleep(0)


@pytest.fixture
def broker(config: BrokerConfig) -> Broker:
    return Broker(replace(config, max_queues=2))


async def test_publish_returns_a_broker_chosen_id(broker: Broker) -> None:
    reply = await broker.handle(fake(), Publish(rid=7, queue="q", body=1, id="mine"))
    assert isinstance(reply, Ok)
    assert reply.rid == 7
    assert reply.id is not None and re.fullmatch(r"[0-9a-f]{32}", reply.id)


async def test_a_published_message_is_delivered_and_acked(broker: Broker) -> None:
    producer, consumer = fake(), fake()
    published = await broker.handle(producer, Publish(rid=1, queue="q", body={"a": 1}))
    assert isinstance(published, Ok) and published.id is not None
    assert await broker.handle(consumer, Subscribe(rid=2, queue="q", prefetch=1)) == Ok(rid=2)
    await settle()
    assert sent(consumer) == [Deliver(queue="q", id=published.id, body={"a": 1}, attempt=1)]
    assert await broker.handle(consumer, Ack(rid=3, id=published.id)) == Ok(rid=3)


async def test_publish_past_the_queue_cap_is_a_non_fatal_error(broker: Broker) -> None:
    connection = fake()
    for rid, name in enumerate(["a", "b"]):
        assert isinstance(await broker.handle(connection, Publish(rid, name, None)), Ok)
    reply = await broker.handle(connection, Publish(rid=9, queue="c", body=None))
    assert isinstance(reply, Err)
    assert (reply.rid, reply.code, reply.fatal) == (9, "QUEUE_LIMIT", False)
    assert broker.dispatcher.queue("c") is None


async def test_subscribe_past_the_queue_cap_is_a_non_fatal_error(broker: Broker) -> None:
    connection = fake()
    for rid, name in enumerate(["a", "b"]):
        await broker.handle(connection, Publish(rid, name, None))
    reply = await broker.handle(connection, Subscribe(rid=5, queue="c", prefetch=1))
    assert isinstance(reply, Err)
    assert (reply.rid, reply.code, reply.fatal) == (5, "QUEUE_LIMIT", False)
    # No subscription was left behind: a later queue "c" would never reach it.
    assert broker.dispatcher.unacked(connection) == ()
    await settle()
    assert sent(connection) == []


async def test_ack_of_an_unknown_message_is_a_non_fatal_error(broker: Broker) -> None:
    for command in (Ack(rid=3, id="nope"), Nack(rid=4, id="nope", requeue=True)):
        reply = await broker.handle(fake(), command)
        assert isinstance(reply, Err)
        assert (reply.rid, reply.code, reply.fatal) == (command.rid, "UNKNOWN_MESSAGE", False)


async def test_ack_of_another_connections_message_is_refused(broker: Broker) -> None:
    owner, stranger = fake(), fake()
    published = await broker.handle(owner, Publish(rid=1, queue="q", body=None))
    assert isinstance(published, Ok) and published.id is not None
    await broker.handle(owner, Subscribe(rid=2, queue="q", prefetch=1))
    reply = await broker.handle(stranger, Ack(rid=3, id=published.id))
    assert isinstance(reply, Err) and reply.code == "UNKNOWN_MESSAGE"
    assert await broker.handle(owner, Ack(rid=4, id=published.id)) == Ok(rid=4)


async def test_disconnected_returns_messages_to_the_queue(broker: Broker) -> None:
    consumer = fake()
    await broker.handle(consumer, Publish(rid=1, queue="q", body=None))
    await broker.handle(consumer, Subscribe(rid=2, queue="q", prefetch=1))
    await broker.disconnected(consumer)
    queue = broker.dispatcher.queue("q")
    assert queue is not None and (queue.ready_count, queue.in_flight_count) == (1, 0)
