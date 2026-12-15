"""Tests for the command handler: router, queues, dispatcher and a fake log, no network."""

from __future__ import annotations

import asyncio
import re
from dataclasses import replace
from typing import cast

import pytest

from pybroker.broker import Broker
from pybroker.config import BrokerConfig
from pybroker.protocol import Ack, Deliver, Err, JsonValue, Nack, Ok, Publish, Reply, Subscribe
from pybroker.queues import Message
from pybroker.server import Connection
from pybroker.storage import (
    AckRecord,
    AddRecord,
    DeliveredRecord,
    MoveRecord,
    Record,
    StorageError,
)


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


class FakeLog:
    """Records what the broker writes. ``gate`` holds writes until it is set."""

    def __init__(self) -> None:
        self.records: list[Record] = []
        self.durable: list[Record] = []
        self.gate = asyncio.Event()
        self.gate.set()
        self.error: StorageError | None = None

    async def write(self, record: Record) -> None:
        self.records.append(record)
        await self.gate.wait()
        if self.error is not None:
            raise self.error
        self.durable.append(record)

    def delivered(self, message_id: str) -> None:
        self.records.append(DeliveredRecord(message_id))

    def moved(self, message_id: str, queue: str) -> None:
        self.records.append(MoveRecord(message_id, queue))

    async def flush(self) -> None:
        await self.gate.wait()
        if self.error is not None:
            raise self.error


@pytest.fixture
def log() -> FakeLog:
    return FakeLog()


@pytest.fixture
def broker(config: BrokerConfig, log: FakeLog) -> Broker:
    return Broker(replace(config, max_queues=2), log)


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


# --- the write-ahead log ------------------------------------------------------------


async def publish(broker: Broker, queue: str = "q", body: JsonValue = None) -> str:
    reply = await broker.handle(fake(), Publish(rid=1, queue=queue, body=body))
    assert isinstance(reply, Ok) and reply.id is not None
    return reply.id


async def test_no_ok_and_no_delivery_until_the_add_is_durable(broker: Broker, log: FakeLog) -> None:
    consumer = fake()
    await broker.handle(consumer, Subscribe(rid=1, queue="q", prefetch=5))
    log.gate.clear()
    publishing = asyncio.create_task(broker.handle(fake(), Publish(rid=2, queue="q", body=7)))
    await settle()
    assert not publishing.done()
    assert sent(consumer) == []  # not queued yet: a crash now must not leave it delivered
    assert len(log.records) == 1 and isinstance(log.records[0], AddRecord)

    log.gate.set()
    reply = await publishing
    assert isinstance(reply, Ok)
    assert log.durable == [AddRecord(reply.id or "", "q", 7)]
    await settle()
    assert [r.id for r in sent(consumer) if isinstance(r, Deliver)] == [reply.id]


async def test_ack_waits_for_its_record(broker: Broker, log: FakeLog) -> None:
    message_id = await publish(broker)
    consumer = fake()
    await broker.handle(consumer, Subscribe(rid=1, queue="q", prefetch=1))
    log.gate.clear()
    acking = asyncio.create_task(broker.handle(consumer, Ack(rid=2, id=message_id)))
    await settle()
    assert not acking.done()
    log.gate.set()
    assert await acking == Ok(rid=2)
    assert log.durable[-1] == AckRecord(message_id)


async def test_deliveries_are_recorded(broker: Broker, log: FakeLog) -> None:
    message_id = await publish(broker)
    consumer = fake()
    await broker.handle(consumer, Subscribe(rid=1, queue="q", prefetch=1))
    await settle()
    await broker.handle(consumer, Nack(rid=2, id=message_id, requeue=True))
    await settle()
    deliveries = [r for r in log.records if isinstance(r, DeliveredRecord)]
    assert deliveries == [DeliveredRecord(message_id)] * 2
    # A requeue writes nothing durable: the message is still owed.
    assert not any(isinstance(r, AckRecord) for r in log.records)


async def test_nack_without_requeue_waits_for_its_move_record(broker: Broker, log: FakeLog) -> None:
    message_id = await publish(broker)
    consumer = fake()
    await broker.handle(consumer, Subscribe(rid=1, queue="q", prefetch=1))
    log.gate.clear()
    nacking = asyncio.create_task(
        broker.handle(consumer, Nack(rid=2, id=message_id, requeue=False))
    )
    await settle()
    assert not nacking.done()
    log.gate.set()
    assert await nacking == Ok(rid=2)
    assert log.records[-1] == MoveRecord(message_id, "q.dlq")
    assert "q.dlq" in broker.router.queues


async def test_nack_without_requeue_on_a_dead_letter_queue_deletes(
    broker: Broker, log: FakeLog
) -> None:
    message_id = await publish(broker, queue="q.dlq")
    consumer = fake()
    await broker.handle(consumer, Subscribe(rid=1, queue="q.dlq", prefetch=1))
    assert await broker.handle(consumer, Nack(rid=2, id=message_id, requeue=False)) == Ok(rid=2)
    assert log.durable[-1] == AckRecord(message_id)


async def test_a_dead_letter_queue_ignores_the_queue_cap(broker: Broker) -> None:
    await publish(broker, queue="a")
    message_id = await publish(broker, queue="b")  # the cap of 2 is now reached
    consumer = fake()
    await broker.handle(consumer, Subscribe(rid=1, queue="b", prefetch=1))
    assert isinstance(await broker.handle(consumer, Nack(2, message_id, requeue=False)), Ok)
    reply = await broker.handle(consumer, Subscribe(rid=3, queue="b.dlq", prefetch=1))
    assert reply == Ok(rid=3)


async def test_a_refused_ack_writes_nothing(broker: Broker, log: FakeLog) -> None:
    message_id = await publish(broker)
    owner, stranger = fake(), fake()
    await broker.handle(owner, Subscribe(rid=1, queue="q", prefetch=1))
    before = list(log.records)
    for command in (Ack(rid=2, id=message_id), Nack(rid=3, id=message_id, requeue=False)):
        reply = await broker.handle(stranger, command)
        assert isinstance(reply, Err) and reply.code == "UNKNOWN_MESSAGE"
    assert log.records == before


async def test_a_failed_log_propagates_and_queues_nothing(broker: Broker, log: FakeLog) -> None:
    log.error = StorageError("disk on fire")
    with pytest.raises(StorageError):
        await broker.handle(fake(), Publish(rid=1, queue="q", body=None))
    queue = broker.dispatcher.queue("q")
    assert queue is None or len(queue) == 0


async def test_restored_messages_continue_their_attempt_count(broker: Broker) -> None:
    broker.restore([Message(id="m1", queue="old", body=1, attempt=2)])
    assert "old" in broker.router.queues
    consumer = fake()
    await broker.handle(consumer, Subscribe(rid=1, queue="old", prefetch=1))
    await settle()
    assert sent(consumer)[-1] == Deliver(queue="old", id="m1", body=1, attempt=3)
