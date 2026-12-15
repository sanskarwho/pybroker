"""Limits on what the broker holds: the counting, and what the broker does with it."""

from __future__ import annotations

import asyncio
from dataclasses import replace

import pytest
from hypothesis import given
from hypothesis import strategies as st

from pybroker.backpressure import MESSAGE_OVERHEAD_BYTES, Limits, QueueFullError, message_size
from pybroker.broker import Broker
from pybroker.config import BrokerConfig
from pybroker.protocol import Ack, Err, JsonValue, Nack, Ok, Publish, Subscribe
from pybroker.queues import Message
from pybroker.storage import AddRecord, StorageError
from test_broker import FakeLog, fake, settle


def test_a_queue_at_its_limit_is_refused_until_there_is_room() -> None:
    limits = Limits(max_queue_messages=2, max_pending_bytes=1000)
    limits.reserve("a", "q", 1)
    limits.reserve("b", "q", 1)
    with pytest.raises(QueueFullError, match="limit of 2 messages"):
        limits.reserve("c", "q", 1)
    limits.reserve("d", "other", 1)  # another queue is not affected
    limits.release("a")
    limits.reserve("c", "q", 1)


def test_the_byte_limit_covers_every_queue() -> None:
    limits = Limits(max_queue_messages=100, max_pending_bytes=10)
    limits.reserve("a", "x", 6)
    with pytest.raises(QueueFullError, match="limit of 10 bytes"):
        limits.reserve("b", "y", 5)
    limits.reserve("b", "y", 4)
    assert limits.pending_bytes == 10


def test_accepted_messages_are_never_turned_away() -> None:
    limits = Limits(max_queue_messages=1, max_pending_bytes=10)
    for message_id in ("a", "b", "c"):
        limits.hold(message_id, "q", 10)  # recovered from the log
    limits.move("a", "q.dlq")
    limits.move("b", "q.dlq")
    assert (limits.count("q"), limits.count("q.dlq"), limits.pending_bytes) == (1, 2, 30)


def test_size_is_the_json_plus_an_overhead() -> None:
    assert message_size("é") == 4 + MESSAGE_OVERHEAD_BYTES  # two quotes, two UTF-8 bytes


@given(st.lists(st.tuples(st.sampled_from(["add", "release", "move"]), st.integers(0, 20))))
def test_the_totals_always_match_what_is_held(steps: list[tuple[str, int]]) -> None:
    limits = Limits(max_queue_messages=3, max_pending_bytes=40)
    held: dict[str, tuple[str, int]] = {}
    for n, (step, value) in enumerate(steps):
        if step == "add":
            queue = "ab"[value % 2]
            try:
                limits.reserve(str(n), queue, value)
            except QueueFullError:
                continue
            held[str(n)] = (queue, value)
        elif held:
            message_id = list(held)[value % len(held)]
            if step == "release":
                limits.release(message_id)
                del held[message_id]
            else:
                limits.move(message_id, "dead")
                held[message_id] = ("dead", held[message_id][1])
        assert limits.pending_bytes == sum(size for _, size in held.values()) <= 40
        for queue in ("a", "b", "dead"):
            assert limits.count(queue) == sum(1 for q, _ in held.values() if q == queue)
        assert max(limits.count("a"), limits.count("b")) <= 3


# --- in the broker ------------------------------------------------------------------


@pytest.fixture
def log() -> FakeLog:
    return FakeLog()


@pytest.fixture
def broker(config: BrokerConfig, log: FakeLog) -> Broker:
    return Broker(replace(config, max_queue_messages=2), log)


async def publish(broker: Broker, queue: str = "q", body: JsonValue = None) -> Ok | Err:
    return await broker.handle(fake(), Publish(rid=1, queue=queue, body=body))


async def test_a_refused_publish_changes_nothing(config: BrokerConfig, log: FakeLog) -> None:
    broker = Broker(replace(config, max_pending_bytes=MESSAGE_OVERHEAD_BYTES + 10), log)
    reply = await publish(broker, "new", "x" * 100)
    assert isinstance(reply, Err) and (reply.code, reply.fatal) == ("QUEUE_FULL", False)
    assert log.records == []
    assert broker.router.queues == frozenset()


async def test_publishes_waiting_for_the_same_fsync_cannot_all_slip_in(
    broker: Broker, log: FakeLog
) -> None:
    log.gate.clear()
    publishing = [asyncio.create_task(publish(broker)) for _ in range(10)]
    await settle()
    log.gate.set()
    replies = await asyncio.gather(*publishing)
    assert sum(isinstance(r, Ok) for r in replies) == 2
    assert len([r for r in log.records if isinstance(r, AddRecord)]) == 2


async def test_an_ack_makes_room_even_on_the_refused_connection(broker: Broker) -> None:
    both = fake()  # produces and consumes on one connection
    await broker.handle(both, Subscribe(rid=1, queue="q", prefetch=1))
    first = await broker.handle(both, Publish(rid=2, queue="q", body=1))
    await broker.handle(both, Publish(rid=3, queue="q", body=2))
    refused = await broker.handle(both, Publish(rid=4, queue="q", body=3))
    assert isinstance(refused, Err) and refused.code == "QUEUE_FULL"
    assert isinstance(first, Ok) and first.id is not None
    assert await broker.handle(both, Ack(rid=5, id=first.id)) == Ok(rid=5)
    assert isinstance(await broker.handle(both, Publish(rid=6, queue="q", body=3)), Ok)


async def test_dead_letters_leave_room_on_their_old_queue(broker: Broker) -> None:
    consumer = fake()
    await broker.handle(consumer, Subscribe(rid=1, queue="q", prefetch=5))
    for _ in range(4):  # more than fit on one queue: moves are never refused
        reply = await publish(broker)
        assert isinstance(reply, Ok) and reply.id is not None
        await broker.handle(consumer, Nack(rid=2, id=reply.id, requeue=False))
    assert (broker.limits.count("q"), broker.limits.count("q.dlq")) == (0, 4)

    await broker.handle(consumer, Subscribe(rid=3, queue="q.dlq", prefetch=5))
    for message in broker.dispatcher.unacked(consumer):
        await broker.handle(consumer, Nack(rid=4, id=message.id, requeue=False))
    assert broker.limits.pending_bytes == 0


async def test_a_failed_publish_gives_its_room_back(broker: Broker, log: FakeLog) -> None:
    log.error = StorageError("disk on fire")
    with pytest.raises(StorageError):
        await publish(broker)
    assert broker.limits.pending_bytes == 0


async def test_recovered_messages_count_but_are_never_refused(broker: Broker) -> None:
    broker.restore([Message(id=f"m{n}", queue="q", body=n) for n in range(5)])
    assert broker.limits.count("q") == 5
    reply = await publish(broker)
    assert isinstance(reply, Err) and reply.code == "QUEUE_FULL"
