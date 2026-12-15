"""Messages published with a delay (ADR 0013): the queue, the timers, the log, the client."""

from __future__ import annotations

import asyncio
import json
import time
from dataclasses import replace
from pathlib import Path

import pytest

from pybroker.broker import Broker
from pybroker.client import _milliseconds
from pybroker.config import BrokerConfig
from pybroker.dispatcher import Dispatcher
from pybroker.protocol import (
    MAX_DELAY_MS,
    Deliver,
    Err,
    Ok,
    ProtocolError,
    Publish,
    Subscribe,
    decode_command,
)
from pybroker.queues import Message, MessageQueue
from pybroker.storage import (
    AddRecord,
    CorruptLogError,
    LogState,
    MoveRecord,
    Record,
    encode_record,
    open_log,
    parse_segment,
)
from test_broker import FakeLog, fake, sent, settle
from test_dispatcher import FakeConnection
from test_storage import segment

TIMEOUT = 5.0


def in_ms(milliseconds: int) -> int:
    return time.time_ns() // 1_000_000 + milliseconds


# --- the queue ------------------------------------------------------------------------


def test_a_first_delivery_joins_the_back_and_a_retry_the_front() -> None:
    queue = MessageQueue("q")
    queue.put_delayed(Message("later", "q", None))
    queue.put(Message("failed", "q", None))
    queue.take()
    queue.delay("failed")
    queue.put(Message("waiting", "q", None))
    assert (queue.delayed_count, queue.ready_count, len(queue)) == (2, 1, 3)

    queue.release("later")
    queue.release("failed")
    order = []
    while message := queue.take():
        order.append(message.id)
    assert order == ["failed", "waiting", "later"]


def test_a_delayed_id_cannot_be_put_twice() -> None:
    queue = MessageQueue("q")
    queue.put_delayed(Message("a", "q", None))
    with pytest.raises(ValueError, match="already"):
        queue.put(Message("a", "q", None))


# --- the dispatcher -------------------------------------------------------------------


async def test_it_is_held_back_and_then_delivered() -> None:
    dispatcher = Dispatcher()
    consumer = FakeConnection()
    dispatcher.subscribe(consumer, "q", prefetch=10)
    due = in_ms(150)
    dispatcher.publish(Message("later", "q", None, due_ms=due))
    dispatcher.publish(Message("now", "q", None))
    await settle()
    assert consumer.ids == ["now"]  # it does not hold up the ones behind it

    async with asyncio.timeout(TIMEOUT):
        while len(consumer.ids) < 2:
            await asyncio.sleep(0.01)
    assert time.time() * 1000 >= due - 20  # the two clocks may differ by a tick
    assert consumer.sent[1].attempt == 1


async def test_after_a_restart_only_the_time_left_is_waited() -> None:
    dispatcher = Dispatcher()
    dispatcher.restore(
        [
            Message("overdue", "q", None, due_ms=in_ms(-60_000)),
            Message("tomorrow", "q", None, due_ms=in_ms(86_400_000)),
        ]
    )
    queue = dispatcher.queue("q")
    assert queue is not None
    assert (queue.ready_count, queue.delayed_count) == (1, 1)


async def test_a_dead_letter_is_not_delayed_again() -> None:
    dispatcher = Dispatcher()
    consumer = FakeConnection()
    dispatcher.subscribe(consumer, "q", prefetch=1)
    dispatcher.publish(Message("a", "q", None, due_ms=in_ms(20)))
    async with asyncio.timeout(TIMEOUT):
        while not consumer.ids:
            await asyncio.sleep(0.01)
    moved = dispatcher.nack(consumer, "a", requeue=False)
    assert moved == Message("a", "q.dlq", None)


# --- the log --------------------------------------------------------------------------


def test_the_due_time_is_logged_and_dropped_by_a_move() -> None:
    record = AddRecord("a", "q", 1, due_ms=123)
    assert parse_segment(segment(record), name="s", last=True).records == [record]

    state = LogState()
    state.apply(record, "s")
    assert state.messages() == [Message("a", "q", 1, due_ms=123)]
    state.apply(MoveRecord("a", "q.dlq"), "s")
    assert state.messages() == [Message("a", "q.dlq", 1)]


def test_a_record_without_a_delay_is_written_as_before() -> None:
    payload = encode_record(AddRecord("a", "q", 1))[13:]
    assert json.loads(payload) == {"id": "a", "queue": "q", "body": 1}


@pytest.mark.parametrize("due", ["soon", 1.5, True])
def test_a_due_time_of_the_wrong_type_is_corruption(due: object) -> None:
    record: Record = AddRecord("a", "q", 1, due_ms=due)  # type: ignore[arg-type]
    with pytest.raises(CorruptLogError, match="bad ADD"):
        parse_segment(segment(record), name="s", last=True)


# --- the broker -----------------------------------------------------------------------


async def test_the_ok_comes_at_once_and_it_counts_towards_the_limit(
    config: BrokerConfig,
) -> None:
    log = FakeLog()
    broker = Broker(replace(config, max_queue_messages=1), log)
    consumer = fake()
    await broker.handle(consumer, Subscribe(rid=1, queue="q", prefetch=1))
    before = in_ms(0)
    reply = await broker.handle(fake(), Publish(rid=2, queue="q", body=1, delay_ms=60_000))
    assert isinstance(reply, Ok) and reply.id is not None
    (record,) = log.durable
    assert isinstance(record, AddRecord) and record.due_ms is not None
    assert before + 60_000 <= record.due_ms <= in_ms(60_000)
    await settle()
    assert not [r for r in sent(consumer) if isinstance(r, Deliver)]

    refused = await broker.handle(fake(), Publish(rid=3, queue="q", body=2))
    assert isinstance(refused, Err) and refused.code == "QUEUE_FULL"


async def test_it_survives_a_real_restart(config: BrokerConfig, tmp_path: Path) -> None:
    log, _ = await open_log(config)
    due = in_ms(60_000)
    await log.write(AddRecord("a", "q", "body", due))
    await log.close()
    log, recovery = await open_log(config)
    await log.close()
    assert recovery.messages == [Message("a", "q", "body", due_ms=due)]


# --- input checks ---------------------------------------------------------------------


@pytest.mark.parametrize("delay", [-1, 1.5, True, None, MAX_DELAY_MS + 1])
def test_a_bad_delay_on_the_wire_is_refused(delay: object) -> None:
    body = {"cmd": "PUBLISH", "rid": 1, "queue": "q", "body": 1, "delay_ms": delay}
    with pytest.raises(ProtocolError, match="delay_ms"):
        decode_command(json.dumps(body).encode())


def test_the_client_rounds_up_and_refuses_nonsense() -> None:
    assert [_milliseconds(d) for d in (0, 0.0001, 1.5)] == [0, 1, 1500]
    for bad in (-1, float("nan"), float("inf"), 366 * 86_400):
        with pytest.raises(ValueError, match="delay"):
            _milliseconds(bad)
