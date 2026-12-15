"""Topic routing (ADR 0014): matching, bindings, fan-out and what the log keeps of it."""

from __future__ import annotations

import json
import re
from dataclasses import replace
from pathlib import Path

import pytest
from hypothesis import given
from hypothesis import strategies as st

from pybroker.broker import Broker
from pybroker.config import BrokerConfig
from pybroker.protocol import (
    Bind,
    Deliver,
    Err,
    Ok,
    ProtocolError,
    PublishTopic,
    Subscribe,
    Unbind,
    decode_command,
)
from pybroker.queues import Message
from pybroker.router import BindingLimitError, QueueLimitError, Router
from pybroker.server import Connection
from pybroker.storage import (
    AckRecord,
    BindRecord,
    CorruptLogError,
    FanoutRecord,
    StorageError,
    UnbindRecord,
    open_log,
    parse_segment,
)
from pybroker.topics import matches
from test_broker import FakeLog, fake, sent, settle
from test_storage import segment

# --- matching -------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("pattern", "topic", "expected"),
    [
        ("orders", "orders", True),
        ("orders", "orders.new", False),
        ("orders.new", "orders", False),
        ("orders.*", "orders.new", True),
        ("orders.*", "orders", False),
        ("orders.*", "orders.eu.new", False),
        ("*.eu.*", "orders.eu.new", True),
        ("orders.#", "orders", True),
        ("orders.#", "orders.eu.new", True),
        ("orders.#", "ordersx", False),
        ("#", "anything.at.all", True),
        ("#.new", "new", True),
        ("#.new", "orders.eu.new", True),
        ("#.new", "orders.new.eu", False),
        ("a.#.b.#.c", "a.b.c", True),
        ("a.#.b.#.c", "a.x.b.y.z.c", True),
        ("a.#.b.#.c", "a.x.c", False),
        ("#.*", "a", True),
        ("#.#", "a", True),
        ("Orders", "orders", False),
    ],
)
def test_matching(pattern: str, topic: str, expected: bool) -> None:
    assert matches(pattern, topic) is expected


def by_regex(pattern: str, topic: str) -> bool:
    """A second, independent way to match: the words with a dot after each one."""
    parts = {"*": r"[^.]+\.", "#": r"(?:[^.]+\.)*"}
    regex = "".join(parts.get(word, re.escape(word) + r"\.") for word in pattern.split("."))
    return re.fullmatch(regex, topic + ".") is not None


@given(
    st.lists(st.sampled_from(["a", "b", "*", "#"]), min_size=1, max_size=6),
    st.lists(st.sampled_from(["a", "b"]), min_size=1, max_size=6),
)
def test_matching_agrees_with_a_regex(pattern: list[str], topic: list[str]) -> None:
    p, t = ".".join(pattern), ".".join(topic)
    assert matches(p, t) is by_regex(p, t)


# --- the router -----------------------------------------------------------------------


def test_a_queue_bound_twice_over_gets_one_copy() -> None:
    router = Router(10)
    router.bind("audit", "#")
    router.bind("audit", "orders.*")
    router.bind("billing", "orders.*")
    assert router.match("orders.new") == ("audit", "billing")
    assert router.match("users.new") == ("audit",)
    router.unbind("audit", "#")
    assert router.match("users.new") == ()
    assert "audit" in router.queues  # it may still hold messages


def test_limits_refuse_a_binding_and_leave_no_trace() -> None:
    router = Router(max_queues=1, max_bindings=2)
    router.bind("a", "x")
    with pytest.raises(QueueLimitError):
        router.bind("b", "x")
    router.bind("a", "y")
    router.bind("a", "y")  # not a new one
    with pytest.raises(BindingLimitError):
        router.bind("a", "z")
    assert router.bindings == (("a", "x"), ("a", "y"))


# --- the broker -----------------------------------------------------------------------


@pytest.fixture
def log() -> FakeLog:
    return FakeLog()


@pytest.fixture
def broker(config: BrokerConfig, log: FakeLog) -> Broker:
    return Broker(replace(config, max_queue_messages=2, max_bindings=3), log)


async def bind(broker: Broker, queue: str, pattern: str) -> Ok | Err:
    return await broker.handle(fake(), Bind(rid=1, queue=queue, pattern=pattern))


async def publish(broker: Broker, topic: str, body: int = 0) -> Ok | Err:
    return await broker.handle(fake(), PublishTopic(rid=2, topic=topic, body=body))


def delivered(connection: Connection) -> list[object]:
    return [r.body for r in sent(connection) if isinstance(r, Deliver)]


async def test_groups_each_get_a_copy_and_share_it_inside_the_group(broker: Broker) -> None:
    await bind(broker, "billing", "orders.*")
    await bind(broker, "audit", "#")
    billing_a, billing_b, audit = fake(), fake(), fake()
    for consumer, queue in ((billing_a, "billing"), (billing_b, "billing"), (audit, "audit")):
        await broker.handle(consumer, Subscribe(rid=1, queue=queue, prefetch=10))
    for n in range(2):
        assert await publish(broker, "orders.new", n) == Ok(rid=2, queues=2)
    await settle()
    assert (delivered(billing_a), delivered(billing_b), delivered(audit)) == ([0], [1], [0, 1])
    first = sent(audit)[0]
    assert isinstance(first, Deliver) and (first.queue, first.topic) == ("audit", "orders.new")


async def test_a_topic_nobody_wants_is_dropped_and_says_so(broker: Broker, log: FakeLog) -> None:
    assert await publish(broker, "nobody.cares") == Ok(rid=2, queues=0)
    assert log.records == []


async def test_one_full_queue_refuses_every_copy(broker: Broker, log: FakeLog) -> None:
    await bind(broker, "fast", "x")
    for n in range(2):
        await publish(broker, "x", n)
    await bind(broker, "slow", "#")
    before = broker.limits.pending_bytes
    refused = await publish(broker, "x", 3)
    assert isinstance(refused, Err) and refused.code == "QUEUE_FULL"
    assert (broker.limits.count("slow"), broker.limits.pending_bytes) == (0, before)
    assert sum(isinstance(r, FanoutRecord) for r in log.records) == 2


async def test_a_failed_write_gives_all_the_room_back(broker: Broker, log: FakeLog) -> None:
    await bind(broker, "a", "x")
    await bind(broker, "b", "x")
    log.error = StorageError("disk on fire")
    with pytest.raises(StorageError):
        await publish(broker, "x")
    assert broker.limits.pending_bytes == 0


async def test_the_binding_limit_is_an_error_the_connection_survives(broker: Broker) -> None:
    for pattern in ("a", "b", "c"):
        assert await bind(broker, "q", pattern) == Ok(rid=1)
    refused = await bind(broker, "q", "d")
    assert isinstance(refused, Err) and (refused.code, refused.fatal) == ("BINDING_LIMIT", False)


async def test_unbind_is_logged_and_repeats_are_harmless(broker: Broker, log: FakeLog) -> None:
    await bind(broker, "q", "x")
    for _ in range(2):
        assert await broker.handle(fake(), Unbind(rid=3, queue="q", pattern="x")) == Ok(rid=3)
    assert await publish(broker, "x") == Ok(rid=2, queues=0)
    assert log.records[:2] == [BindRecord("q", "x"), UnbindRecord("q", "x")]


# --- the log --------------------------------------------------------------------------


def test_records_round_trip() -> None:
    records = (
        FanoutRecord("a.b", {"n": 1}, (("m1", "q1"), ("m2", "q2")), due_ms=5),
        BindRecord("q1", "a.*"),
        UnbindRecord("q1", "a.*"),
    )
    assert parse_segment(segment(*records), name="s", last=True).records == list(records)


async def test_bindings_and_copies_survive_a_restart(config: BrokerConfig) -> None:
    log, _ = await open_log(config)
    await log.write(BindRecord("empty", "x.*"))
    await log.write(BindRecord("gone", "x.*"))
    await log.write(UnbindRecord("gone", "x.*"))
    await log.write(FanoutRecord("x.y", 1, (("m1", "a"), ("m2", "b"))))
    await log.write(AckRecord("m1"))  # one group's ack does not touch the other's copy
    await log.close()

    log, recovery = await open_log(config)
    broker = Broker(config, log)
    broker.restore(recovery.messages, recovery.bindings)
    await log.close()
    assert recovery.messages == [Message("m2", "b", 1, topic="x.y")]
    assert broker.router.bindings == (("empty", "x.*"),)
    assert broker.router.queues == {"empty", "b"}


@pytest.mark.parametrize(
    "record",
    [
        FanoutRecord("t", 1, (("m", 5),)),  # type: ignore[arg-type]
        FanoutRecord(5, 1, (("m", "q"),)),  # type: ignore[arg-type]
        BindRecord("q", 5),  # type: ignore[arg-type]
    ],
)
def test_records_with_wrong_types_are_corruption(
    record: FanoutRecord | BindRecord, tmp_path: Path
) -> None:
    with pytest.raises(CorruptLogError, match="unreadable record"):
        parse_segment(segment(record), name="s", last=True)


# --- input checks ---------------------------------------------------------------------


@pytest.mark.parametrize("topic", ["", ".", "a.", ".a", "a..b", "a b", "a.*", "#", "a." * 16 + "a"])
def test_bad_topics_are_refused(topic: str) -> None:
    body = {"cmd": "PUBLISH_TOPIC", "rid": 1, "topic": topic, "body": 1}
    with pytest.raises(ProtocolError, match="topic"):
        decode_command(json.dumps(body).encode())


@pytest.mark.parametrize("pattern", ["", "a..*", "a*", "##", "*.a#"])
def test_bad_patterns_are_refused(pattern: str) -> None:
    body = {"cmd": "BIND", "rid": 1, "queue": "q", "pattern": pattern}
    with pytest.raises(ProtocolError, match="pattern"):
        decode_command(json.dumps(body).encode())
