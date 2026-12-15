"""Stats (ADR 0015): what is counted, the size of the reply, and the command line."""

from __future__ import annotations

import asyncio
import json
from dataclasses import replace

import pytest

from pybroker.broker import MAX_QUEUES_IN_STATS, Broker
from pybroker.cli import main, show_stats
from pybroker.client import Client
from pybroker.config import BrokerConfig
from pybroker.protocol import (
    DEFAULT_MAX_FRAME_BYTES,
    Ack,
    Bind,
    Nack,
    Ok,
    Publish,
    PublishTopic,
    Stats,
    Subscribe,
    encode_reply,
)
from pybroker.stats import format_stats
from test_broker import FakeLog, fake, settle
from test_cli import Running


async def stats(broker: Broker) -> dict[str, object]:
    reply = await broker.handle(fake(), Stats(rid=1))
    assert isinstance(reply, Ok) and reply.stats is not None
    return reply.stats  # type: ignore[return-value]


async def test_every_event_is_counted(config: BrokerConfig) -> None:
    broker = Broker(replace(config, max_queue_messages=3), FakeLog())
    consumer = fake()
    ids = []
    for delay_ms in (0, 0, 60_000):
        reply = await broker.handle(fake(), Publish(rid=1, queue="q", body=None, delay_ms=delay_ms))
        assert isinstance(reply, Ok) and reply.id is not None
        ids.append(reply.id)
    await broker.handle(fake(), Publish(rid=1, queue="q", body=None))  # refused: full
    await broker.handle(fake(), Bind(rid=1, queue="a", pattern="x"))
    await broker.handle(fake(), Bind(rid=1, queue="b", pattern="x"))
    await broker.handle(fake(), PublishTopic(rid=1, topic="x", body=None))
    await broker.handle(consumer, Subscribe(rid=1, queue="q", prefetch=1))
    await settle()
    await broker.handle(consumer, Nack(rid=1, id=ids[0], requeue=True))  # redelivered
    await settle()
    await broker.handle(consumer, Ack(rid=1, id=ids[0]))
    await settle()

    snapshot = await stats(broker)
    assert snapshot["totals"] == {
        "published": 5,
        "delivered": 3,
        "redelivered": 1,
        "acked": 1,
        "dead_lettered": 0,
        "refused": 1,
    }
    assert (snapshot["queue_count"], snapshot["binding_count"]) == (3, 2)
    assert snapshot["queues"] == [
        {"name": "q", "ready": 0, "in_flight": 1, "delayed": 1, "consumers": 1},
        {"name": "a", "ready": 1, "in_flight": 0, "delayed": 0, "consumers": 0},
        {"name": "b", "ready": 1, "in_flight": 0, "delayed": 0, "consumers": 0},
    ]

    await broker.handle(consumer, Nack(rid=1, id=ids[1], requeue=False))
    totals = (await stats(broker))["totals"]
    assert isinstance(totals, dict) and totals["dead_lettered"] == 1


async def test_the_reply_fits_a_frame_however_many_queues_there_are(config: BrokerConfig) -> None:
    broker = Broker(replace(config, max_queues=5000), FakeLog())
    broker.router.restore(f"{n:0255}" for n in range(3000))
    snapshot = await stats(broker)
    assert snapshot["queue_count"] == 3000
    assert isinstance(snapshot["queues"], list)
    assert len(snapshot["queues"]) == MAX_QUEUES_IN_STATS
    reply = await broker.handle(fake(), Stats(rid=1))
    assert len(encode_reply(reply)) < DEFAULT_MAX_FRAME_BYTES / 2


def test_text_shows_rates_only_between_two_snapshots_of_one_run() -> None:
    def snapshot(uptime: float, published: int) -> dict[str, object]:
        return {
            "uptime_seconds": uptime,
            "pending_bytes": 2**20,
            "max_pending_bytes": 2**28,
            "binding_count": 0,
            "queue_count": 2,
            "totals": {"published": published},
            "queues": [
                {"name": "x" * 60, "ready": 7, "in_flight": 0, "delayed": 0, "consumers": 1}
            ],
        }

    alone = format_stats(snapshot(10, 100))
    assert "/s" not in alone and "1.0 of 256 MiB" in alone and "1 more queue" in alone
    assert "50.0/s" in format_stats(snapshot(12, 200), snapshot(10, 100))
    assert "/s" not in format_stats(snapshot(1, 5), snapshot(10, 100))  # it restarted


async def test_the_command_against_a_real_broker(
    config: BrokerConfig, capsys: pytest.CaptureFixture[str]
) -> None:
    broker = Running(config)
    port = await broker.port()
    async with await Client.connect("127.0.0.1", port) as client:
        await client.publish("emails", 1)
    assert await show_stats("127.0.0.1", port, as_json=True) == 0
    assert json.loads(capsys.readouterr().out)["totals"]["published"] == 1

    watching = asyncio.create_task(show_stats("127.0.0.1", port, watch=0.05))
    await asyncio.sleep(0.5)
    await broker.stopped()
    assert await watching == 1  # the broker went away
    output = capsys.readouterr()
    assert "emails" in output.out and "/s" in output.out
    assert "no answer" in output.err


def test_no_broker_is_an_error_not_a_traceback(capsys: pytest.CaptureFixture[str]) -> None:
    assert main(["stats", "--port", "1"]) == 1
    assert "no answer from 127.0.0.1:1" in capsys.readouterr().err


def test_a_bad_interval_is_refused() -> None:
    with pytest.raises(SystemExit):
        main(["stats", "--watch", "0"])
