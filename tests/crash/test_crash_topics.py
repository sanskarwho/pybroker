"""Kill the broker around a publish to a topic. Every bound queue has the message, or none."""

from __future__ import annotations

import pytest
from broker_process import StartBroker, bodies, connect, died_at_failpoint, recovered

from pybroker.client import OutcomeUnknownError

pytestmark = pytest.mark.crash


@pytest.mark.parametrize(
    ("failpoint", "expected"),
    [
        ("publish.before_add", []),
        # The third write: the two BINDs come first. Half of the record is on disk.
        ("wal.torn_write:3", []),
        # Durable, but no OK was sent: all copies are there, and a retry makes duplicates.
        ("publish.after_add", ["news"]),
    ],
)
async def test_all_copies_or_none(
    start_broker: StartBroker, failpoint: str, expected: list[str]
) -> None:
    broker = start_broker(failpoint=failpoint)
    async with await connect(broker) as client:
        await client.bind("a", "x.*")
        await client.bind("b", "#")
        with pytest.raises(OutcomeUnknownError):
            await client.publish_topic("x.y", "news")
    await died_at_failpoint(broker)

    restarted = start_broker()
    assert bodies(await recovered(restarted, "a")) == expected
    assert bodies(await recovered(restarted, "b")) == expected


async def test_a_binding_with_an_ok_survives_and_still_works(start_broker: StartBroker) -> None:
    broker = start_broker()
    async with await connect(broker) as client:
        await client.bind("a", "x.*")
        await client.bind("b", "x.*")
        await client.unbind("b", "x.*")
        broker.kill()

    restarted = start_broker()
    async with await connect(restarted) as client:
        assert await client.publish_topic("x.y", "after") == 1
    assert bodies(await recovered(restarted, "a")) == ["after"]
