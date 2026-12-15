"""Kill the broker around a move to the dead-letter queue, and between attempts.

The rule under test: a failed message is always on exactly one queue, its own
or its dead-letter queue, and a crash does not give it extra attempts.
"""

from __future__ import annotations

import asyncio

import pytest
from broker_process import (
    TIMEOUT,
    BrokerProcess,
    StartBroker,
    bodies,
    connect,
    died_at_failpoint,
    recovered,
)

from pybroker.client import OutcomeUnknownError

pytestmark = pytest.mark.crash


async def reject_one(broker: BrokerProcess) -> None:
    """Publish a message and NACK it without requeue; the broker dies doing it."""
    async with await connect(broker) as client:
        await client.publish("q", "bad")
        subscription = await client.subscribe("q")
        async with asyncio.timeout(TIMEOUT):
            message = await anext(subscription)
        with pytest.raises(OutcomeUnknownError):
            await message.nack(requeue=False)
    await died_at_failpoint(broker)


async def test_crash_before_the_move_is_recorded(start_broker: StartBroker) -> None:
    await reject_one(start_broker(failpoint="dead_letter.before_record"))
    restarted = start_broker()
    assert bodies(await recovered(restarted, "q")) == ["bad"]  # the NACK never happened
    assert await recovered(restarted, "q.dlq") == []


async def test_crash_after_the_move_is_recorded(start_broker: StartBroker) -> None:
    await reject_one(start_broker(failpoint="dead_letter.after_record"))
    restarted = start_broker()
    assert await recovered(restarted, "q") == []
    assert bodies(await recovered(restarted, "q.dlq")) == ["bad"]


async def test_crashes_do_not_reset_the_attempt_limit(start_broker: StartBroker) -> None:
    for attempt in (1, 2):
        broker = start_broker("--max-attempts", "2")
        async with await connect(broker) as client:
            if attempt == 1:
                await client.publish("q", "poison")
            subscription = await client.subscribe("q")
            async with asyncio.timeout(TIMEOUT):
                message = await anext(subscription)
            assert message.attempt == attempt
            await asyncio.sleep(0.2)  # DELIVERED is best effort: let it be written
            broker.kill()

    moving = start_broker("--max-attempts", "2")
    async with await connect(moving) as client:
        await client.publish("other", None)  # its OK means the MOVE before it is durable too
    assert "no attempts left" in moving.output
    moving.kill()

    final = start_broker("--max-attempts", "2")
    assert await recovered(final, "q") == []
    assert bodies(await recovered(final, "q.dlq")) == ["poison"]
    assert "no attempts left" not in final.output  # already moved, not moved again


async def test_a_message_waiting_for_its_retry_survives(start_broker: StartBroker) -> None:
    broker = start_broker("--retry-base", "60")
    async with await connect(broker) as client:
        await client.publish("q", "later")
        subscription = await client.subscribe("q")
        async with asyncio.timeout(TIMEOUT):
            message = await anext(subscription)
        assert await message.nack(requeue=True)
        await asyncio.sleep(0.2)
        broker.kill()
    # The timer is gone, so it is ready at once, still counting from attempt 1.
    again = await recovered(start_broker())
    assert [(m.body, m.attempt) for m in again] == [("later", 2)]
