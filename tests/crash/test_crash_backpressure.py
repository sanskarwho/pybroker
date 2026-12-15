"""A full broker that crashes comes back full: nothing lost, and still refusing."""

from __future__ import annotations

import pytest
from broker_process import StartBroker, bodies, connect, recovered

from pybroker.client import QueueFullError

pytestmark = pytest.mark.crash


async def test_a_full_broker_is_still_full_after_a_crash(start_broker: StartBroker) -> None:
    full = ("--max-queue-messages", "3")
    broker = start_broker(*full)
    async with await connect(broker) as client:
        for n in range(3):
            await client.publish("q", n)
        with pytest.raises(QueueFullError):
            await client.publish("q", "refused")
        broker.kill()

    restarted = start_broker(*full)
    async with await connect(restarted) as client:
        with pytest.raises(QueueFullError):
            await client.publish("q", "refused")
    restarted.kill()

    # A lower limit than what is stored must not strand or drop anything.
    lowered = start_broker("--max-queue-messages", "1")
    async with await connect(lowered):
        pass
    lowered.kill()
    assert bodies(await recovered(start_broker())) == [0, 1, 2]
