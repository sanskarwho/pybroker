"""Kill the broker while a message published with a delay is waiting."""

from __future__ import annotations

import asyncio
import time

import pytest
from broker_process import TIMEOUT, StartBroker, connect

pytestmark = pytest.mark.crash


async def test_a_delayed_message_survives_and_keeps_its_time(start_broker: StartBroker) -> None:
    broker = start_broker()
    async with await connect(broker) as client:
        published = time.monotonic()
        await client.publish("q", "later", delay=4)
        await client.publish("q", "soon", delay=0.001)
        broker.kill()

    async with await connect(start_broker()) as client:
        subscription = await client.subscribe("q")
        async with asyncio.timeout(TIMEOUT):
            # "soon" fell due while the broker was down, so it is ready at once.
            assert (await anext(subscription)).body == "soon"
            message = await anext(subscription)
        waited = time.monotonic() - published
        assert (message.body, message.attempt) == ("later", 1)
        # Neither early nor starting its 4 seconds again after the restart.
        assert 3.9 <= waited < 7.5
