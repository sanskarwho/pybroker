"""Kill the broker at every row of the crash table, restart it, check what survived.

The rule under test: nothing a producer got an OK for is lost, and nothing a
consumer got an OK for its ACK comes back. A command that got no reply may
or may not have happened, and either outcome is allowed.

Every check after a restart uses a marker: publish one more message, then
read the queue until the marker arrives. Queues are first-in, first-out, so
what comes before the marker is exactly what the broker recovered.
"""

from __future__ import annotations

import asyncio

import pytest
from broker_process import BrokerProcess, StartBroker

from pybroker._failpoints import EXIT_CODE
from pybroker.client import Client, Message, OutcomeUnknownError
from pybroker.protocol import JsonValue
from pybroker.storage import (
    SEGMENT_HEADER,
    WAL_DIRECTORY,
    AddRecord,
    encode_record,
    segment_name,
)

pytestmark = pytest.mark.crash

TIMEOUT = 10.0
MARKER = "marker"


async def connect(broker: BrokerProcess) -> Client:
    port = await asyncio.to_thread(broker.port)
    return await Client.connect("127.0.0.1", port)


async def recovered(broker: BrokerProcess, queue: str = "q") -> list[Message]:
    """Everything waiting on ``queue`` after a restart, acked as it is read."""
    messages = []
    async with await connect(broker) as client:
        await client.publish(queue, MARKER)
        subscription = await client.subscribe(queue)
        async with asyncio.timeout(TIMEOUT):
            async for message in subscription:
                await message.ack()
                if message.body == MARKER:
                    break
                messages.append(message)
    return messages


def bodies(messages: list[Message]) -> list[JsonValue]:
    return [m.body for m in messages]


async def died_at_failpoint(broker: BrokerProcess) -> None:
    assert await asyncio.to_thread(broker.exit_code) == EXIT_CODE, broker.output


# --- PUBLISH ------------------------------------------------------------------------


async def test_crash_before_the_add_is_written(start_broker: StartBroker) -> None:
    broker = start_broker(failpoint="publish.before_add")
    async with await connect(broker) as client:
        with pytest.raises(OutcomeUnknownError):
            await client.publish("q", "lost")
    await died_at_failpoint(broker)

    assert await recovered(start_broker()) == []  # never stored; the producer retries


async def test_crash_during_the_add_write(start_broker: StartBroker) -> None:
    broker = start_broker(failpoint="wal.torn_write")
    async with await connect(broker) as client:
        with pytest.raises(OutcomeUnknownError):
            await client.publish("q", "torn")
    await died_at_failpoint(broker)

    restarted = start_broker()
    assert await recovered(restarted) == []
    assert "torn record" in restarted.output  # the half record was found and cut off


async def test_crash_after_the_add_is_durable_before_the_ok(start_broker: StartBroker) -> None:
    broker = start_broker(failpoint="publish.after_add")
    async with await connect(broker) as client:
        with pytest.raises(OutcomeUnknownError):
            await client.publish("q", "stored")
    await died_at_failpoint(broker)

    # No OK, but stored: if the producer retries, this is the allowed duplicate.
    assert bodies(await recovered(start_broker())) == ["stored"]


async def test_crash_after_the_ok_before_delivery(start_broker: StartBroker) -> None:
    broker = start_broker()
    async with await connect(broker) as client:
        for n in range(20):
            await client.publish("q", n)
    broker.kill()

    assert bodies(await recovered(start_broker())) == list(range(20))


# --- delivery and ACK ---------------------------------------------------------------


async def test_crash_after_delivery_before_the_ack(start_broker: StartBroker) -> None:
    """Covers two rows: the consumer has the message, or has done the work, and
    the broker dies before an ACK arrives. The broker cannot tell them apart."""
    broker = start_broker()
    async with await connect(broker) as client:
        message_id = await client.publish("q", "work")
        subscription = await client.subscribe("q")
        async with asyncio.timeout(TIMEOUT):
            first = await anext(subscription)
        assert first.attempt == 1
        # The DELIVERED record is best effort: written within moments, not
        # before the DELIVER. Give the writer that moment before the kill.
        await asyncio.sleep(0.2)
        broker.kill()

    again = await recovered(start_broker())
    assert [(m.id, m.body, m.attempt) for m in again] == [(message_id, "work", 2)]


async def test_crash_after_the_ack_record_before_its_ok(start_broker: StartBroker) -> None:
    broker = start_broker(failpoint="ack.after_record")
    async with await connect(broker) as client:
        await client.publish("q", "done")
        subscription = await client.subscribe("q")
        async with asyncio.timeout(TIMEOUT):
            message = await anext(subscription)
        with pytest.raises(OutcomeUnknownError):
            await message.ack()
    await died_at_failpoint(broker)

    assert await recovered(start_broker()) == []  # the ACK record made it gone for good


async def test_crash_after_the_ok_for_an_ack(start_broker: StartBroker) -> None:
    broker = start_broker()
    async with await connect(broker) as client:
        await client.publish("q", "done")
        await client.publish("q", "pending")
        subscription = await client.subscribe("q", prefetch=1)
        async with asyncio.timeout(TIMEOUT):
            message = await anext(subscription)
        assert await message.ack()
        broker.kill()

    assert bodies(await recovered(start_broker())) == ["pending"]


# --- power loss ---------------------------------------------------------------------


async def test_power_loss_with_fsync_always_loses_nothing_acknowledged(
    start_broker: StartBroker,
) -> None:
    broker = start_broker("--fsync", "always", failpoint="wal.powerloss:4")
    async with await connect(broker) as client:
        for n in range(3):
            await client.publish("q", n)
        with pytest.raises(OutcomeUnknownError):
            await client.publish("q", "unsynced")
    await died_at_failpoint(broker)

    assert bodies(await recovered(start_broker())) == [0, 1, 2]


async def test_power_loss_with_fsync_batch_can_lose_acknowledged_messages(
    start_broker: StartBroker,
) -> None:
    """The documented cost of "batch": an OK means written to the OS, not to disk."""
    broker = start_broker("--fsync", "batch", "--fsync-interval", "60", failpoint="wal.powerloss:4")
    async with await connect(broker) as client:
        for n in range(3):
            await client.publish("q", n)  # each one got an OK
        with pytest.raises(OutcomeUnknownError):
            await client.publish("q", "unsynced")
    await died_at_failpoint(broker)

    assert await recovered(start_broker()) == []


# --- refusing to start --------------------------------------------------------------


async def test_a_log_damaged_in_the_middle_is_refused(start_broker: StartBroker) -> None:
    broker = start_broker()
    async with await connect(broker) as client:
        await client.publish("q", "safe")
    broker.kill()
    wal = broker.data_dir / WAL_DIRECTORY
    record = encode_record(AddRecord("x", "q", 1))
    damaged = bytearray(record)
    damaged[-1] ^= 0x01
    (wal / segment_name(99)).write_bytes(SEGMENT_HEADER + bytes(damaged) + record)

    refused = start_broker()
    assert await asyncio.to_thread(refused.exit_code) == 2
    assert "damaged" in refused.output


async def test_a_second_broker_on_the_same_directory_is_refused(
    start_broker: StartBroker,
) -> None:
    first = start_broker()
    await asyncio.to_thread(first.port)
    second = start_broker()
    assert await asyncio.to_thread(second.exit_code) == 2
    assert "in use" in second.output
