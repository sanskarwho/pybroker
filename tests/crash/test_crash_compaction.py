"""Kill the broker in the middle of compacting its log, restart it, check nothing was lost.

The broker runs with tiny segments, so a short workload seals many of them and
compaction runs again and again while publishes and acks keep coming. The
workload uses two queues: "keep" is never consumed, and every message on
"done" is consumed and acked straight away, so compaction has both live and
acked messages to sort out.
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field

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

from pybroker.client import ConnectionLostError
from pybroker.storage import WAL_DIRECTORY

pytestmark = pytest.mark.crash

SMALL_LOG = ("--segment-bytes", "512", "--compact-after", "2")


@dataclass
class Outcome:
    """What the workload's client was told before the broker died."""

    kept: list[int] = field(default_factory=list)  # "keep" publishes that got an OK
    maybe_kept: int | None = None  # the "keep" publish that got no reply, if any
    published: set[str] = field(default_factory=set)  # "done" ids that got an OK
    acked: set[str] = field(default_factory=set)  # "done" ids whose ACK got an OK
    maybe_acked: str | None = None  # the "done" id whose ACK got no reply, if any


async def workload(broker: BrokerProcess, rounds: int) -> Outcome:
    """Publish and ack until ``rounds`` are done or the broker dies."""
    outcome = Outcome()
    client = await connect(broker)
    try:
        subscription = await client.subscribe("done", prefetch=1)
        for n in range(rounds):
            outcome.maybe_kept = n
            await client.publish("keep", n)
            outcome.kept.append(n)
            outcome.maybe_kept = None
            outcome.published.add(await client.publish("done", n))
            async with asyncio.timeout(TIMEOUT):
                message = await anext(subscription)
            outcome.maybe_acked = message.id
            if await message.ack():
                outcome.acked.add(message.id)
            outcome.maybe_acked = None
    except ConnectionLostError:  # includes OutcomeUnknownError: the broker died
        pass
    finally:
        await client.close()
    return outcome


async def check(restarted: BrokerProcess, outcome: Outcome) -> None:
    kept = bodies(await recovered(restarted, "keep"))
    assert kept in (outcome.kept, [*outcome.kept, outcome.maybe_kept])
    done = {m.id for m in await recovered(restarted, "done")}
    assert not done & outcome.acked, "an acked message came back"
    owed = outcome.published - outcome.acked - {outcome.maybe_acked}
    assert owed <= done, "a published message that was never acked was lost"


@pytest.mark.parametrize(
    "failpoint",
    [
        "compact.torn_temporary",
        "compact.before_commit",
        "compact.after_commit",
        "compact.while_deleting",
    ],
)
async def test_a_crash_during_compaction_loses_nothing(
    start_broker: StartBroker, failpoint: str
) -> None:
    # The second compaction, so the inputs include an earlier compacted file.
    broker = start_broker(*SMALL_LOG, failpoint=f"{failpoint}:2")
    outcome = await workload(broker, rounds=500)
    await died_at_failpoint(broker)
    assert outcome.kept, "the broker died before the workload got going"

    # Not compacting itself: a .tmp file of its own would look like a leftover.
    restarted = start_broker("--compact-after", "0")
    await check(restarted, outcome)
    wal = restarted.data_dir / WAL_DIRECTORY
    assert not list(wal.glob("*.tmp")), "recovery left a temporary file behind"


async def test_compaction_keeps_the_log_small(start_broker: StartBroker) -> None:
    broker = start_broker(*SMALL_LOG)
    outcome = await workload(broker, rounds=60)
    assert len(outcome.kept) == 60
    wal = broker.data_dir / WAL_DIRECTORY
    # 60 rounds write about 15 KiB: some 30 segments without compaction.
    async with asyncio.timeout(TIMEOUT):
        while len(list(wal.glob("*.seg"))) > 4:
            await asyncio.sleep(0.05)
    broker.kill()

    await check(start_broker(*SMALL_LOG), outcome)
