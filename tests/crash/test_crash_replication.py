"""Kill primaries and followers, promote the follower, and check nothing confirmed is lost."""

from __future__ import annotations

import asyncio
import random
from collections.abc import Callable, Iterator
from pathlib import Path

import pytest
from broker_process import (
    TIMEOUT,
    BrokerProcess,
    bodies,
    connect,
    died_at_failpoint,
    recovered,
)
from test_random_kills import ROUNDS, SEED, Told, drain, one_round

pytestmark = pytest.mark.crash

StartIn = Callable[..., BrokerProcess]


@pytest.fixture
def start_in(tmp_path: Path) -> Iterator[StartIn]:
    """Start a broker on the data directory with the name given."""
    processes: list[BrokerProcess] = []

    def _start(name: str, *args: str, failpoint: str | None = None) -> BrokerProcess:
        processes.append(BrokerProcess(tmp_path / name, failpoint, args))
        return processes[-1]

    yield _start
    for process in processes:
        if process.process.poll() is None:
            process.kill()


async def following(primary: BrokerProcess) -> None:
    """Wait until the primary has a follower in sync."""
    async with await connect(primary) as client, asyncio.timeout(TIMEOUT):
        while (await client.stats())["replicas"] != 1:
            await asyncio.sleep(0.02)


@pytest.mark.parametrize(
    ("failpoint", "expected"),
    [("follower.before_commit", [1]), ("follower.after_commit", [1, 2])],
)
async def test_a_follower_killed_while_replacing_its_log_has_the_old_or_the_new_one(
    start_in: StartIn, failpoint: str, expected: list[int]
) -> None:
    primary = start_in("a", "--replicas", "0")
    address = f"127.0.0.1:{await asyncio.to_thread(primary.port)}"
    follower = start_in("b", "--follow", address)
    async with await connect(primary) as client:
        await client.publish("q", 1)
        await following(primary)
        follower.kill()
        await client.publish("q", 2)
    await died_at_failpoint(start_in("b", "--follow", address, failpoint=failpoint))

    promoted = start_in("b")
    assert bodies(await recovered(promoted)) == expected
    assert not list((promoted.data_dir / "wal").glob("*.tmp"))


async def test_failing_over_again_and_again_loses_nothing_confirmed(start_in: StartIn) -> None:
    print(f"PYBROKER_KILL_SEED={SEED}")
    rng = random.Random(SEED)
    told = Told()
    options = ("--segment-bytes", "20000", "--compact-after", "2", "--retry-base", "0.05")
    primary_dir, follower_dir = "a", "b"
    for _ in range(ROUNDS):
        primary = start_in(primary_dir, "--replicas", "1", *options)
        address = f"127.0.0.1:{await asyncio.to_thread(primary.port)}"
        follower = start_in(follower_dir, "--follow", address, *options)
        await following(primary)
        await one_round(primary, told, rng)  # kills the primary under load
        await asyncio.to_thread(follower.kill)
        # The follower takes over, and the old primary comes back as its follower.
        primary_dir, follower_dir = follower_dir, primary_dir

    left = await drain(start_in(primary_dir, *options), told)
    # Acks are not waited for, so acked messages may come back. Nothing may be missing.
    lost = told.published - told.acked - told.maybe_acked - left
    print(f"{len(told.published)} published, {len(told.came_back)} acked ones came back")
    assert not lost, f"{len(lost)} confirmed messages are gone, such as {min(lost, key=str)}"
    assert told.published and told.acked, "the load never got going, so nothing was tested"
