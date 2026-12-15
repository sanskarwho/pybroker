"""Write-ahead log writer: batching, fsync policies, segments and failure, on a temp dir."""

from __future__ import annotations

import asyncio
import os
import threading
from collections.abc import AsyncIterator, Awaitable, Callable
from pathlib import Path

import pytest

from pybroker.config import FsyncPolicy
from pybroker.storage import (
    AckRecord,
    AddRecord,
    DeliveredRecord,
    MoveRecord,
    Record,
    StorageError,
    WriteAheadLog,
    read_segment,
    segment_name,
)

TIMEOUT = 5.0


class FakeFsync:
    """Counts fsyncs, can be slowed down, held, or made to fail."""

    def __init__(self) -> None:
        self.calls = 0
        self.delay = 0.0
        self.gate = threading.Event()
        self.gate.set()
        self.fail_after: int | None = None

    def __call__(self, fd: int) -> None:
        self.gate.wait(TIMEOUT)
        if self.fail_after is not None and self.calls >= self.fail_after:
            raise OSError(5, "simulated I/O error")
        self.calls += 1
        if self.delay:
            threading.Event().wait(self.delay)
        os.fsync(fd)


MakeLog = Callable[..., Awaitable[WriteAheadLog]]


@pytest.fixture
def fsync() -> FakeFsync:
    return FakeFsync()


@pytest.fixture
async def make_log(tmp_path: Path, fsync: FakeFsync) -> AsyncIterator[MakeLog]:
    logs: list[WriteAheadLog] = []

    async def _make(
        policy: FsyncPolicy = "always", segment_bytes: int = 1 << 20, interval: float = 0.005
    ) -> WriteAheadLog:
        log = WriteAheadLog(
            tmp_path,
            first_segment=1,
            policy=policy,
            fsync_interval=interval,
            segment_bytes=segment_bytes,
            fsync=fsync,
        )
        await log.start()
        logs.append(log)
        return log

    yield _make
    fsync.gate.set()
    for log in logs:
        async with asyncio.timeout(TIMEOUT):
            await log.close()


def records_on_disk(directory: Path) -> list[Record]:
    paths = sorted(directory.glob("*.seg"))
    return [r for p in paths for r in read_segment(p, last=False).records]


def add(n: int) -> AddRecord:
    return AddRecord(f"m{n}", "q", {"n": n})


async def test_written_records_can_be_read_back(make_log: MakeLog, tmp_path: Path) -> None:
    log = await make_log()
    await log.write(add(1))
    log.delivered("m1")
    await log.write(AckRecord("m1"))
    assert records_on_disk(tmp_path) == [add(1), DeliveredRecord("m1"), AckRecord("m1")]


async def test_always_waits_for_the_fsync(make_log: MakeLog, fsync: FakeFsync) -> None:
    log = await make_log("always")
    fsync.gate.clear()
    writing = asyncio.create_task(log.write(add(1)))
    await asyncio.sleep(0.05)
    assert not writing.done()  # written to the OS, but not yet on disk
    fsync.gate.set()
    async with asyncio.timeout(TIMEOUT):
        await writing


async def test_concurrent_writes_share_fsyncs(make_log: MakeLog, fsync: FakeFsync) -> None:
    log = await make_log("always")
    fsync.delay = 0.01  # a slow disk: writes pile up behind each fsync
    before = fsync.calls
    async with asyncio.timeout(TIMEOUT):
        await asyncio.gather(*(log.write(add(n)) for n in range(50)))
    assert fsync.calls - before < 10


async def test_batch_does_not_wait_for_the_fsync(make_log: MakeLog, fsync: FakeFsync) -> None:
    log = await make_log("batch", interval=0.05)
    await asyncio.sleep(0.06)  # let the interval since start-up pass
    fsync.gate.clear()
    async with asyncio.timeout(1.0):
        await log.write(add(1))  # returns although fsync is held
    fsync.gate.set()


async def test_batch_fsyncs_within_the_interval(make_log: MakeLog, fsync: FakeFsync) -> None:
    log = await make_log("batch", interval=0.02)
    before = fsync.calls
    await log.write(add(1))
    async with asyncio.timeout(TIMEOUT):
        while fsync.calls == before:
            await asyncio.sleep(0.005)


async def test_never_fsyncs_only_when_closing(make_log: MakeLog, fsync: FakeFsync) -> None:
    log = await make_log("never")
    before = fsync.calls
    for n in range(5):
        await log.write(add(n))
    await asyncio.sleep(0.05)
    assert fsync.calls == before
    await log.close()
    assert fsync.calls == before + 1


async def test_full_segments_roll_over(make_log: MakeLog, tmp_path: Path) -> None:
    log = await make_log(segment_bytes=200)
    for n in range(20):
        await log.write(add(n))
    assert len(list(tmp_path.glob("*.seg"))) > 3
    assert records_on_disk(tmp_path) == [add(n) for n in range(20)]
    assert (tmp_path / segment_name(log.segment)).exists()


async def test_close_writes_what_nobody_waited_for(make_log: MakeLog, tmp_path: Path) -> None:
    log = await make_log("never")
    log.delivered("m1")
    await log.close()
    assert records_on_disk(tmp_path) == [DeliveredRecord("m1")]


# --- failure ------------------------------------------------------------------------


async def test_a_failed_fsync_fails_the_log_for_good(make_log: MakeLog, fsync: FakeFsync) -> None:
    log = await make_log("always")
    fsync.fail_after = fsync.calls  # the next fsync fails
    with pytest.raises(StorageError, match="simulated"):
        async with asyncio.timeout(TIMEOUT):
            await log.write(add(1))
    assert log.broken.is_set()
    with pytest.raises(StorageError):
        log.append(add(2))
    log.delivered("m1")  # best effort: never raises, even now


async def test_every_waiting_write_fails_together(make_log: MakeLog, fsync: FakeFsync) -> None:
    log = await make_log("always")
    fsync.fail_after = fsync.calls
    results = await asyncio.gather(*(log.write(add(n)) for n in range(5)), return_exceptions=True)
    assert all(isinstance(r, StorageError) for r in results)


async def test_a_cancelled_waiter_does_not_disturb_others(
    make_log: MakeLog, fsync: FakeFsync
) -> None:
    log = await make_log("always")
    fsync.gate.clear()
    first = asyncio.create_task(log.write(add(1)))
    second = asyncio.create_task(log.write(add(2)))
    await asyncio.sleep(0.01)
    first.cancel()
    fsync.gate.set()
    async with asyncio.timeout(TIMEOUT):
        await second


async def test_flush_waits_for_records_nobody_waited_for(
    make_log: MakeLog, fsync: FakeFsync, tmp_path: Path
) -> None:
    log = await make_log("always")
    fsync.gate.clear()
    log.moved("m1", "q.dlq")
    flushing = asyncio.create_task(log.flush())
    await asyncio.sleep(0.05)
    assert not flushing.done()
    fsync.gate.set()
    async with asyncio.timeout(TIMEOUT):
        await flushing
    assert records_on_disk(tmp_path) == [MoveRecord("m1", "q.dlq")]


async def test_flush_fails_once_the_log_has_failed(make_log: MakeLog, fsync: FakeFsync) -> None:
    log = await make_log("always")
    fsync.fail_after = fsync.calls
    with pytest.raises(StorageError):
        await log.write(add(1))
    log.moved("m1", "q.dlq")  # dropped, so a flush must not claim it is safe
    with pytest.raises(StorageError):
        await log.flush()


async def test_appending_after_close_is_refused(make_log: MakeLog) -> None:
    log = await make_log()
    await log.close()
    with pytest.raises(StorageError, match="closed"):
        log.append(add(1))
