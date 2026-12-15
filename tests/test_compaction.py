"""Log compaction: what it keeps, crashes at each step, and running beside the writer."""

from __future__ import annotations

import asyncio
import shutil
import tempfile
import threading
from collections.abc import Sequence
from pathlib import Path

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from pybroker.compaction import Compactor, Step, compact
from pybroker.queues import Message
from pybroker.storage import (
    SEGMENT_HEADER,
    AckRecord,
    AddRecord,
    BindRecord,
    CorruptLogError,
    DeliveredRecord,
    FanoutRecord,
    MoveRecord,
    Record,
    SegmentFile,
    UnbindRecord,
    WriteAheadLog,
    encode_record,
    list_segment_files,
    range_name,
    read_segment,
    recover,
    segment_name,
)

TIMEOUT = 5.0
STEPS = ["compact.before_commit", "compact.after_commit", "compact.while_deleting"]


def write_segments(directory: Path, segments: Sequence[Sequence[Record]]) -> list[SegmentFile]:
    directory.mkdir(parents=True, exist_ok=True)
    files = []
    for number, records in enumerate(segments, start=1):
        path = directory / segment_name(number)
        path.write_bytes(SEGMENT_HEADER + b"".join(encode_record(r) for r in records))
        files.append(SegmentFile(number, number, path))
    return files


def add(n: int) -> AddRecord:
    return AddRecord(f"m{n}", "q", {"n": n})


def message(n: int, attempt: int = 0) -> Message:
    return Message(id=f"m{n}", queue="q", body={"n": n}, attempt=attempt)


HISTORY = [
    [add(1), add(2), DeliveredRecord("m1"), add(3)],
    [AckRecord("m2"), DeliveredRecord("m1"), add(4), DeliveredRecord("m3")],
    [AckRecord("m3"), add(5)],
    [AckRecord("m4"), DeliveredRecord("m5")],  # stands for the active segment
]
EXPECTED = [message(1, attempt=2), message(5, attempt=1)]


def test_compaction_keeps_only_what_is_live(tmp_path: Path) -> None:
    files = write_segments(tmp_path, HISTORY)
    output = compact(files[:3])
    assert output.path.name == range_name(1, 3)
    assert sorted(p.name for p in tmp_path.iterdir()) == [range_name(1, 3), segment_name(4)]
    records = list_records(output)
    # m4's ACK is in the segment that was not compacted, so its ADD must stay.
    assert records == [
        add(1),
        DeliveredRecord("m1"),
        DeliveredRecord("m1"),
        add(4),
        add(5),
    ]
    assert recover(tmp_path).messages == EXPECTED


def list_records(file: SegmentFile) -> list[Record]:
    return read_segment(file.path, last=False).records


def test_compacting_a_compacted_file_again(tmp_path: Path) -> None:
    files = write_segments(tmp_path, HISTORY)
    first = compact(files[:2])
    second = compact([first, files[2], files[3]])
    assert second.path.name == range_name(1, 4)
    assert [p.name for p in tmp_path.iterdir()] == [range_name(1, 4)]
    assert recover(tmp_path).messages == EXPECTED


def test_everything_acked_leaves_an_empty_file(tmp_path: Path) -> None:
    files = write_segments(tmp_path, [[add(1)], [AckRecord("m1")]])
    output = compact(files)
    assert list_records(output) == []
    assert recover(tmp_path).messages == []


# --- crash at each step -------------------------------------------------------------


class SimulatedCrash(Exception):
    pass


def crash_at(name: str) -> Step:
    def step(reached: str) -> None:
        if reached == name:
            raise SimulatedCrash(name)

    return step


@pytest.mark.parametrize("name", STEPS)
def test_a_crash_at_any_step_loses_nothing(tmp_path: Path, name: str) -> None:
    files = write_segments(tmp_path, HISTORY)
    with pytest.raises(SimulatedCrash):
        compact(files[:3], step=crash_at(name))
    recovery = recover(tmp_path)
    assert recovery.messages == EXPECTED
    names = sorted(p.name for p in tmp_path.iterdir())
    if name == "compact.before_commit":
        # Not committed: the temporary file is gone, the inputs are the log.
        assert names == [segment_name(n) for n in range(1, 5)]
    else:
        # Committed: recovery deleted the inputs the output supersedes.
        assert names == [range_name(1, 3), segment_name(4)]
    assert recover(tmp_path).messages == EXPECTED  # and again: recovery is repeatable


def test_a_torn_temporary_file_is_deleted(tmp_path: Path) -> None:
    write_segments(tmp_path, HISTORY)
    temporary = tmp_path / (range_name(1, 3) + ".tmp")
    temporary.write_bytes(SEGMENT_HEADER + encode_record(add(1))[:5])
    assert recover(tmp_path).messages == EXPECTED
    assert not temporary.exists()


def test_a_failure_before_the_commit_leaves_the_inputs(tmp_path: Path) -> None:
    files = write_segments(tmp_path, HISTORY)

    def disk_full(reached: str) -> None:
        if reached == "compact.before_commit":
            raise OSError(28, "No space left on device")

    with pytest.raises(OSError):
        compact(files[:3], step=disk_full)
    assert sorted(p.name for p in tmp_path.iterdir()) == [segment_name(n) for n in range(1, 5)]


def test_overlapping_ranges_are_corruption(tmp_path: Path) -> None:
    write_segments(tmp_path, [[add(1)]])
    (tmp_path / range_name(1, 3)).write_bytes(SEGMENT_HEADER)
    (tmp_path / range_name(2, 4)).write_bytes(SEGMENT_HEADER)
    with pytest.raises(CorruptLogError, match="overlap"):
        recover(tmp_path)


# --- compaction never changes what recovery returns ---------------------------------


@st.composite
def histories(draw: st.DrawFn) -> list[list[Record]]:
    """Valid histories: ACK, DELIVERED and MOVE only for messages added before."""
    records: list[Record] = []
    live: list[str] = []
    for n in range(draw(st.integers(0, 30))):
        kind = draw(st.sampled_from(["add", "fanout", "deliver", "ack", "move", "bind"]))
        if kind == "bind":
            binding = draw(st.sampled_from([BindRecord, UnbindRecord]))
            records.append(binding(draw(st.sampled_from(["a", "b"])), "x.*"))
            continue
        if kind == "fanout":
            copies = ((f"m{n}", "a"), (f"m{n}b", "b"))
            records.append(FanoutRecord("x.y", n, copies))
            live.extend(message_id for message_id, _ in copies)
            continue
        if kind == "add" or not live:
            due = draw(st.none() | st.integers(0, 2**45))
            records.append(AddRecord(f"m{n}", draw(st.sampled_from(["a", "b"])), n, due))
            live.append(f"m{n}")
        elif kind == "deliver":
            records.append(DeliveredRecord(draw(st.sampled_from(live))))
        elif kind == "move":
            records.append(MoveRecord(draw(st.sampled_from(live)), "dlq"))
        else:
            message_id = draw(st.sampled_from(live))
            live.remove(message_id)
            records.append(AckRecord(message_id))
    cuts = sorted(draw(st.lists(st.integers(0, len(records)), min_size=1, max_size=5)))
    bounds = [0, *cuts, len(records)]
    return [records[a:b] for a, b in zip(bounds, bounds[1:], strict=False)]


@settings(max_examples=60, deadline=None)
@given(histories(), st.data())
def test_compaction_does_not_change_what_recovery_returns(
    segments: list[list[Record]], data: st.DataObject
) -> None:
    with tempfile.TemporaryDirectory() as root:
        original, compacted = Path(root, "original"), Path(root, "compacted")
        write_segments(original, segments)
        files = write_segments(compacted, segments)
        sealed = files[:-1]  # the last one stands for the active segment
        if len(sealed) >= 1:
            upto = data.draw(st.integers(1, len(sealed)))
            compact(sealed[:upto])
        after, before = recover(compacted), recover(original)
        assert (after.messages, after.bindings) == (before.messages, before.bindings)
        shutil.rmtree(root, ignore_errors=True)


# --- running beside the writer ------------------------------------------------------


async def make_log(directory: Path) -> WriteAheadLog:
    log = WriteAheadLog(
        directory, first_segment=1, policy="always", fsync_interval=0.005, segment_bytes=150
    )
    await log.start()
    return log


async def test_the_compactor_runs_as_segments_are_sealed(tmp_path: Path) -> None:
    log = await make_log(tmp_path)
    compactor = Compactor(log, min_files=3)
    for n in range(40):
        await log.write(add(n))
        if n % 2:
            await log.write(AckRecord(f"m{n}"))
    async with asyncio.timeout(TIMEOUT):
        while compactor.compactions == 0:
            await asyncio.sleep(0.01)
    await compactor.close()
    await log.close()
    assert compactor.compactions >= 1
    assert log.sealed[0].first == 1 and log.sealed[0].last > 1  # the oldest is a compacted range
    files, _, _ = list_segment_files(tmp_path)
    assert [f.path for f in files[:-1]] == [f.path for f in log.sealed]
    assert recover(tmp_path).messages == [message(n) for n in range(0, 40, 2)]


async def test_writes_carry_on_while_compaction_runs(tmp_path: Path) -> None:
    log = await make_log(tmp_path)
    held, release = threading.Event(), threading.Event()

    def hold(reached: str) -> None:
        if reached == "compact.before_commit":
            held.set()
            release.wait(TIMEOUT)

    compactor = Compactor(log, min_files=2, step=hold)
    n = 0
    async with asyncio.timeout(TIMEOUT):
        while not held.is_set():
            await log.write(add(n))
            n += 1
            await asyncio.sleep(0)
        for _ in range(20):  # compaction is stuck mid-way; publishes are not
            await log.write(add(n))
            n += 1
    release.set()
    await compactor.close()
    await log.close()
    assert recover(tmp_path).messages == [message(i) for i in range(n)]


async def test_a_failed_compaction_is_retried_later(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    log = await make_log(tmp_path)
    failures = []

    def fail_once(reached: str) -> None:
        if reached == "compact.before_commit" and not failures:
            failures.append(reached)
            raise OSError(28, "No space left on device")

    compactor = Compactor(log, min_files=2, step=fail_once)
    n = 0
    async with asyncio.timeout(TIMEOUT):
        while compactor.compactions == 0:
            await log.write(add(n))
            n += 1
            await asyncio.sleep(0)
    await compactor.close()
    await log.close()
    assert failures and "compaction failed" in caplog.text
    assert not list(tmp_path.glob("*.tmp"))
    assert recover(tmp_path).messages == [message(i) for i in range(n)]


async def test_segments_sealed_during_a_compaction_are_compacted_after_it(
    tmp_path: Path,
) -> None:
    log = await make_log(tmp_path)
    held, release = threading.Event(), threading.Event()

    def hold_first(reached: str) -> None:
        if reached == "compact.before_commit" and not held.is_set():
            held.set()
            release.wait(TIMEOUT)

    compactor = Compactor(log, min_files=2, step=hold_first)
    n = 0
    async with asyncio.timeout(TIMEOUT):
        while not held.is_set():
            await log.write(add(n))
            n += 1
            await asyncio.sleep(0)
        sealed = len(log.sealed)
        while len(log.sealed) < sealed + 2:  # seal more while the first one is stuck
            await log.write(add(n))
            n += 1
        release.set()
        # No more writes, so no more seals: the follow-up must start by itself.
        while compactor.compactions < 2:
            await asyncio.sleep(0.01)
    await compactor.close()
    await log.close()
    assert len(log.sealed) == 1
