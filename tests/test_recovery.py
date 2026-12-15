"""Write-ahead log recovery and the data-directory lock, on a temp directory."""

from __future__ import annotations

import logging
from dataclasses import replace
from pathlib import Path

import pytest

from pybroker.config import BrokerConfig
from pybroker.queues import Message
from pybroker.storage import (
    SEGMENT_HEADER,
    WAL_DIRECTORY,
    AckRecord,
    AddRecord,
    CorruptLogError,
    DataDirectoryLockedError,
    DeliveredRecord,
    MoveRecord,
    Record,
    encode_record,
    open_log,
    recover,
    segment_name,
)


def write_segment(directory: Path, number: int, *records: Record, tail: bytes = b"") -> Path:
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / segment_name(number)
    path.write_bytes(SEGMENT_HEADER + b"".join(encode_record(r) for r in records) + tail)
    return path


def add(n: int, queue: str = "q") -> AddRecord:
    return AddRecord(f"m{n}", queue, {"n": n})


def message(n: int, queue: str = "q", attempt: int = 0) -> Message:
    return Message(id=f"m{n}", queue=queue, body={"n": n}, attempt=attempt)


def test_an_empty_directory_recovers_nothing(tmp_path: Path) -> None:
    recovery = recover(tmp_path / "wal")
    assert recovery.messages == []
    assert recovery.next_segment == 1


def test_acked_messages_are_left_out_and_order_is_kept(tmp_path: Path) -> None:
    write_segment(tmp_path, 1, add(1), add(2, "other"), add(3))
    write_segment(tmp_path, 2, AckRecord("m2"), add(4))
    recovery = recover(tmp_path)
    assert recovery.messages == [message(1), message(3), message(4)]
    assert recovery.next_segment == 3


def test_deliveries_become_attempt_counts(tmp_path: Path) -> None:
    write_segment(tmp_path, 1, add(1), DeliveredRecord("m1"), add(2))
    write_segment(tmp_path, 2, DeliveredRecord("m1"), DeliveredRecord("m2"))
    recovery = recover(tmp_path)
    assert recovery.messages == [message(1, attempt=2), message(2, attempt=1)]


def test_a_moved_message_is_only_on_its_new_queue(tmp_path: Path) -> None:
    write_segment(tmp_path, 1, add(1), DeliveredRecord("m1"), add(2, "q.dlq"), add(3))
    write_segment(tmp_path, 2, MoveRecord("m1", "q.dlq"), DeliveredRecord("m1"))
    assert recover(tmp_path).messages == [
        message(2, "q.dlq"),
        message(3),
        message(1, "q.dlq", attempt=1),  # at the back, and counted afresh
    ]


def test_a_move_of_an_unknown_message_is_ignored(tmp_path: Path) -> None:
    write_segment(tmp_path, 1, MoveRecord("gone", "q.dlq"), add(1))
    assert recover(tmp_path).messages == [message(1)]


def test_an_ack_without_its_add_is_ignored(tmp_path: Path) -> None:
    write_segment(tmp_path, 1, AckRecord("gone"), DeliveredRecord("gone"), add(1))
    assert recover(tmp_path).messages == [message(1)]


def test_a_torn_tail_is_cut_off_and_stays_cut_off(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    good = SEGMENT_HEADER + encode_record(add(1))
    path = write_segment(tmp_path, 1, add(1), tail=encode_record(add(2))[:10])
    with caplog.at_level(logging.WARNING):
        recovery = recover(tmp_path)
    assert recovery.messages == [message(1)]
    assert recovery.torn_bytes == 10
    assert "torn record" in caplog.text
    assert path.read_bytes() == good
    assert recover(tmp_path).torn_bytes == 0


def test_a_segment_torn_inside_its_header_is_removed(tmp_path: Path) -> None:
    write_segment(tmp_path, 1, add(1))
    (tmp_path / segment_name(2)).write_bytes(SEGMENT_HEADER[:4])
    recovery = recover(tmp_path)
    assert recovery.messages == [message(1)]
    assert not (tmp_path / segment_name(2)).exists()
    assert recovery.next_segment == 3  # never reuse a number


def test_empty_segments_are_removed(tmp_path: Path) -> None:
    write_segment(tmp_path, 1)
    write_segment(tmp_path, 2, add(1))
    write_segment(tmp_path, 3)
    recovery = recover(tmp_path)
    assert sorted(p.name for p in tmp_path.iterdir()) == [segment_name(2)]
    assert recovery.next_segment == 4


def test_corruption_changes_nothing_and_refuses(tmp_path: Path) -> None:
    damaged = bytearray(encode_record(add(2)))
    damaged[-2] ^= 0x10
    path = write_segment(tmp_path, 1, add(1), tail=bytes(damaged) + encode_record(add(3)))
    write_segment(tmp_path, 2, add(4), tail=b"\x00\x00")  # torn, but must not be repaired
    before = path.read_bytes(), (tmp_path / segment_name(2)).read_bytes()
    with pytest.raises(CorruptLogError, match=segment_name(1)):
        recover(tmp_path)
    assert (path.read_bytes(), (tmp_path / segment_name(2)).read_bytes()) == before


def test_a_torn_tail_in_an_older_segment_is_corruption(tmp_path: Path) -> None:
    write_segment(tmp_path, 1, add(1), tail=encode_record(add(2))[:7])
    write_segment(tmp_path, 2, add(3))
    with pytest.raises(CorruptLogError):
        recover(tmp_path)


def test_a_message_added_twice_is_corruption(tmp_path: Path) -> None:
    write_segment(tmp_path, 1, add(1), add(1))
    with pytest.raises(CorruptLogError, match="added twice"):
        recover(tmp_path)


def test_other_files_are_ignored(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    write_segment(tmp_path, 1, add(1))
    (tmp_path / "notes.txt").write_text("hi")
    with caplog.at_level(logging.WARNING):
        assert recover(tmp_path).messages == [message(1)]
    assert "notes.txt" in caplog.text


# --- open_log -----------------------------------------------------------------------


async def test_a_restart_recovers_what_was_written(config: BrokerConfig) -> None:
    log, recovery = await open_log(config)
    assert recovery.messages == []
    await log.write(add(1))
    await log.write(add(2))
    log.delivered("m2")
    await log.write(AckRecord("m1"))
    await log.close()

    log, recovery = await open_log(config)
    await log.close()
    assert recovery.messages == [message(2, attempt=1)]


async def test_each_start_writes_to_a_new_segment(config: BrokerConfig) -> None:
    log, _ = await open_log(config)
    await log.write(add(1))
    await log.close()
    log, recovery = await open_log(config)
    await log.close()
    assert recovery.next_segment == 2
    assert (config.data_dir / WAL_DIRECTORY / segment_name(2)).exists()


async def test_a_second_broker_on_the_same_directory_is_refused(config: BrokerConfig) -> None:
    log, _ = await open_log(config)
    try:
        with pytest.raises(DataDirectoryLockedError):
            await open_log(config)
    finally:
        await log.close()
    log, _ = await open_log(config)  # free again once the first one closed
    await log.close()


async def test_a_corrupt_log_releases_the_lock(config: BrokerConfig) -> None:
    write_segment(config.data_dir / WAL_DIRECTORY, 1, add(1), add(1))
    with pytest.raises(CorruptLogError):
        await open_log(config)
    (config.data_dir / WAL_DIRECTORY / segment_name(1)).unlink()
    log, _ = await open_log(replace(config))
    await log.close()
