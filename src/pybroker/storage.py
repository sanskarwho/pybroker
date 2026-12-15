"""Storage: makes messages survive crashes and restarts.

Responsibility:
    - Append-only write-ahead log: one record per event (a publish, an ack, ...),
      each with checksums, in numbered segment files (ADR 0009).
    - fsync according to ``BrokerConfig.fsync``.
    - Recovery: replay the log at start-up to rebuild the queues; cut off a torn
      last record, refuse to start on corruption anywhere else; finish the
      clean-up of a compaction the broker died in (ADR 0010).

Compaction itself is in ``compaction.py``; this module only knows how its
output is named and how to recover from it.

Knows nothing about the network. Tested on its own with a temp directory.

Record layout (all integers big-endian)::

    offset  size
         0     4  payload length
         4     1  record type (see ``RecordType``)
         5     4  CRC32 of bytes 0-4: can the length and type be trusted?
         9     4  CRC32 of the payload: can the data be trusted?
        13     n  payload: compact UTF-8 JSON

Each segment starts with an 8-byte header: ``PYBWAL`` and a 2-byte format version.

Why a bad record in the middle cannot be a torn write: payloads are JSON as
written by ``json.dumps``, which never emits a raw byte below 0x20 (control
characters are escaped). A valid header starts with a length below
``MAX_RECORD_BYTES``, so its first byte is 0x00-0x03 and its type byte is
0x01-0x07. So no valid record can be found inside a payload, and finding one
after a bad record means real records follow it: the damage is not at the end.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import re
import struct
import sys
import time
import zlib
from collections import deque
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass, field, replace
from enum import IntEnum
from pathlib import Path
from typing import TypeAlias

from pybroker import _failpoints
from pybroker.config import BrokerConfig, FsyncPolicy
from pybroker.protocol import JsonValue
from pybroker.queues import Message

if sys.platform == "win32":
    import msvcrt
else:
    import fcntl

logger = logging.getLogger(__name__)

SEGMENT_MAGIC = b"PYBWAL"
FORMAT_VERSION = 1
SEGMENT_HEADER = SEGMENT_MAGIC + FORMAT_VERSION.to_bytes(2, "big")

_RECORD_HEADER = struct.Struct(">IBII")  # length, type, header CRC, payload CRC
RECORD_HEADER_BYTES = _RECORD_HEADER.size  # 13
_CHECKED_HEADER_BYTES = 5  # length and type: what the header CRC covers

# A sanity cap, not a config value: the config can change between restarts, and
# recovery must still read what an older config wrote. 64 MiB is far above any
# frame the broker accepts.
MAX_RECORD_BYTES = 64 * 1024 * 1024


class CorruptLogError(Exception):
    """The log is damaged somewhere other than a torn last record.

    Recovery refuses to start rather than skip records: skipping could silently
    drop a message a producer was told is safe (ADR 0009).
    """


class RecordType(IntEnum):
    ADD = 1
    ACK = 2
    DELIVERED = 3
    MOVE = 4
    FANOUT = 5
    BIND = 6
    UNBIND = 7


@dataclass(frozen=True)
class AddRecord:
    """A message was published to ``queue``, not to be delivered before ``due_ms`` if set."""

    message_id: str
    queue: str
    body: JsonValue
    due_ms: int | None = None  # milliseconds since 1970
    topic: str | None = None


@dataclass(frozen=True)
class FanoutRecord:
    """A message was published to ``topic``: one copy, with its own id, per queue.

    One record, so a crash cannot leave the message on some of the queues only,
    and the body is written once however many queues there are (ADR 0014).
    """

    topic: str
    body: JsonValue
    copies: tuple[tuple[str, str], ...]  # (message id, queue)
    due_ms: int | None = None

    def adds(self) -> list[AddRecord]:
        """The same event as one record per copy."""
        return [
            AddRecord(message_id, queue, self.body, self.due_ms, self.topic)
            for message_id, queue in self.copies
        ]


@dataclass(frozen=True)
class BindRecord:
    """Topics matching ``pattern`` go to ``queue`` from here on."""

    queue: str
    pattern: str


@dataclass(frozen=True)
class UnbindRecord:
    """They no longer do."""

    queue: str
    pattern: str


@dataclass(frozen=True)
class AckRecord:
    """The message is finished with: acked, or nacked without requeue."""

    message_id: str


@dataclass(frozen=True)
class DeliveredRecord:
    """The message was handed to a consumer once more. Counts attempts across restarts."""

    message_id: str


@dataclass(frozen=True)
class MoveRecord:
    """The message now belongs to ``queue`` (a dead-letter queue), with no deliveries yet.

    One record, not an ADD and an ACK, so a crash cannot leave the message on
    both queues or on neither (ADR 0011).
    """

    message_id: str
    queue: str


Record: TypeAlias = (
    AddRecord | AckRecord | DeliveredRecord | MoveRecord | FanoutRecord | BindRecord | UnbindRecord
)


# --- encoding ---------------------------------------------------------------------


def _dumps(value: dict[str, JsonValue]) -> bytes:
    # Same rules as the wire: compact, UTF-8, no NaN. ensure_ascii=False still
    # escapes control characters, which the module docstring relies on.
    return json.dumps(value, separators=(",", ":"), ensure_ascii=False, allow_nan=False).encode()


def encode_record(record: Record) -> bytes:
    """The bytes of one record, header and payload."""
    if isinstance(record, AddRecord):
        kind = RecordType.ADD
        fields = {"id": record.message_id, "queue": record.queue, "body": record.body}
        if record.due_ms is not None:
            fields["due"] = record.due_ms
        if record.topic is not None:
            fields["topic"] = record.topic
        payload = _dumps(fields)
    elif isinstance(record, FanoutRecord):
        kind = RecordType.FANOUT
        copies: dict[str, JsonValue] = dict(record.copies)
        fields = {"topic": record.topic, "copies": copies, "body": record.body}
        if record.due_ms is not None:
            fields["due"] = record.due_ms
        payload = _dumps(fields)
    elif isinstance(record, BindRecord | UnbindRecord):
        kind = RecordType.BIND if isinstance(record, BindRecord) else RecordType.UNBIND
        payload = _dumps({"queue": record.queue, "pattern": record.pattern})
    elif isinstance(record, AckRecord):
        kind = RecordType.ACK
        payload = _dumps({"id": record.message_id})
    elif isinstance(record, MoveRecord):
        kind = RecordType.MOVE
        payload = _dumps({"id": record.message_id, "queue": record.queue})
    else:
        kind = RecordType.DELIVERED
        payload = _dumps({"id": record.message_id})
    if len(payload) > MAX_RECORD_BYTES:
        raise ValueError(f"record of {len(payload)} bytes exceeds {MAX_RECORD_BYTES}")
    checked = struct.pack(">IB", len(payload), kind)
    return checked + struct.pack(">II", zlib.crc32(checked), zlib.crc32(payload)) + payload


def _decode_payload(kind: int, payload: bytes) -> Record:
    """Turn a checksummed payload into a record. Raises ValueError if it makes no sense."""
    value = json.loads(payload.decode())
    if not isinstance(value, dict):
        raise ValueError("payload is not an object")
    if kind in (RecordType.BIND, RecordType.UNBIND):
        if set(value) != {"queue", "pattern"} or not _all_strings(value.values()):
            raise ValueError("bad BIND payload")
        binding = BindRecord if kind == RecordType.BIND else UnbindRecord
        return binding(value["queue"], value["pattern"])
    if kind in (RecordType.ADD, RecordType.FANOUT):
        # Absent when not used, and in logs written before they existed.
        due, topic = value.pop("due", None), value.pop("topic", None)
        if not (due is None or type(due) is int) or not (topic is None or isinstance(topic, str)):
            raise ValueError("bad ADD payload")
        if kind == RecordType.FANOUT:
            copies = value.get("copies")
            if (
                set(value) != {"copies", "body"}
                or topic is None
                or not isinstance(copies, dict)
                or not _all_strings(copies.values())
            ):
                raise ValueError("bad FANOUT payload")
            return FanoutRecord(topic, value["body"], tuple(copies.items()), due)
        if set(value) != {"id", "queue", "body"} or not _all_strings((value["id"], value["queue"])):
            raise ValueError("bad ADD payload")
        return AddRecord(value["id"], value["queue"], value["body"], due, topic)
    if not isinstance(value.get("id"), str):
        raise ValueError("no string id")
    if kind == RecordType.MOVE:
        if set(value) != {"id", "queue"} or not isinstance(value["queue"], str):
            raise ValueError("bad MOVE payload")
        return MoveRecord(value["id"], value["queue"])
    if set(value) != {"id"}:
        raise ValueError("unexpected fields")
    if kind == RecordType.ACK:
        return AckRecord(value["id"])
    if kind == RecordType.DELIVERED:
        return DeliveredRecord(value["id"])
    raise ValueError(f"unknown record type {kind}")


def _all_strings(values: Iterable[object]) -> bool:
    return all(isinstance(value, str) for value in values)


# --- reading ----------------------------------------------------------------------


def _record_end(data: bytes, offset: int) -> int | None:
    """Where the record at ``offset`` ends, if both its checksums are good, else None."""
    if len(data) - offset < RECORD_HEADER_BYTES:
        return None
    fields: tuple[int, int, int, int] = _RECORD_HEADER.unpack_from(data, offset)
    length, _kind, header_crc, payload_crc = fields
    if zlib.crc32(data[offset : offset + _CHECKED_HEADER_BYTES]) != header_crc:
        return None
    if length > MAX_RECORD_BYTES:
        return None
    end = offset + RECORD_HEADER_BYTES + length
    if end > len(data):
        return None
    if zlib.crc32(data[offset + RECORD_HEADER_BYTES : end]) != payload_crc:
        return None
    return end


def _valid_record_after(data: bytes, offset: int) -> int | None:
    """The offset of the first good record after ``offset``, or None.

    Checking a position costs one 5-byte CRC unless the header matches, so this
    is linear in the bytes scanned. It only runs on a log damaged by a crash.
    """
    for position in range(offset + 1, len(data) - RECORD_HEADER_BYTES + 1):
        if _record_end(data, position) is not None:
            return position
    return None


@dataclass(frozen=True)
class SegmentContents:
    """What one segment file holds."""

    records: list[Record]
    # Bytes up to the end of the last good record. Smaller than the file only
    # when the tail is torn; recovery truncates the file to this length.
    valid_bytes: int
    torn_bytes: int


def parse_segment(data: bytes, *, name: str, last: bool) -> SegmentContents:
    """Read the records of one segment, given its bytes.

    In the ``last`` segment, a bad record with no good record after it is a torn
    tail: the broker died while writing it. Anything else that is wrong raises
    CorruptLogError. A sealed segment (not ``last``) was fsynced before the next
    one was created, so it cannot have a torn tail.
    """
    if len(data) < len(SEGMENT_HEADER):
        if last and SEGMENT_HEADER.startswith(data):
            # Died while creating the file: nothing was ever written to it.
            return SegmentContents([], 0, len(data))
        raise CorruptLogError(f"{name}: too short for a segment header")
    if not data.startswith(SEGMENT_MAGIC):
        raise CorruptLogError(f"{name}: not a pybroker log segment")
    if data[: len(SEGMENT_HEADER)] != SEGMENT_HEADER:
        version = int.from_bytes(data[len(SEGMENT_MAGIC) : len(SEGMENT_HEADER)], "big")
        raise CorruptLogError(f"{name}: unsupported log format version {version}")

    records: list[Record] = []
    offset = len(SEGMENT_HEADER)
    while offset < len(data):
        end = _record_end(data, offset)
        if end is None:
            if last and _valid_record_after(data, offset) is None:
                return SegmentContents(records, offset, len(data) - offset)
            raise CorruptLogError(f"{name}: damaged record at byte {offset}")
        kind = data[offset + 4]
        try:
            records.append(_decode_payload(kind, data[offset + RECORD_HEADER_BYTES : end]))
        except (ValueError, UnicodeDecodeError) as exc:
            # The checksums matched, so these are the bytes we wrote: a bug or a
            # newer format, never a torn write.
            raise CorruptLogError(f"{name}: unreadable record at byte {offset}: {exc}") from exc
        offset = end
    return SegmentContents(records, offset, 0)


def read_segment(path: Path, *, last: bool) -> SegmentContents:
    """``parse_segment`` on a file. Reads it whole: segments are tens of MiB at most."""
    return parse_segment(path.read_bytes(), name=path.name, last=last)


# --- writing ----------------------------------------------------------------------

SEGMENT_SUFFIX = ".seg"
_O_BINARY: int = getattr(os, "O_BINARY", 0)  # Windows only: no newline translation


def segment_name(number: int) -> str:
    """Zero-padded so that sorting names sorts segments."""
    return f"{number:020d}{SEGMENT_SUFFIX}"


class StorageError(Exception):
    """The log cannot write any more, so no promise it makes can be kept.

    Raised by every waiting and every later command. The broker stops: after a
    failed fsync the operating system may have dropped the unwritten data, so
    trying again and "succeeding" could hide a loss (ADR 0009).
    """


class WriteAheadLog:
    """Appends records to segment files; one writer task does the file work.

    How a record becomes durable:

    1. ``append`` (on the event loop, never blocks) encodes the record, adds it
       to an in-memory batch and returns its sequence number.
    2. The writer task hands the whole batch to a worker thread, which writes it
       to the active segment, fsyncs if the policy says so, and starts a new
       segment if this one is full. One thread call at a time, so the files
       need no locks, and the event loop never waits on the disk.
    3. ``wait(seq)`` returns once record ``seq`` is as safe as the policy
       promises: fsynced ("always") or handed to the OS ("batch", "never").

    Under "batch" a write never waits for its own fsync, but one thread does all
    file work, so a write can queue behind an fsync that is already running.

    Group commit comes for free: records appended while a batch is being
    written and fsynced wait for the next round, and all of them share its
    single fsync.
    """

    def __init__(
        self,
        directory: Path,
        *,
        first_segment: int,
        policy: FsyncPolicy,
        fsync_interval: float,
        segment_bytes: int,
        fsync: Callable[[int], None] = os.fsync,
        lock: DirectoryLock | None = None,
        sealed: Sequence[SegmentFile] = (),
    ) -> None:
        self._dir = directory
        # Sealed files, in log order: never written again, so compaction may
        # rewrite them. Changed only on the event loop.
        self._sealed: list[SegmentFile] = list(sealed)
        self._seal_listeners: list[Callable[[], None]] = []
        self._append_listeners: list[Callable[[int, Record, bytes], None]] = []
        self._lock = lock  # released by close()
        self._policy = policy
        self._fsync_interval = fsync_interval
        self._segment_bytes = segment_bytes
        self._fsync = fsync
        # Event-loop state. Sequence numbers count records from 1.
        self._pending: list[bytes] = []
        self._appended = 0  # last record appended
        self._written = 0  # last record handed to the OS
        self._synced = 0  # last record fsynced
        self._waiters: deque[tuple[int, asyncio.Future[None]]] = deque()
        self._wake = asyncio.Event()
        self._closing = False
        self._error: StorageError | None = None
        self._task: asyncio.Task[None] | None = None
        self.broken = asyncio.Event()  # set when the log fails; the broker then stops
        # Worker-thread state: touched only inside one to_thread call at a time.
        self._segment = first_segment
        self._fd = -1
        self._size = 0  # bytes in the active segment
        self._synced_size = 0  # of which fsynced
        self._last_sync = 0.0

    @property
    def segment(self) -> int:
        """The number of the active segment."""
        return self._segment

    @property
    def directory(self) -> Path:
        return self._dir

    @property
    def sealed(self) -> tuple[SegmentFile, ...]:
        """The sealed segment files, oldest first."""
        return tuple(self._sealed)

    def on_seal(self, listener: Callable[[], None]) -> None:
        """Call ``listener`` (on the event loop) each time a segment is sealed."""
        self._seal_listeners.append(listener)

    def replace_sealed(self, old: Sequence[SegmentFile], new: SegmentFile) -> None:
        """Compaction replaced the files ``old``, the oldest sealed ones, by ``new``."""
        if list(old) != self._sealed[: len(old)]:
            raise ValueError("compacted files are not the oldest sealed files")
        self._sealed[: len(old)] = [new]

    def on_append(self, listener: Callable[[int, Record, bytes], None]) -> None:
        """Call ``listener`` with each record appended, its sequence number and its bytes."""
        self._append_listeners.append(listener)

    async def start(self) -> None:
        """Create the first segment and start the writer task."""
        await asyncio.to_thread(self._open_segment)
        self._last_sync = time.monotonic()
        self._task = asyncio.create_task(self._run())

    def append(self, record: Record) -> int:
        """Queue ``record`` for writing and return its sequence number. Never blocks."""
        if self._error is not None:
            raise StorageError(str(self._error))
        if self._closing:
            raise StorageError("the write-ahead log is closed")
        data = encode_record(record)
        self._pending.append(data)
        self._appended += 1
        for listener in self._append_listeners:
            listener(self._appended, record, data)
        self._wake.set()
        return self._appended

    async def wait(self, seq: int) -> None:
        """Return once record ``seq`` is durable as the policy defines it."""
        if self._durable() >= seq:
            return
        if self._error is not None:
            raise StorageError(str(self._error))
        future: asyncio.Future[None] = asyncio.get_running_loop().create_future()
        self._waiters.append((seq, future))
        await future

    async def write(self, record: Record) -> None:
        """Append ``record`` and wait until it is durable. Used for ADD and ACK."""
        await self.wait(self.append(record))

    def delivered(self, message_id: str) -> None:
        """Record a delivery, best effort: nobody waits for it, and it never raises.

        Called from the dispatcher's synchronous pump. Losing one in a crash
        only makes an attempt count one too low (ADR 0009).
        """
        if self._error is None and not self._closing:
            self.append(DeliveredRecord(message_id))

    def moved(self, message_id: str, queue: str) -> None:
        """Record a move to another queue without waiting. Never raises.

        If a crash loses it, the message is still on its old queue with its
        attempts used up, and the next start moves it again. ``flush`` waits.
        """
        if self._error is None and not self._closing:
            self.append(MoveRecord(message_id, queue))

    async def flush(self) -> None:
        """Return once everything recorded so far is durable."""
        if self._error is not None or self._closing:
            # ``moved`` may have dropped a record, so nothing can be promised.
            raise StorageError(str(self._error or "the write-ahead log is closed"))
        await self.wait(self._appended)

    async def close(self) -> None:
        """Write and fsync everything appended so far, then close the file."""
        self._closing = True
        self._wake.set()
        if self._task is not None:
            await asyncio.wait([self._task])
        if self._lock is not None:
            self._lock.release()

    # --- the writer task -----------------------------------------------------------

    def _durable(self) -> int:
        return self._synced if self._policy == "always" else self._written

    async def _run(self) -> None:
        try:
            while True:
                if not self._pending:
                    if self._closing:
                        break
                    await self._idle()
                    continue
                batch, upto = self._pending, self._appended
                self._pending = []
                active = self._segment
                synced = await asyncio.to_thread(self._write_batch, batch)
                if self._segment != active:
                    self._sealed.append(
                        SegmentFile(active, active, self._dir / segment_name(active))
                    )
                    for listener in self._seal_listeners:
                        listener()
                self._written = upto
                if synced:
                    self._synced = upto
                self._release()
                if self._policy == "batch" and self._synced < upto and self._sync_due():
                    # A separate step, after the waiters are released: under
                    # "batch" a write never waits for its own fsync.
                    await asyncio.to_thread(self._sync)
                    self._synced = upto
            await asyncio.to_thread(self._close_file)
            self._synced = self._written
            self._release()
        except Exception as exc:  # OSError, or a bug: either way nothing can be promised
            self._fail(exc)

    async def _idle(self) -> None:
        """Wait for records. Under "batch", fsync once the interval is up."""
        timeout = None
        if self._policy == "batch" and self._synced < self._written:
            timeout = max(0.0, self._last_sync + self._fsync_interval - time.monotonic())
        try:
            async with asyncio.timeout(timeout):
                await self._wake.wait()
        except TimeoutError:
            await asyncio.to_thread(self._sync)
            self._synced = self._written
        self._wake.clear()

    def _sync_due(self) -> bool:
        return time.monotonic() - self._last_sync >= self._fsync_interval

    def _release(self) -> None:
        durable = self._durable()
        while self._waiters and self._waiters[0][0] <= durable:
            _, future = self._waiters.popleft()
            if not future.done():  # done: the waiting command was cancelled
                future.set_result(None)

    def _fail(self, exc: Exception) -> None:
        logger.critical("write-ahead log failed, the broker must stop: %s", exc)
        self._error = StorageError(f"write-ahead log failed: {exc}")
        while self._waiters:
            _, future = self._waiters.popleft()
            if not future.done():
                future.set_exception(StorageError(str(self._error)))
        self._pending.clear()
        self.broken.set()
        try:
            self._close_fd()
        except OSError:
            pass

    # --- file work, run in a worker thread --------------------------------------------

    def _write_batch(self, batch: list[bytes]) -> bool:
        """Write one batch. Returns True if it is fsynced too."""
        data = b"".join(batch)
        if _failpoints.hit("wal.torn_write"):
            write_all(self._fd, data[: len(data) // 2])
            _failpoints.crash("wal.torn_write")
        write_all(self._fd, data)
        self._size += len(data)
        if _failpoints.hit("wal.powerloss"):
            # What a power cut does: bytes the OS held but had not put on disk vanish.
            os.ftruncate(self._fd, self._synced_size)
            _failpoints.crash("wal.powerloss")
        synced = False
        if self._policy == "always":
            self._sync()
            synced = True
        if self._size >= self._segment_bytes:
            # Seal this segment: fsynced before the next one exists, so a sealed
            # segment can never have a torn tail.
            if not synced:
                self._sync()
                synced = True
            self._close_fd()
            self._segment += 1
            self._open_segment()
        return synced

    def _sync(self) -> None:
        self._fsync(self._fd)
        self._synced_size = self._size
        self._last_sync = time.monotonic()

    def _open_segment(self) -> None:
        path = self._dir / segment_name(self._segment)
        flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_APPEND | _O_BINARY
        self._fd = os.open(path, flags, 0o644)
        write_all(self._fd, SEGMENT_HEADER)
        self._size = len(SEGMENT_HEADER)
        self._sync()
        fsync_directory(self._dir)  # so the new file's name survives a power loss
        logger.debug("started log segment %s", path.name)

    def _close_file(self) -> None:
        if self._fd >= 0:
            self._sync()
            self._close_fd()

    def _close_fd(self) -> None:
        if self._fd >= 0:
            fd, self._fd = self._fd, -1
            os.close(fd)


def write_all(fd: int, data: bytes) -> None:
    view = memoryview(data)
    while view:
        view = view[os.write(fd, view) :]


def fsync_directory(path: Path) -> None:
    """Make creating, renaming or deleting a file in ``path`` durable.

    POSIX needs an fsync of the directory for that. Windows cannot open a
    directory as a file at all; NTFS journals the change itself.
    """
    if os.name == "nt":
        return
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


# --- the data directory -------------------------------------------------------------


class DataDirectoryLockedError(Exception):
    """Another broker is using the data directory. Two writers would corrupt the log."""


class DirectoryLock:
    """An exclusive lock on a file, held while a broker runs.

    The operating system releases it when the process dies, however it dies, so a
    killed broker never leaves a stale lock behind.
    """

    def __init__(self, path: Path) -> None:
        self.path = path
        self._fd = -1

    def acquire(self) -> None:
        fd = os.open(self.path, os.O_RDWR | os.O_CREAT | _O_BINARY, 0o644)
        try:
            if sys.platform == "win32":
                msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
            else:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            os.close(fd)
            raise DataDirectoryLockedError(
                f"{self.path.parent} is in use by another broker"
            ) from None
        self._fd = fd

    def release(self) -> None:
        if self._fd < 0:
            return
        fd, self._fd = self._fd, -1
        if sys.platform == "win32":
            os.lseek(fd, 0, os.SEEK_SET)
            msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)
        os.close(fd)  # on POSIX, closing releases the flock


# --- segment files ------------------------------------------------------------------

# "00000000000000000007.seg" holds segment 7. "00000000000000000001-00000000000000000007.seg"
# is the output of compaction: everything still live from segments 1 to 7.
_SEGMENT_FILE = re.compile(r"^(\d{20})(?:-(\d{20}))?" + re.escape(SEGMENT_SUFFIX) + "$")
TEMPORARY_SUFFIX = ".tmp"


def range_name(first: int, last: int) -> str:
    return f"{first:020d}-{last:020d}{SEGMENT_SUFFIX}"


@dataclass(frozen=True)
class SegmentFile:
    """One file of the log, covering segments ``first`` to ``last``."""

    first: int
    last: int
    path: Path

    def covers(self, other: SegmentFile) -> bool:
        """True if ``other`` is a different file holding only segments this one covers."""
        return other is not self and self.first <= other.first and other.last <= self.last


def list_segment_files(directory: Path) -> tuple[list[SegmentFile], list[Path], list[Path]]:
    """The segment files in ``directory`` in log order, leftover temporary files, others."""
    segments, temporary, other = [], [], []
    for path in directory.iterdir():
        match = _SEGMENT_FILE.match(path.name)
        if match:
            first = int(match.group(1))
            last = int(match.group(2) or first)
            segments.append(SegmentFile(first, last, path))
        elif path.name.endswith(TEMPORARY_SUFFIX):
            temporary.append(path)
        else:
            other.append(path)
    segments.sort(key=lambda f: (f.last, f.first))
    return segments, temporary, other


def superseded(files: list[SegmentFile]) -> list[SegmentFile]:
    """Files made obsolete by a compacted file whose range covers theirs.

    They are left behind only when the broker died after compaction committed
    its output and before it deleted its inputs. Two files whose ranges overlap
    without one covering the other cannot come from compaction: corruption.
    """
    result = []
    for file in files:
        for other in files:
            if other.covers(file):
                result.append(file)
                break
            if (
                other is not file
                and not file.covers(other)
                and other.first <= file.last
                and file.first <= other.last
            ):
                raise CorruptLogError(f"{file.path.name} and {other.path.name} overlap")
    return result


# --- replaying ----------------------------------------------------------------------


class LogState:
    """The live messages and bindings a sequence of records leaves: what recovery
    rebuilds, and what compaction keeps."""

    def __init__(self) -> None:
        self.live: dict[str, AddRecord] = {}  # in log order
        self.deliveries: dict[str, int] = {}
        self.bindings: dict[tuple[str, str], None] = {}  # (queue, pattern), in order

    def apply(self, record: Record, where: str) -> None:
        if isinstance(record, AddRecord):
            if record.message_id in self.live:
                raise CorruptLogError(f"{where}: message {record.message_id} added twice")
            self.live[record.message_id] = record
        elif isinstance(record, FanoutRecord):
            for add in record.adds():
                self.apply(add, where)
        elif isinstance(record, BindRecord):
            self.bindings[record.queue, record.pattern] = None
        elif isinstance(record, UnbindRecord):
            self.bindings.pop((record.queue, record.pattern), None)
        elif isinstance(record, AckRecord):
            if self.live.pop(record.message_id, None) is None:
                # Its ADD was compacted away, or it was acked twice.
                logger.debug("ACK for unknown message %s", record.message_id)
            self.deliveries.pop(record.message_id, None)
        elif isinstance(record, MoveRecord):
            moved = self.live.pop(record.message_id, None)
            if moved is not None:
                # Re-inserted at the end: it joined the back of its new queue.
                self.live[record.message_id] = replace(moved, queue=record.queue, due_ms=None)
                self.deliveries.pop(record.message_id, None)
        elif record.message_id in self.live:
            self.deliveries[record.message_id] = self.deliveries.get(record.message_id, 0) + 1

    def copy(self) -> LogState:
        """A copy that later records do not change. Shares the (immutable) records."""
        other = LogState()
        other.live = dict(self.live)
        other.deliveries = dict(self.deliveries)
        other.bindings = dict(self.bindings)
        return other

    def messages(self) -> list[Message]:
        return [
            Message(
                id=r.message_id,
                queue=r.queue,
                body=r.body,
                attempt=self.deliveries.get(r.message_id, 0),
                due_ms=r.due_ms,
                topic=r.topic,
            )
            for r in self.live.values()
        ]


# --- recovery -----------------------------------------------------------------------


@dataclass(frozen=True)
class Recovery:
    """What the log held at start-up."""

    # Messages added and never acked, in log order. ``attempt`` is the number of
    # DELIVERED records, so delivery counts carry on after a restart.
    messages: list[Message]
    next_segment: int  # the number the new active segment gets
    segments: list[SegmentFile]  # the files kept, all sealed now, in log order
    segments_read: int
    torn_bytes: int  # cut off the end of the last segment (0 after a clean stop)
    bindings: tuple[tuple[str, str], ...] = ()  # (queue, pattern), oldest first
    state: LogState = field(default_factory=LogState, repr=False, compare=False)


def recover(directory: Path) -> Recovery:
    """Replay every segment in ``directory`` and repair what a crash left behind.

    Repairs: a torn last record is cut off; files superseded by a compacted file
    and temporary files of an unfinished compaction are deleted; files holding
    no records are deleted. Raises CorruptLogError, changing nothing but
    temporary files, if the log is damaged anywhere a crash cannot explain.
    Blocking file work: run it before the event loop serves anyone, or in a thread.
    """
    directory.mkdir(parents=True, exist_ok=True)
    files, temporary, other = list_segment_files(directory)
    for path in other:
        logger.warning("ignoring unexpected file %s in the log directory", path.name)
    for path in temporary:
        # Never part of the log: compaction died before its rename committed it.
        logger.info("deleting %s, left by an unfinished compaction", path.name)
        path.unlink()
    obsolete = superseded(files)
    kept = [f for f in files if f not in obsolete]

    state = LogState()
    contents: list[tuple[SegmentFile, SegmentContents]] = []
    # Read everything first: corruption must stop start-up before anything is changed.
    for index, file in enumerate(kept):
        segment = read_segment(file.path, last=index == len(kept) - 1)
        contents.append((file, segment))
        for record in segment.records:
            state.apply(record, file.path.name)

    for file in obsolete:
        logger.info("deleting %s, already compacted into a newer file", file.path.name)
        file.path.unlink()
    torn = 0
    remaining = []
    for file, segment in contents:
        if segment.torn_bytes:
            torn = segment.torn_bytes
            logger.warning(
                "cut %d bytes of a torn record off the end of %s (the broker died writing it)",
                segment.torn_bytes,
                file.path.name,
            )
            _truncate(file.path, segment.valid_bytes)
        if segment.records:
            remaining.append(file)
        else:
            # Only a header, or nothing: holds no history, so it can go.
            file.path.unlink()
    if obsolete or temporary or len(remaining) < len(kept):
        fsync_directory(directory)

    messages = state.messages()
    logger.info("recovered %d messages from %d log segments", len(messages), len(kept))
    return Recovery(
        messages=messages,
        next_segment=max((f.last for f in files), default=0) + 1,
        segments=remaining,
        segments_read=len(kept),
        torn_bytes=torn,
        bindings=tuple(state.bindings),
        state=state,
    )


def _truncate(path: Path, size: int) -> None:
    with path.open("r+b") as file:
        file.truncate(size)
        file.flush()
        os.fsync(file.fileno())


WAL_DIRECTORY = "wal"
LOCK_FILE = "LOCK"


async def open_log(
    config: BrokerConfig, *, fsync: Callable[[int], None] = os.fsync
) -> tuple[WriteAheadLog, Recovery]:
    """Lock ``config.data_dir``, recover the log, and start a new active segment.

    Raises DataDirectoryLockedError or CorruptLogError. The lock is held until
    the returned log is closed.
    """
    config.data_dir.mkdir(parents=True, exist_ok=True)
    lock = DirectoryLock(config.data_dir / LOCK_FILE)
    lock.acquire()
    try:
        directory = config.data_dir / WAL_DIRECTORY
        recovery = await asyncio.to_thread(recover, directory)
        log = WriteAheadLog(
            directory,
            first_segment=recovery.next_segment,
            policy=config.fsync,
            fsync_interval=config.fsync_interval_seconds,
            segment_bytes=config.segment_bytes,
            fsync=fsync,
            lock=lock,
            sealed=recovery.segments,
        )
        await log.start()
    except BaseException:
        lock.release()
        raise
    return log, recovery
