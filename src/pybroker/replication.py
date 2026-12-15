"""Replication: keep a second broker's log equal to this one's (ADR 0017).

Responsibility:
    - On the primary: send every log record to each follower, and hold back the OK
      for a publish until enough followers have it on disk (``ReplicationHub``).
    - On a follower: copy the primary's log into its own data directory (``follow``).
    - Remember which cluster a data directory belongs to and how often the primary
      has changed (``Identity``), so that a stale broker cannot overwrite newer data.

A follower serves no clients. Its data directory is an ordinary one, so making it
the primary means starting it without ``--follow``: normal recovery does the rest.

A session, after HELLO and REPLICATE. Each line is a frame; the first byte is its kind::

    primary -> follower   H  JSON: the cluster id and the term
                          S  log records: part of the snapshot (any number of these)
                          E  sequence number: the snapshot holds everything up to it
                          R  sequence number of the last record, then log records
                          P  ping, when there is nothing else to send
    follower -> primary   A  sequence number: everything up to it is on my disk

Records travel exactly as they are written to a segment, checksums included.

Every session starts with a whole snapshot. It is installed the way compaction
installs its output: written to a temporary file, then renamed to a name whose range
covers every older file. So a follower that dies at any moment has either its old log
or the new one, whole, and recovery needs nothing new.
"""

from __future__ import annotations

import asyncio
import heapq
import itertools
import json
import logging
import os
import ssl
import uuid
from collections import deque
from collections.abc import Callable, Coroutine, Iterator
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any, Protocol

from pybroker import _failpoints
from pybroker.compaction import Compactor, live_records
from pybroker.config import BrokerConfig
from pybroker.protocol import (
    Command,
    Err,
    Hello,
    Ok,
    ProtocolError,
    Replicate,
    decode_reply,
    encode_command,
    encode_frame,
    read_frame,
)
from pybroker.storage import (
    LOCK_FILE,
    MAX_RECORD_BYTES,
    SEGMENT_HEADER,
    TEMPORARY_SUFFIX,
    WAL_DIRECTORY,
    AckRecord,
    CorruptLogError,
    DirectoryLock,
    LogState,
    Record,
    SegmentFile,
    WriteAheadLog,
    encode_record,
    fsync_directory,
    list_segment_files,
    parse_segment,
    range_name,
)

logger = logging.getLogger(__name__)

IDENTITY_FILE = "replication.json"
PING_SECONDS = 3.0
# Nothing heard for this long means the other side is gone, even if TCP has not noticed.
SILENCE_SECONDS = 15.0
# How long a follower may take to receive and install a snapshot.
SNAPSHOT_SECONDS = 600.0
CHUNK_BYTES = 1024 * 1024
# A follower further behind than this is cut off. It starts again from a snapshot, rather
# than making the primary remember everything it has missed.
MAX_BACKLOG_BYTES = 256 * 1024 * 1024
# How much a follower reads ahead of its disk before it stops reading.
MAX_UNSYNCED_BYTES = 16 * 1024 * 1024
_MAX_STREAM_FRAME = MAX_RECORD_BYTES + CHUNK_BYTES
_RECONNECT_SECONDS = (0.2, 0.5, 1.0, 2.0, 5.0)


class NotEnoughReplicasError(Exception):
    """A command was refused because too few followers are in sync. Nothing was stored.

    The handler turns this into a non-fatal ERR with ``code``.
    """

    code = "NOT_ENOUGH_REPLICAS"


class ReplicationRefusedError(Exception):
    """This broker must not take part as configured. Trying again would not help."""


# --- identity -------------------------------------------------------------------------


@dataclass(frozen=True)
class Identity:
    """Which cluster a data directory belongs to, and what it last was in it."""

    cluster: str
    # Goes up by one each time a follower becomes the primary. Of two brokers that
    # both think they are the primary, the one with the lower term is out of date.
    term: int
    primary: bool
    # False while a follower's data is not a complete copy from this term's primary.
    synced: bool = True


def load_identity(data_dir: Path) -> Identity | None:
    try:
        value = json.loads((data_dir / IDENTITY_FILE).read_text(encoding="utf-8"))
        return Identity(value["cluster"], value["term"], value["primary"], value["synced"])
    except FileNotFoundError:
        return None
    except (ValueError, KeyError, TypeError) as exc:
        raise ReplicationRefusedError(f"{data_dir / IDENTITY_FILE} is damaged: {exc}") from exc


def save_identity(data_dir: Path, identity: Identity) -> None:
    """Replace the file atomically: a crash leaves the old one or the new one."""
    path = data_dir / IDENTITY_FILE
    temporary = path.with_name(path.name + TEMPORARY_SUFFIX)
    with temporary.open("w", encoding="utf-8") as file:
        json.dump(vars(identity), file)
        file.flush()
        os.fsync(file.fileno())
    os.replace(temporary, path)
    fsync_directory(data_dir)


def become_primary(data_dir: Path) -> Identity:
    """The identity to serve clients with. Call with the directory locked.

    Starting a follower's directory as a primary is a promotion: a new term begins.
    """
    identity = load_identity(data_dir)
    if identity is None:
        identity = Identity(uuid.uuid4().hex, term=1, primary=True)
    elif identity.primary:
        return identity
    elif not identity.synced:
        raise ReplicationRefusedError(
            "this follower has no complete copy of the primary's current log, so serving from "
            "it could lose confirmed messages. Let it catch up with --follow first. If the "
            f"primary is gone for good, delete {IDENTITY_FILE} to serve what is here"
        )
    else:
        identity = replace(identity, term=identity.term + 1, primary=True)
        logger.warning("promoted from follower to primary, term %d", identity.term)
    save_identity(data_dir, identity)
    return identity


# --- primary --------------------------------------------------------------------------


class FrameSender(Protocol):
    """The part of ``server.Connection`` a stream needs."""

    async def send_frame(self, body: bytes) -> None: ...


class _Follower:
    """One connected follower, as the primary sees it."""

    def __init__(self) -> None:
        self.backlog: deque[tuple[int, bytes]] = deque()  # sequence number, record
        self.backlog_bytes = 0
        self.wake = asyncio.Event()
        self.acked = -1  # nothing, until it has installed the snapshot
        self.too_slow = False

    def push(self, seq: int, data: bytes) -> None:
        if self.too_slow:
            return
        self.backlog.append((seq, data))
        self.backlog_bytes += len(data)
        if self.backlog_bytes > MAX_BACKLOG_BYTES:
            self.too_slow = True
            self.backlog.clear()
        self.wake.set()

    def take(self) -> tuple[int, bytes]:
        """The next records to send, about one chunk of them, and the last one's number."""
        parts: list[bytes] = []
        size = 0
        seq = 0
        while self.backlog and size < CHUNK_BYTES:
            seq, data = self.backlog.popleft()
            parts.append(data)
            size += len(data)
        self.backlog_bytes -= size
        return seq, b"".join(parts)


class ReplicationHub:
    """Sends the log to the followers and knows what they have.

    Keeps a ``LogState`` next to the log, updated with each record appended. A
    snapshot is a shallow copy of it, taken between two events on the event loop, so it
    matches one exact position in the log. The bodies in it are the same objects that
    the queues hold, so it costs little memory.

    All of it is lost in a crash. The followers then connect again and get a snapshot.
    """

    def __init__(self, identity: Identity, state: LogState, required: int) -> None:
        self.identity = identity
        self.required = required
        self._state = state
        self._seq = 0  # last record appended
        self._followers: set[_Follower] = set()
        self._waiters: list[tuple[int, int, asyncio.Future[None]]] = []  # a heap
        self._tiebreak = itertools.count()

    @property
    def in_sync(self) -> int:
        """Followers that have installed a snapshot and are receiving the log."""
        return sum(1 for follower in self._followers if follower.acked >= 0)

    def appended(self, seq: int, record: Record, data: bytes) -> None:
        """Called by the log for each record, in log order."""
        self._seq = seq
        self._state.apply(record, "replication")
        for follower in self._followers:
            follower.push(seq, data)

    def check_ready(self) -> None:
        """Raise NotEnoughReplicasError if a publish could not be confirmed now.

        Checked before anything is stored, so the producer gets a clear refusal
        instead of waiting for a follower that is not there.
        """
        if self.in_sync < self.required:
            raise NotEnoughReplicasError(
                f"{self.in_sync} followers are in sync and {self.required} are required; "
                "try again later"
            )

    async def wait(self, seq: int) -> None:
        """Return once enough followers have record ``seq`` on disk.

        If one is lost meanwhile, this waits until it or another has caught up.
        """
        if self._replicated() >= seq:
            return
        future: asyncio.Future[None] = asyncio.get_running_loop().create_future()
        heapq.heappush(self._waiters, (seq, next(self._tiebreak), future))
        await future

    def _replicated(self) -> int:
        """The last record that ``required`` followers have."""
        if self.required == 0:
            return self._seq
        acked = sorted((f.acked for f in self._followers), reverse=True)
        return acked[self.required - 1] if len(acked) >= self.required else -1

    def _release(self) -> None:
        replicated = self._replicated()
        while self._waiters and self._waiters[0][0] <= replicated:
            _, _, future = heapq.heappop(self._waiters)
            if not future.done():  # done: the waiting command was cancelled
                future.set_result(None)

    # --- one follower's session ---------------------------------------------------------

    def accept(self, command: Replicate) -> Ok:
        """Check that this follower belongs here, or raise a fatal ProtocolError."""
        mine = self.identity
        if command.cluster is not None and command.cluster != mine.cluster:
            raise ProtocolError(
                "WRONG_CLUSTER",
                "your data directory belongs to another cluster",
                fatal=True,
                rid=command.rid,
            )
        if command.term > mine.term:
            logger.critical(
                "a follower knows a newer primary (term %d, this one has %d): this broker is "
                "out of date and should be stopped, then restarted with --follow",
                command.term,
                mine.term,
            )
            raise ProtocolError(
                "STALE_PRIMARY",
                f"this broker has term {mine.term} and you have {command.term}",
                fatal=True,
                rid=command.rid,
            )
        return Ok(rid=command.rid)

    async def serve(self, connection: FrameSender, reader: asyncio.StreamReader) -> None:
        """Stream to one follower until its connection ends."""
        follower = _Follower()
        # No await between these lines: what is not in the snapshot will be in the backlog.
        snapshot, seq = self._state.copy(), self._seq
        self._followers.add(follower)
        sending = self._send(connection, follower, snapshot, seq)
        del snapshot  # it can be large, and only the sender needs it
        try:
            await _until_one_fails(sending, self._read_acks(reader, follower))
        except (OSError, ProtocolError) as exc:  # OSError includes TimeoutError
            logger.warning("lost a follower: %s", exc or type(exc).__name__)
        finally:
            self._followers.discard(follower)

    async def _send(
        self, connection: FrameSender, follower: _Follower, snapshot: LogState, seq: int
    ) -> None:
        mine = {"cluster": self.identity.cluster, "term": self.identity.term}
        await connection.send_frame(b"H" + json.dumps(mine).encode())
        chunks = _chunks(snapshot)
        del snapshot
        while (chunk := await asyncio.to_thread(next, chunks, None)) is not None:
            await connection.send_frame(b"S" + chunk)
        await connection.send_frame(b"E" + _pack(seq))
        while True:
            if follower.too_slow:
                raise ConnectionError("it fell too far behind")
            if follower.backlog:
                seq, data = follower.take()
                await connection.send_frame(b"R" + _pack(seq) + data)
                continue
            follower.wake.clear()
            try:
                async with asyncio.timeout(PING_SECONDS):
                    await follower.wake.wait()
            except TimeoutError:
                await connection.send_frame(b"P")

    async def _read_acks(self, reader: asyncio.StreamReader, follower: _Follower) -> None:
        while True:
            # Installing the snapshot takes a while. After that, every ping gets an answer.
            patience = SNAPSHOT_SECONDS if follower.acked < 0 else SILENCE_SECONDS
            async with asyncio.timeout(patience):
                body = await read_frame(reader, 64)
            if body is None:
                raise ConnectionError("it closed the connection")
            if body[:1] != b"A" or len(body) != 9:
                raise ProtocolError("BAD_FRAME", "expected an acknowledgement", fatal=True)
            if follower.acked < 0:
                logger.info("a follower is in sync")
            follower.acked = int.from_bytes(body[1:], "big")
            self._release()


async def _until_one_fails(*loops: Coroutine[Any, Any, None]) -> None:
    """Run endless loops side by side. When one raises, stop the others and raise that."""
    tasks = [asyncio.create_task(loop) for loop in loops]
    try:
        done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
        for task in done:
            task.result()
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)


async def _finish(work: Coroutine[Any, Any, object]) -> None:
    """Await ``work`` to its end, even if cancelled meanwhile; then pass the cancellation on.

    For file work, which must be over before the directory's lock is given back.
    """
    task = asyncio.create_task(work)
    cancelled = False
    while not task.done():
        try:
            await asyncio.wait([task])  # unlike awaiting the task, this never cancels it
        except asyncio.CancelledError:
            cancelled = True
    if cancelled:
        raise asyncio.CancelledError
    task.result()


def _pack(seq: int) -> bytes:
    return seq.to_bytes(8, "big")


def _chunks(state: LogState) -> Iterator[bytes]:
    """The snapshot of ``state`` in pieces of about CHUNK_BYTES, each of whole records."""
    parts: list[bytes] = []
    size = 0
    for record in live_records(state):
        data = encode_record(record)
        parts.append(data)
        size += len(data)
        if size >= CHUNK_BYTES:
            yield b"".join(parts)
            parts, size = [], 0
    if parts:
        yield b"".join(parts)


class ReplicatedLog:
    """The log the broker writes to when it has followers. Fits ``broker.Log``."""

    def __init__(self, log: WriteAheadLog, hub: ReplicationHub) -> None:
        self._log = log
        self._hub = hub
        log.on_append(hub.appended)

    async def write(self, record: Record) -> None:
        """Return once ``record`` is durable here and, unless it is an ACK, on the followers.

        An ACK is sent to them too, but nobody waits for it. If it is lost with the
        primary, the message is delivered once more, which at-least-once allows. Waiting
        would make every consumer depend on a follower for no gain in safety.
        """
        seq = self._log.append(record)
        await self._log.wait(seq)
        if not isinstance(record, AckRecord):
            await self._hub.wait(seq)

    def delivered(self, message_id: str) -> None:
        self._log.delivered(message_id)

    def moved(self, message_id: str, queue: str) -> None:
        self._log.moved(message_id, queue)

    async def flush(self) -> None:
        await self._log.flush()


# --- follower -------------------------------------------------------------------------


class _PrimaryRefusedError(Exception):
    def __init__(self, error: Err) -> None:
        super().__init__(f"{error.code}: {error.message}")
        self.code = error.code


# Errors that will still be there next time, so the follower stops instead of retrying.
_PERMANENT = {
    "AUTH_FAILED",
    "REPLICATION_OFF",
    "STALE_PRIMARY",
    "UNSUPPORTED_VERSION",
    "WRONG_CLUSTER",
}


class Follower:
    """Copies a primary's log into ``config.data_dir`` until stopped."""

    def __init__(
        self,
        config: BrokerConfig,
        host: str,
        port: int,
        *,
        tls: ssl.SSLContext | None = None,
        on_sync: Callable[[], None] | None = None,
    ) -> None:
        self._config = config
        self._address = (host, port)
        self._tls = tls
        self._on_sync = on_sync  # called each time a snapshot has been installed
        self._wal = config.data_dir / WAL_DIRECTORY

    async def run(self, stop: asyncio.Event) -> None:
        """Follow until ``stop`` is set.

        Raises ReplicationRefusedError if it must not go on, and StorageError if its
        own disk fails. Anything wrong with the connection is tried again for ever.
        """
        self._config.data_dir.mkdir(parents=True, exist_ok=True)
        lock = DirectoryLock(self._config.data_dir / LOCK_FILE)
        lock.acquire()
        try:
            self._wal.mkdir(exist_ok=True)
            if load_identity(self._config.data_dir) is None and list_segment_files(self._wal)[0]:
                raise ReplicationRefusedError(
                    f"{self._config.data_dir} holds a log that is not a copy of this primary's, "
                    "and following would replace it. Use an empty directory"
                )
            following = asyncio.create_task(self._follow())
            stopping = asyncio.create_task(stop.wait())
            try:
                await asyncio.wait([following, stopping], return_when=asyncio.FIRST_COMPLETED)
                if following.done():
                    following.result()  # it only ends by raising
            finally:
                # Also when cancelled itself: the lock is given back only once the
                # follower has closed its files.
                stopping.cancel()
                following.cancel()
                await asyncio.wait([following, stopping])
        finally:
            lock.release()

    async def _follow(self) -> None:
        failures = 0
        while True:
            self._in_sync = False
            try:
                await self._session()
            except _PrimaryRefusedError as exc:
                if exc.code in _PERMANENT:
                    raise ReplicationRefusedError(f"the primary refused: {exc}") from exc
                reason: Exception = exc
            except (OSError, ProtocolError, CorruptLogError) as exc:
                # A checksum that fails here was damaged on the way, not on a disk.
                reason = exc
            failures = 0 if self._in_sync else failures + 1
            delay = _RECONNECT_SECONDS[min(failures, len(_RECONNECT_SECONDS) - 1)]
            logger.warning(
                "not following %s:%d: %s; trying again",
                *self._address,
                reason or type(reason).__name__,
            )
            await asyncio.sleep(delay)

    async def _session(self) -> None:
        async with asyncio.timeout(SILENCE_SECONDS):
            reader, writer = await asyncio.open_connection(*self._address, ssl=self._tls)
        try:
            identity = load_identity(self._config.data_dir)
            await self._call(reader, writer, Hello(rid=0, token=self._config.auth_token))
            cluster, term = (identity.cluster, identity.term) if identity else (None, 0)
            await self._call(reader, writer, Replicate(rid=1, cluster=cluster, term=term))
            self._adopt(identity, await self._frame(reader, b"H"))
            segment, seq = await self._install_snapshot(reader)
            await self._copy_log(reader, writer, segment, seq)
        finally:
            writer.transport.abort()

    async def _call(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter, command: Command
    ) -> None:
        writer.write(encode_frame(encode_command(command)))
        await writer.drain()
        reply = decode_reply(await self._read(reader))
        if isinstance(reply, Err):
            raise _PrimaryRefusedError(reply)

    async def _read(self, reader: asyncio.StreamReader) -> bytes:
        async with asyncio.timeout(SILENCE_SECONDS):
            body = await read_frame(reader, _MAX_STREAM_FRAME)
        if body is None:
            raise ConnectionError("the primary closed the connection")
        return body

    async def _frame(self, reader: asyncio.StreamReader, kinds: bytes) -> bytes:
        body = await self._read(reader)
        if body[:1] not in [bytes([kind]) for kind in kinds]:
            raise ProtocolError("BAD_FRAME", f"unexpected frame {body[:1]!r}", fatal=True)
        return body

    def _adopt(self, old: Identity | None, header: bytes) -> None:
        """Take on the primary's cluster and term, unless this broker knows better."""
        value = json.loads(header[1:])
        new = Identity(str(value["cluster"]), int(value["term"]), primary=False, synced=False)
        if old is not None:
            if old.cluster != new.cluster or old.term > new.term:
                # The primary checks this too. Twice, because being wrong destroys data.
                raise ReplicationRefusedError("the primary is of another cluster or out of date")
            if old.primary:
                logger.warning("was a primary: anything it had not replicated is discarded")
            # Data copied in this term is still worth serving if the next copy fails.
            new = replace(new, synced=old.synced and not old.primary and old.term == new.term)
        if new != old:
            save_identity(self._config.data_dir, new)

    async def _install_snapshot(self, reader: asyncio.StreamReader) -> tuple[SegmentFile, int]:
        """Replace the whole log by the primary's. Returns the new file and its position."""
        files, temporary, _ = list_segment_files(self._wal)
        for path in temporary:
            path.unlink()
        last = max((file.last for file in files), default=0) + 1
        output = SegmentFile(1, last, self._wal / range_name(1, last))
        partial = output.path.with_name(output.path.name + TEMPORARY_SUFFIX)
        with partial.open("wb") as file:
            file.write(SEGMENT_HEADER)
            while (body := await self._frame(reader, b"SE"))[:1] == b"S":
                chunk = body[1:]
                await asyncio.to_thread(_records, chunk)  # checks every checksum
                await _finish(asyncio.to_thread(file.write, chunk))
            file.flush()
            await _finish(asyncio.to_thread(os.fsync, file.fileno()))
        _failpoints.crash_at("follower.before_commit")
        os.replace(partial, output.path)  # the commit point, as in compaction
        fsync_directory(self._wal)
        _failpoints.crash_at("follower.after_commit")
        for old in files:
            old.path.unlink()
        fsync_directory(self._wal)
        identity = load_identity(self._config.data_dir)
        assert identity is not None  # _adopt saved it
        if not identity.synced:
            save_identity(self._config.data_dir, replace(identity, synced=True))
        return output, int.from_bytes(body[1:], "big")

    async def _copy_log(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
        snapshot: SegmentFile,
        seq: int,
    ) -> None:
        """Append what the primary appends, and say so once it is on disk.

        Two loops, because records must go on being appended while an fsync runs: the
        next fsync then covers all of them. With one loop, each frame would wait for an
        fsync of its own, and the primary would be held to that rate.
        """
        config = self._config
        log = WriteAheadLog(
            self._wal,
            first_segment=snapshot.last + 1,
            policy=config.fsync,
            fsync_interval=config.fsync_interval_seconds,
            segment_bytes=config.segment_bytes,
            sealed=[snapshot],
        )
        compactor = Compactor(log, min_files=config.compact_after_segments)
        try:
            await _finish(log.start())
            logger.info("in sync with the primary at %s:%d", *self._address)
            self._in_sync = True
            if self._on_sync is not None:
                self._on_sync()
            # The last record appended, by its number in this log and in the primary's.
            last = (0, seq)
            answer = asyncio.Event()
            answer.set()  # the snapshot is acknowledged first

            async def receive() -> None:
                nonlocal last
                unsynced = 0
                while True:
                    body = await self._frame(reader, b"RP")
                    if body[:1] == b"R":
                        for record in _records(body[9:]):
                            mine = log.append(record)
                        last = (mine, int.from_bytes(body[1:9], "big"))
                        unsynced += len(body)
                        if unsynced > MAX_UNSYNCED_BYTES:
                            await log.wait(mine)
                            unsynced = 0
                    answer.set()  # a ping is answered too

            async def acknowledge() -> None:
                while True:
                    await answer.wait()
                    answer.clear()
                    mine, theirs = last
                    await log.wait(mine)
                    writer.write(encode_frame(b"A" + _pack(theirs)))
                    await writer.drain()

            await _until_one_fails(receive(), acknowledge())
        finally:
            await _finish(compactor.close())
            await _finish(log.close())


def _records(data: bytes) -> list[Record]:
    """Decode records as they arrive. Raises CorruptLogError if any is damaged."""
    records = parse_segment(SEGMENT_HEADER + data, name="the primary's stream", last=False).records
    if not records:
        raise CorruptLogError("the primary sent an empty list of records")
    return records
