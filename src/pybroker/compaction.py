"""Log compaction: keep the write-ahead log from growing forever.

Responsibility:
    - Rewrite the sealed segment files into one file that holds only what is
      still live: the topic bindings, and each ADD with no ACK, followed by its
      DELIVERED records. A moved message is written as an ADD on the queue it moved
      to, and what is left of a FANOUT as one ADD per copy.
    - Make the switch atomic, so a crash at any step loses nothing.
    - Run in a worker thread when enough segments are sealed, never blocking
      publishes (ADR 0010).

The steps, and what a crash after each leaves (recovery in ``storage``)::

    1. write  A-K.seg.tmp, fsync it    -> a .tmp file: deleted, inputs still whole
    2. rename it to A-K.seg, fsync dir -> COMMIT. inputs and output both exist:
                                          the output's range covers the inputs, so
                                          recovery deletes the inputs
    3. delete the inputs, fsync dir    -> some inputs left: deleted the same way

Only sealed segments are read, and they are never written again, so the
writer can keep appending to the active segment while this runs.

What is dropped, and why it is safe: an ADD is dropped only if its ACK is in
one of the sealed segments being compacted, which are already fsynced. An ACK
still in the active segment does not count yet, so its ADD is kept, and the
next compaction drops both. Compaction looks only at the files, never at the
queues in memory, so a publish in flight cannot be mistaken for an acked one.
"""

from __future__ import annotations

import asyncio
import logging
import os
from collections.abc import Callable, Iterator, Sequence

from pybroker import _failpoints
from pybroker.storage import (
    SEGMENT_HEADER,
    TEMPORARY_SUFFIX,
    BindRecord,
    DeliveredRecord,
    LogState,
    Record,
    SegmentFile,
    WriteAheadLog,
    encode_record,
    fsync_directory,
    range_name,
    read_segment,
    write_all,
)

logger = logging.getLogger(__name__)

# Called with the name of each step as it is reached. Crash tests make it end
# the process (failpoints); unit tests make it raise.
Step = Callable[[str], None]

_O_BINARY: int = getattr(os, "O_BINARY", 0)


def live_records(state: LogState) -> Iterator[Record]:
    """The shortest log that leaves ``state``. Replication sends the same as its snapshot."""
    for binding in state.bindings:
        yield BindRecord(*binding)
    for record in state.live.values():
        yield record
        for _ in range(state.deliveries.get(record.message_id, 0)):
            yield DeliveredRecord(record.message_id)


def compact(files: Sequence[SegmentFile], *, step: Step = _failpoints.crash_at) -> SegmentFile:
    """Rewrite ``files``, consecutive sealed files in log order, as one file.

    Returns the new file. Blocking file work: run it in a thread. If it raises,
    the log is still correct: either nothing was committed, or the output was
    and recovery finishes the clean-up.
    """
    if not files:
        raise ValueError("nothing to compact")
    directory = files[0].path.parent
    state = LogState()
    for file in files:
        for record in read_segment(file.path, last=False).records:
            state.apply(record, file.path.name)

    output = SegmentFile(
        files[0].first, files[-1].last, directory / range_name(files[0].first, files[-1].last)
    )
    temporary = output.path.with_name(output.path.name + TEMPORARY_SUFFIX)
    data = SEGMENT_HEADER + b"".join(encode_record(record) for record in live_records(state))

    try:
        _write_file(temporary, data)
        step("compact.before_commit")
        os.replace(temporary, output.path)  # the commit point
    except BaseException:
        # Not committed: the inputs are untouched and still the log.
        temporary.unlink(missing_ok=True)
        raise
    fsync_directory(directory)
    step("compact.after_commit")

    # Committed. A file left behind from here on is superseded by the output,
    # and recovery deletes it, so a failure to delete is only a warning.
    for index, file in enumerate(files):
        try:
            file.path.unlink()
        except OSError as exc:
            logger.warning("could not delete compacted file %s: %s", file.path.name, exc)
        if index == 0:
            step("compact.while_deleting")
    fsync_directory(directory)
    logger.info(
        "compacted %d log files into %s: %d live messages, %d bytes",
        len(files),
        output.path.name,
        len(state.live),
        len(data),
    )
    return output


def _write_file(path: os.PathLike[str], data: bytes) -> None:
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC | _O_BINARY, 0o644)
    try:
        if _failpoints.hit("compact.torn_temporary"):
            write_all(fd, data[: len(data) // 2])
            _failpoints.crash("compact.torn_temporary")
        write_all(fd, data)
        os.fsync(fd)
    finally:
        os.close(fd)


class Compactor:
    """Starts a compaction whenever the log has enough sealed files.

    One compaction at a time. A failed compaction is logged and tried again at
    the next seal: the old files are still correct, so the broker carries on.
    """

    def __init__(
        self, log: WriteAheadLog, *, min_files: int, step: Step = _failpoints.crash_at
    ) -> None:
        self._log = log
        self._min_files = min_files
        self._step = step
        self._task: asyncio.Task[None] | None = None
        self._closing = False
        self.compactions = 0  # completed, for tests and stats
        if min_files > 0:
            log.on_seal(self.maybe_start)

    def maybe_start(self) -> None:
        """Start a compaction if one is due and none is running."""
        if self._closing or self._min_files <= 0:
            return
        if self._task is not None and not self._task.done():
            return
        if len(self._log.sealed) < max(2, self._min_files):
            return
        self._task = asyncio.create_task(self._run(self._log.sealed))

    async def _run(self, files: tuple[SegmentFile, ...]) -> None:
        try:
            output = await asyncio.to_thread(compact, files, step=self._step)
        except Exception:
            logger.exception("log compaction failed; the old files are kept")
            self._task = None
            return
        self._log.replace_sealed(files, output)
        self.compactions += 1
        # More may have been sealed meanwhile, and their seals found this task
        # still running. Clear it first, or maybe_start would see it and do nothing.
        self._task = None
        self.maybe_start()

    async def close(self) -> None:
        """Let a running compaction finish (a thread cannot be interrupted)."""
        self._closing = True
        if self._task is not None:
            await asyncio.wait([self._task])
