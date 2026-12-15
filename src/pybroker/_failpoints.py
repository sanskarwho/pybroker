"""Failpoints: let a test kill the broker at one exact step, on any OS.

A crash test starts the broker with ``PYBROKER_FAILPOINT=name`` (or ``name:n``
for the n-th time that point is reached). When it is reached, the process
ends at once with ``os._exit(EXIT_CODE)``: no cleanup, no flushing, nothing
written after it, just like a kill. The test checks the exit code, so it knows
the broker died at that step and not somewhere else.

The variable is read once, at import. With it unset, a failpoint costs one
comparison. The same idea is used by TiKV (``fail-rs``) and FoundationDB.

Points:
    publish.before_add   PUBLISH routed, ADD record not yet appended
    publish.after_add    ADD durable, message not queued, no OK sent
    ack.after_record     ACK record durable, no OK sent
    dead_letter.before_record  moved in memory, MOVE record not yet appended
    dead_letter.after_record   MOVE record durable, no OK sent (NACK only)
    wal.torn_write       the writer wrote half of a batch (a torn record)
    wal.powerloss        the writer wrote a batch, then everything not yet
                         fsynced vanishes, as in a power cut
    compact.torn_temporary   compaction wrote half of its temporary file
    compact.before_commit    temporary file fsynced, not yet renamed
    compact.after_commit     renamed (committed), no input deleted yet
    compact.while_deleting   the first input deleted, the others not
    follower.before_commit   snapshot fsynced, not yet renamed
    follower.after_commit    snapshot renamed, the old log not yet deleted
"""

from __future__ import annotations

import os
from typing import NoReturn

ENVIRONMENT_VARIABLE = "PYBROKER_FAILPOINT"
EXIT_CODE = 77


def _parse(value: str | None) -> tuple[str, int] | None:
    if not value:
        return None
    name, _, count = value.partition(":")
    return name, int(count) if count else 1


_armed = _parse(os.environ.get(ENVIRONMENT_VARIABLE))
_hits = 0


def hit(name: str) -> bool:
    """True when ``name`` is armed and this is the hit it is armed for."""
    global _hits
    if _armed is None or _armed[0] != name:
        return False
    _hits += 1
    return _hits == _armed[1]


def crash(name: str) -> NoReturn:
    os.write(2, f"failpoint {name}: exiting\n".encode())
    os._exit(EXIT_CODE)


def crash_at(name: str) -> None:
    """End the process here if ``name`` is armed for this hit."""
    if hit(name):
        crash(name)
