"""Backpressure: stop producers from filling the broker's memory.

Responsibility:
    - Count the messages held per queue and the bytes held in total.
    - Refuse a new message that would pass a limit (ADR 0012).

Refusing, not pausing: a paused connection could not deliver the ACKs queued
behind its publish, and ACKs are what makes room again.

Only new messages can be refused. Ones the broker already accepted, whether
recovered from the log or moved to a dead-letter queue, always count and are
never turned away. The counts live in memory only; start-up rebuilds them from
the recovered messages.
"""

from __future__ import annotations

import json
import logging

from pybroker.protocol import JsonValue

logger = logging.getLogger(__name__)

# Added to each body's size for the id, the bookkeeping and the Python objects,
# so that a flood of tiny messages is counted for what it really costs.
MESSAGE_OVERHEAD_BYTES = 1024


def message_size(body: JsonValue) -> int:
    """What one message counts for: its JSON size in bytes plus a fixed overhead."""
    encoded = json.dumps(body, separators=(",", ":"), ensure_ascii=False).encode()
    return len(encoded) + MESSAGE_OVERHEAD_BYTES


class QueueFullError(Exception):
    """A publish was refused because a limit is reached. Nothing was stored.

    The handler turns this into a non-fatal ERR with ``code``. Trying again later
    is safe: it cannot create a duplicate.
    """

    code = "QUEUE_FULL"


class Limits:
    """Tracks what the broker holds. Synchronous, so check and reserve are one step."""

    def __init__(self, *, max_queue_messages: int, max_pending_bytes: int) -> None:
        if max_queue_messages < 1 or max_pending_bytes < 1:
            raise ValueError("the queue and memory limits must be at least 1")
        self._max_queue_messages = max_queue_messages
        self._max_pending_bytes = max_pending_bytes
        self._held: dict[str, tuple[str, int]] = {}  # message id -> queue, size
        self._counts: dict[str, int] = {}
        self._refusing: set[str] = set()  # queues already warned about
        self.pending_bytes = 0

    @property
    def max_pending_bytes(self) -> int:
        return self._max_pending_bytes

    def count(self, queue: str) -> int:
        """Messages on ``queue``, not yet acked, plus publishes still being stored."""
        return self._counts.get(queue, 0)

    def reserve(self, message_id: str, queue: str, size: int) -> None:
        """Make room for a new message, or raise QueueFullError.

        Called before the message is written to the log. Checking only afterwards
        would let every publish waiting for the same fsync past the limit.
        """
        reason = None
        if self.count(queue) >= self._max_queue_messages:
            reason = f"queue {queue!r} holds its limit of {self._max_queue_messages} messages"
        elif self.pending_bytes + size > self._max_pending_bytes:
            reason = f"the broker holds its limit of {self._max_pending_bytes} bytes"
        if reason is not None:
            if queue not in self._refusing:  # once per episode, not once per publish
                self._refusing.add(queue)
                logger.warning("refusing publishes to %r: %s", queue, reason)
            raise QueueFullError(f"{reason}; try again later")
        self._refusing.discard(queue)
        self.hold(message_id, queue, size)

    def hold(self, message_id: str, queue: str, size: int) -> None:
        """Count a message without checking the limits: one recovered from the log."""
        self._held[message_id] = (queue, size)
        self._counts[queue] = self.count(queue) + 1
        self.pending_bytes += size

    def release(self, message_id: str) -> None:
        """The message is gone, or was never stored."""
        queue, size = self._held.pop(message_id)
        self.pending_bytes -= size
        left = self._counts[queue] - 1
        if left:
            self._counts[queue] = left
        else:
            del self._counts[queue]

    def move(self, message_id: str, queue: str) -> None:
        """The message went to another queue, whatever that queue's limit."""
        _, size = self._held[message_id]
        self.release(message_id)
        self.hold(message_id, queue, size)
