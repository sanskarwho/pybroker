"""Queues: the waiting lines inside the broker.

Responsibility:
    - First-in, first-out line of messages that are ready for delivery.
    - Track in-flight messages (handed to a consumer, not yet acknowledged).
    - Put a message back at the front when it is requeued (nack, disconnect, timeout),
      at once or after a retry delay.

Every message is in exactly one place: the ready line, the in-flight table, the
delayed table (waiting for a publish or retry delay to pass), or gone (acked, or
moved to another queue). The queue only moves messages between these places; the dispatcher
decides when. It knows nothing about connections or time, so it is tested alone.

Not durable: a crash loses everything here. The write-ahead log makes messages
survive, and recovery rebuilds queues with ``put``. In-flight state is
deliberately not saved, so after a restart every unacked message is ready
again; ``attempt`` comes back from the log's DELIVERED records.

Size limits are not enforced here: ``backpressure.py`` refuses a message before
it is stored.

Named ``queues`` (not ``queue``) to avoid confusion with the standard library module.
"""

from __future__ import annotations

import uuid
from collections import deque
from dataclasses import dataclass, replace

from pybroker.protocol import JsonValue


def new_message_id() -> str:
    """A broker-wide unique message id (ADR 0005).

    Random, not a counter: a counter kept in memory would restart after a crash
    and could reuse the id of a message recovered from the log.
    """
    return uuid.uuid4().hex


@dataclass(frozen=True)
class Message:
    """One message. ``attempt`` counts how often it has been handed out.

    ``body`` is shared, not copied: nothing may change it after ``put``.
    ``due_ms`` is when a delayed message may first be delivered, in milliseconds
    since 1970, so that it still means something after a restart.
    """

    id: str
    queue: str
    body: JsonValue
    attempt: int = 0
    due_ms: int | None = None
    topic: str | None = None  # if it was published to a topic


class UnknownMessageError(Exception):
    """An id is not in flight: unknown, already acked, or never delivered.

    ``queue`` is None when the message's queue is unknown or must not be revealed
    (the dispatcher refuses an ack from a connection that does not hold the
    message). The handler turns this into a non-fatal ERR with ``code``.
    """

    code = "UNKNOWN_MESSAGE"

    def __init__(self, queue: str | None, message_id: str) -> None:
        where = "" if queue is None else f" on queue {queue!r}"
        super().__init__(f"message {message_id!r} is not in flight{where}")
        self.queue = queue
        self.message_id = message_id


class MessageQueue:
    """A FIFO line of ready messages plus a table of in-flight ones.

    Synchronous on purpose: with no ``await`` inside, each operation runs whole
    under asyncio, so no locks are needed.
    """

    def __init__(self, name: str) -> None:
        self.name = name
        self._ready: deque[Message] = deque()
        self._ready_ids: set[str] = set()
        self._in_flight: dict[str, Message] = {}
        self._delayed: dict[str, Message] = {}

    @property
    def ready_count(self) -> int:
        return len(self._ready)

    @property
    def in_flight_count(self) -> int:
        return len(self._in_flight)

    @property
    def delayed_count(self) -> int:
        """Messages waiting for their publish or retry delay to pass."""
        return len(self._delayed)

    def __len__(self) -> int:
        """Messages not yet acked: ready, in flight and delayed."""
        return len(self._ready) + len(self._in_flight) + len(self._delayed)

    def put(self, message: Message) -> None:
        """Add ``message`` to the back of the line.

        Raises ValueError if it belongs to another queue or its id is already
        here; either is a bug (for example a log record replayed twice).
        """
        self._check_new(message)
        self._ready.append(message)
        self._ready_ids.add(message.id)

    def put_delayed(self, message: Message) -> None:
        """Add ``message`` but keep it aside until ``release``. Raises as ``put``."""
        self._check_new(message)
        self._delayed[message.id] = message

    def _check_new(self, message: Message) -> None:
        if message.queue != self.name:
            raise ValueError(f"message for queue {message.queue!r} put on {self.name!r}")
        if (
            message.id in self._ready_ids
            or message.id in self._in_flight
            or message.id in self._delayed
        ):
            raise ValueError(f"message {message.id!r} is already on queue {self.name!r}")

    def take(self) -> Message | None:
        """Hand out the front message and mark it in flight, or return None if empty.

        Does not wait: the dispatcher calls again when a message is put.
        """
        if not self._ready:
            return None
        message = self._ready.popleft()
        self._ready_ids.discard(message.id)
        delivered = replace(message, attempt=message.attempt + 1)
        self._in_flight[delivered.id] = delivered
        return delivered

    def ack(self, message_id: str) -> Message:
        """Forget an in-flight message for good and return it."""
        return self._pop_in_flight(message_id)

    def requeue(self, message_id: str, *, undelivered: bool = False) -> Message:
        """Move an in-flight message back to the front of the line and return it.

        Front, not back, to stay close to the original order. If several are
        requeued, the last one requeued is taken first. ``undelivered`` means it
        was handed out but never sent, so that attempt is not counted.
        """
        message = self._pop_in_flight(message_id)
        if undelivered:
            message = replace(message, attempt=message.attempt - 1)
        return self._put_front(message)

    def delay(self, message_id: str) -> Message:
        """Set an in-flight message aside until ``release``. The caller keeps the time."""
        message = self._pop_in_flight(message_id)
        self._delayed[message.id] = message
        return message

    def release(self, message_id: str) -> Message:
        """A delayed message may be delivered now: move it into the line.

        A retry goes to the front, close to its original place. A message never
        delivered goes to the back, as if it had been published at this moment.
        """
        message = self._delayed.pop(message_id)
        if message.attempt > 0:
            return self._put_front(message)
        self._ready.append(message)
        self._ready_ids.add(message.id)
        return message

    def _put_front(self, message: Message) -> Message:
        self._ready.appendleft(message)
        self._ready_ids.add(message.id)
        return message

    def _pop_in_flight(self, message_id: str) -> Message:
        try:
            return self._in_flight.pop(message_id)
        except KeyError:
            raise UnknownMessageError(self.name, message_id) from None
