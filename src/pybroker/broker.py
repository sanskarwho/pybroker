"""The command handler: connects the server to the router, dispatcher and log.

Responsibility:
    - Carry out every command but HELLO by calling the router and the
      dispatcher, and return the OK or ERR the server sends back.
    - Turn the errors a client can cause with a valid command (QueueLimitError,
      QueueFullError, UnknownMessageError) into non-fatal ERRs, so the connection
      carries on.
    - Refuse a PUBLISH that would take the broker past its limits (ADR 0012).
    - Tell the dispatcher when a connection ends.
    - Write the log records that make it durable (ADR 0009): ADD before a
      message is queued and before its OK; ACK after the dispatcher accepted an
      ACK, before the OK; MOVE when a message goes to its dead-letter queue, and
      before the OK if a NACK without requeue sent it there; FANOUT, BIND and
      UNBIND for topics (ADR 0014); DELIVERED (best
      effort) each time a message is sent.
    - At start-up, put the messages recovered from the log back on their queues.

Any other exception is a bug or a failed log (StorageError) and is left to
propagate: the server then closes the connection without a reply, because the
command may have half happened.
"""

from __future__ import annotations

import heapq
import logging
import time
from collections.abc import Iterable
from typing import Protocol, assert_never

from pybroker import _failpoints
from pybroker.backpressure import Limits, QueueFullError, message_size
from pybroker.config import BrokerConfig
from pybroker.dispatcher import Dispatcher
from pybroker.protocol import (
    Ack,
    Bind,
    Err,
    JsonValue,
    Nack,
    Ok,
    Publish,
    PublishTopic,
    Stats,
    Subscribe,
    Unbind,
)
from pybroker.queues import Message, UnknownMessageError, new_message_id
from pybroker.replication import NotEnoughReplicasError, ReplicationHub
from pybroker.retries import RetryPolicy
from pybroker.router import BindingLimitError, QueueLimitError, Router
from pybroker.server import Connection, HandledCommand
from pybroker.stats import Counters
from pybroker.storage import AckRecord, AddRecord, BindRecord, FanoutRecord, Record, UnbindRecord

logger = logging.getLogger(__name__)


# The most queues one STATS reply lists, so that it always fits in a frame.
MAX_QUEUES_IN_STATS = 1000


class Log(Protocol):
    """What the broker needs from the write-ahead log. ``storage.WriteAheadLog`` fits it."""

    async def write(self, record: Record) -> None:
        """Return once ``record`` is durable as the fsync policy defines it."""
        ...

    def delivered(self, message_id: str) -> None:
        """Record a delivery, best effort. Must not block or raise."""
        ...

    def moved(self, message_id: str, queue: str) -> None:
        """Record a move to another queue without waiting. Must not block or raise."""
        ...

    async def flush(self) -> None:
        """Return once everything recorded so far is durable."""
        ...


class Broker:
    """The CommandHandler the server runs with: router, dispatcher and log."""

    def __init__(
        self, config: BrokerConfig, log: Log, replicas: ReplicationHub | None = None
    ) -> None:
        self.router = Router(config.max_queues, config.max_bindings)
        self._log = log
        self._replicas = replicas
        self.counters = Counters()
        self._started = time.monotonic()
        self.limits = Limits(
            max_queue_messages=config.max_queue_messages,
            max_pending_bytes=config.max_pending_bytes,
        )
        self.dispatcher = Dispatcher(
            RetryPolicy.from_config(config),
            on_deliver=self._delivered,
            on_dead_letter=self._dead_lettered,
        )

    def restore(
        self, messages: Iterable[Message], bindings: Iterable[tuple[str, str]] = ()
    ) -> None:
        """Put messages and bindings recovered from the log back, before the server starts."""
        messages = list(messages)
        self.router.restore({message.queue for message in messages}, bindings)
        for message in messages:
            self.limits.hold(message.id, message.queue, message_size(message.body))
        self.dispatcher.restore(messages)

    async def handle(self, connection: Connection, command: HandledCommand) -> Ok | Err:
        """Carry out ``command``. Never sends anything itself (see ``Dispatcher``)."""
        try:
            return await self._carry_out(connection, command)
        except (
            QueueFullError,
            QueueLimitError,
            BindingLimitError,
            NotEnoughReplicasError,
            UnknownMessageError,
        ) as exc:
            if not isinstance(exc, UnknownMessageError):
                self.counters.refused += 1
            # Raised before anything was stored, so "failed" is the whole truth.
            return Err(rid=command.rid, code=exc.code, message=str(exc), fatal=False)

    async def disconnected(self, connection: Connection) -> None:
        await self.dispatcher.disconnect(connection)

    def _delivered(self, message: Message) -> None:
        """``message`` is about to be sent to a consumer."""
        self.counters.delivered += 1
        if message.attempt > 1:
            self.counters.redelivered += 1
        self._log.delivered(message.id)

    def _dead_lettered(self, message: Message) -> None:
        """``message`` is about to join its dead-letter queue, ``message.queue``."""
        self.router.add_internal(message.queue)
        self.limits.move(message.id, message.queue)
        self.counters.dead_lettered += 1
        _failpoints.crash_at("dead_letter.before_record")
        self._log.moved(message.id, message.queue)

    async def _carry_out(self, connection: Connection, command: HandledCommand) -> Ok:
        if self._replicas is not None and isinstance(
            command, Publish | PublishTopic | Bind | Unbind
        ):
            self._replicas.check_ready()  # these wait for the followers
        if isinstance(command, Publish):
            return await self._publish(command)
        if isinstance(command, PublishTopic):
            return await self._publish_topic(command)
        if isinstance(command, Subscribe):
            queue = self.router.declare(command.queue)
            self.dispatcher.subscribe(connection, queue, command.prefetch)
            return Ok(rid=command.rid)
        if isinstance(command, Ack):
            # The dispatcher first: it refuses an ack from a connection that does
            # not hold the message, and an ACK record written for that would
            # delete someone else's message at the next recovery.
            self.dispatcher.ack(connection, command.id)
            self.limits.release(command.id)
            await self._log.write(AckRecord(command.id))
            _failpoints.crash_at("ack.after_record")
            self.counters.acked += 1
            return Ok(rid=command.rid)
        if isinstance(command, Nack):
            kept = self.dispatcher.nack(connection, command.id, command.requeue)
            if kept is None:  # rejected from a dead-letter queue: gone for good
                self.limits.release(command.id)
                await self._log.write(AckRecord(command.id))
            elif not command.requeue:
                await self._log.flush()  # the MOVE record, already appended
                _failpoints.crash_at("dead_letter.after_record")
            return Ok(rid=command.rid)
        if isinstance(command, Bind):
            self.router.bind(command.queue, command.pattern)
            # Written even if it existed: the BIND that made it may still be waiting
            # for its fsync, and this OK promises the same. Compaction drops repeats.
            await self._log.write(BindRecord(command.queue, command.pattern))
            return Ok(rid=command.rid)
        if isinstance(command, Unbind):
            self.router.unbind(command.queue, command.pattern)
            await self._log.write(UnbindRecord(command.queue, command.pattern))
            return Ok(rid=command.rid)
        if isinstance(command, Stats):
            return Ok(rid=command.rid, stats=self.stats())
        assert_never(command)

    def stats(self) -> dict[str, JsonValue]:
        """A snapshot for STATS. Lists the queues holding the most messages first."""
        names = self.router.queues
        listed = heapq.nsmallest(
            MAX_QUEUES_IN_STATS, names, key=lambda name: (-self.limits.count(name), name)
        )
        return {
            "uptime_seconds": round(time.monotonic() - self._started, 3),
            "pending_bytes": self.limits.pending_bytes,
            "max_pending_bytes": self.limits.max_pending_bytes,
            "binding_count": len(self.router.bindings),
            "replicas": self._replicas.in_sync if self._replicas else 0,
            "queue_count": len(names),
            "totals": self.counters.snapshot(),
            "queues": [self._queue_stats(name) for name in listed],
        }

    def _queue_stats(self, name: str) -> dict[str, JsonValue]:
        queue = self.dispatcher.queue(name)  # None if it was only bound or declared
        return {
            "name": name,
            "ready": queue.ready_count if queue else 0,
            "in_flight": queue.in_flight_count if queue else 0,
            "delayed": queue.delayed_count if queue else 0,
            "consumers": self.dispatcher.consumer_count(name),
        }

    async def _publish(self, command: Publish) -> Ok:
        message_id = new_message_id()
        # Before routing, so a refused publish does not even create its queue.
        self.limits.reserve(message_id, command.queue, message_size(command.body))
        try:
            (queue,) = self.router.route(command.queue)
        except QueueLimitError:
            self.limits.release(message_id)
            raise
        due_ms = _due_ms(command.delay_ms)
        record = AddRecord(message_id, queue, command.body, due_ms)
        await self._store(record, [Message(message_id, queue, command.body, due_ms=due_ms)])
        return Ok(rid=command.rid, id=message_id)

    async def _publish_topic(self, command: PublishTopic) -> Ok:
        copies = [(new_message_id(), queue) for queue in self.router.match(command.topic)]
        if not copies:
            return Ok(rid=command.rid, queues=0)
        self._reserve_all(copies, command.body)
        due_ms = _due_ms(command.delay_ms)
        record = FanoutRecord(command.topic, command.body, tuple(copies), due_ms)
        messages = [
            Message(message_id, queue, command.body, due_ms=due_ms, topic=command.topic)
            for message_id, queue in copies
        ]
        await self._store(record, messages)
        return Ok(rid=command.rid, queues=len(copies))

    def _reserve_all(self, copies: list[tuple[str, str]], body: JsonValue) -> None:
        """Make room for every copy, or for none and raise QueueFullError."""
        size = message_size(body)
        reserved: list[str] = []
        try:
            for message_id, queue in copies:
                self.limits.reserve(message_id, queue, size)
                reserved.append(message_id)
        except QueueFullError:
            for message_id in reserved:
                self.limits.release(message_id)
            raise

    async def _store(self, record: AddRecord | FanoutRecord, messages: list[Message]) -> None:
        """Make a publish durable, then queue its messages. Room is already reserved.

        Durable before it is queued: a consumer never works on a message that a
        crash could still make vanish. Durable before the OK: that is what the OK
        promises.
        """
        try:
            _failpoints.crash_at("publish.before_add")
            await self._log.write(record)
            _failpoints.crash_at("publish.after_add")
        except BaseException:  # including a cancelled command
            for message in messages:
                self.limits.release(message.id)
            raise
        for message in messages:
            self.counters.published += 1
            self.dispatcher.publish(message)


def _due_ms(delay_ms: int) -> int | None:
    """When a message may be delivered. A moment, not a duration, so that time the
    broker spends down counts (ADR 0013)."""
    return time.time_ns() // 1_000_000 + delay_ms if delay_ms else None
