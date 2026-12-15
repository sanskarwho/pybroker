"""The command handler: connects the server to the router, dispatcher and log.

Responsibility:
    - Carry out PUBLISH, SUBSCRIBE, ACK and NACK by calling the router and the
      dispatcher, and return the OK or ERR the server sends back.
    - Turn the errors a client can cause with a valid command (QueueLimitError,
      QueueFullError, UnknownMessageError) into non-fatal ERRs, so the connection
      carries on.
    - Refuse a PUBLISH that would take the broker past its limits (ADR 0012).
    - Tell the dispatcher when a connection ends.
    - Write the log records that make it durable (ADR 0009): ADD before a
      message is queued and before its OK; ACK after the dispatcher accepted an
      ACK, before the OK; MOVE when a message goes to its dead-letter queue, and
      before the OK if a NACK without requeue sent it there; DELIVERED (best
      effort) each time a message is sent.
    - At start-up, put the messages recovered from the log back on their queues.

Any other exception is a bug or a failed log (StorageError) and is left to
propagate: the server then closes the connection without a reply, because the
command may have half happened.
"""

from __future__ import annotations

import logging
import time
from collections.abc import Iterable
from typing import Protocol, assert_never

from pybroker import _failpoints
from pybroker.backpressure import Limits, QueueFullError, message_size
from pybroker.config import BrokerConfig
from pybroker.dispatcher import Dispatcher
from pybroker.protocol import Ack, Err, Nack, Ok, Publish, Subscribe
from pybroker.queues import Message, UnknownMessageError, new_message_id
from pybroker.retries import RetryPolicy
from pybroker.router import QueueLimitError, Router
from pybroker.server import Connection, HandledCommand
from pybroker.storage import AckRecord, AddRecord, Record

logger = logging.getLogger(__name__)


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

    def __init__(self, config: BrokerConfig, log: Log) -> None:
        self.router = Router(config.max_queues)
        self._log = log
        self.limits = Limits(
            max_queue_messages=config.max_queue_messages,
            max_pending_bytes=config.max_pending_bytes,
        )
        self.dispatcher = Dispatcher(
            RetryPolicy.from_config(config),
            on_deliver=lambda message: log.delivered(message.id),
            on_dead_letter=self._dead_lettered,
        )

    def restore(self, messages: Iterable[Message]) -> None:
        """Put messages recovered from the log back, before the server starts."""
        messages = list(messages)
        self.router.restore({message.queue for message in messages})
        for message in messages:
            self.limits.hold(message.id, message.queue, message_size(message.body))
        self.dispatcher.restore(messages)

    async def handle(self, connection: Connection, command: HandledCommand) -> Ok | Err:
        """Carry out ``command``. Never sends anything itself (see ``Dispatcher``)."""
        try:
            return await self._carry_out(connection, command)
        except (QueueFullError, QueueLimitError, UnknownMessageError) as exc:
            # Raised before anything was stored, so "failed" is the whole truth.
            return Err(rid=command.rid, code=exc.code, message=str(exc), fatal=False)

    async def disconnected(self, connection: Connection) -> None:
        await self.dispatcher.disconnect(connection)

    def _dead_lettered(self, message: Message) -> None:
        """``message`` is about to join its dead-letter queue, ``message.queue``."""
        self.router.add_internal(message.queue)
        self.limits.move(message.id, message.queue)
        _failpoints.crash_at("dead_letter.before_record")
        self._log.moved(message.id, message.queue)

    async def _carry_out(self, connection: Connection, command: HandledCommand) -> Ok:
        if isinstance(command, Publish):
            return await self._publish(command)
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
        assert_never(command)

    async def _publish(self, command: Publish) -> Ok:
        message_id = new_message_id()
        # Before routing, so a refused publish does not even create its queue.
        self.limits.reserve(message_id, command.queue, message_size(command.body))
        try:
            # Direct routing gives exactly one queue. Unpacking fails loudly if
            # topic routing ever returns more, because the OK has room for only
            # one id and fan-out needs its own design.
            (queue,) = self.router.route(command.queue)
            # A moment, not a duration, so that time the broker spends down counts.
            due_ms = time.time_ns() // 1_000_000 + command.delay_ms if command.delay_ms else None
            message = Message(id=message_id, queue=queue, body=command.body, due_ms=due_ms)
            # Durable before it is queued: a consumer never works on a message
            # that a crash could still make vanish. Durable before the OK: that
            # is what the OK promises.
            _failpoints.crash_at("publish.before_add")
            await self._log.write(AddRecord(message.id, queue, message.body, due_ms))
            _failpoints.crash_at("publish.after_add")
        except BaseException:  # including a cancelled command
            self.limits.release(message_id)
            raise
        self.dispatcher.publish(message)
        return Ok(rid=command.rid, id=message.id)
