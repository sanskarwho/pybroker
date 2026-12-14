"""The command handler: connects the server to the router, dispatcher and log.

Responsibility:
    - Carry out PUBLISH, SUBSCRIBE, ACK and NACK by calling the router and the
      dispatcher, and return the OK or ERR the server sends back.
    - Turn the errors a client can cause with a valid command (QueueLimitError,
      UnknownMessageError) into non-fatal ERRs, so the connection carries on.
    - Tell the dispatcher when a connection ends.
    - Write the log records that make it durable (ADR 0009): ADD before a
      message is queued and before its OK; ACK after the dispatcher accepted an
      ACK or a NACK without requeue, before the OK; DELIVERED (best effort) each
      time the dispatcher hands a message out.
    - At start-up, put the messages recovered from the log back on their queues.

Any other exception is a bug or a failed log (StorageError) and is left to
propagate: the server then closes the connection without a reply, because the
command may have half happened.
"""

from __future__ import annotations

import logging
from collections.abc import Iterable
from typing import Protocol, assert_never

from pybroker import _failpoints
from pybroker.config import BrokerConfig
from pybroker.dispatcher import Dispatcher
from pybroker.protocol import Ack, Err, Nack, Ok, Publish, Subscribe
from pybroker.queues import Message, UnknownMessageError, new_message_id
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


class Broker:
    """The CommandHandler the server runs with: router, dispatcher and log."""

    def __init__(self, config: BrokerConfig, log: Log) -> None:
        self.router = Router(config.max_queues)
        self._log = log
        self.dispatcher = Dispatcher(on_deliver=lambda message: log.delivered(message.id))

    def restore(self, messages: Iterable[Message]) -> None:
        """Put messages recovered from the log back, before the server starts."""
        messages = list(messages)
        self.router.restore({message.queue for message in messages})
        self.dispatcher.restore(messages)

    async def handle(self, connection: Connection, command: HandledCommand) -> Ok | Err:
        """Carry out ``command``. Never sends anything itself (see ``Dispatcher``)."""
        try:
            return await self._carry_out(connection, command)
        except (QueueLimitError, UnknownMessageError) as exc:
            # Raised before anything changed, so "failed" is the whole truth.
            return Err(rid=command.rid, code=exc.code, message=str(exc), fatal=False)

    async def disconnected(self, connection: Connection) -> None:
        await self.dispatcher.disconnect(connection)

    async def _carry_out(self, connection: Connection, command: HandledCommand) -> Ok:
        if isinstance(command, Publish):
            # Direct routing gives exactly one queue. Unpacking fails loudly if
            # topic routing ever returns more, because the OK has room for only
            # one id and fan-out needs its own design.
            (queue,) = self.router.route(command.queue)
            message = Message(id=new_message_id(), queue=queue, body=command.body)
            # Durable before it is queued: a consumer never works on a message
            # that a crash could still make vanish. Durable before the OK: that
            # is what the OK promises.
            _failpoints.crash_at("publish.before_add")
            await self._log.write(AddRecord(message.id, queue, message.body))
            _failpoints.crash_at("publish.after_add")
            self.dispatcher.publish(message)
            return Ok(rid=command.rid, id=message.id)
        if isinstance(command, Subscribe):
            queue = self.router.declare(command.queue)
            self.dispatcher.subscribe(connection, queue, command.prefetch)
            return Ok(rid=command.rid)
        if isinstance(command, Ack):
            # The dispatcher first: it refuses an ack from a connection that does
            # not hold the message, and an ACK record written for that would
            # delete someone else's message at the next recovery.
            self.dispatcher.ack(connection, command.id)
            await self._log.write(AckRecord(command.id))
            _failpoints.crash_at("ack.after_record")
            return Ok(rid=command.rid)
        if isinstance(command, Nack):
            self.dispatcher.nack(connection, command.id, command.requeue)
            if not command.requeue:
                await self._log.write(AckRecord(command.id))
            return Ok(rid=command.rid)
        assert_never(command)
