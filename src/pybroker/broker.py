"""The command handler: connects the server to the router and the dispatcher.

Responsibility:
    - Carry out PUBLISH, SUBSCRIBE, ACK and NACK by calling the router and the
      dispatcher, and return the OK or ERR the server sends back.
    - Turn the errors a client can cause with a valid command (QueueLimitError,
      UnknownMessageError) into non-fatal ERRs, so the connection carries on.
    - Tell the dispatcher when a connection ends.

Any other exception is a bug and is left to propagate: the server then closes
the connection without a reply, because the command may have half happened.

Not durable yet (ADR 0007): an OK for PUBLISH means the message is in memory,
not on disk. That is why ``pybroker serve`` does not start a broker until the
write-ahead log exists.
"""

from __future__ import annotations

import logging
from typing import assert_never

from pybroker.config import BrokerConfig
from pybroker.dispatcher import Dispatcher
from pybroker.protocol import Ack, Err, Nack, Ok, Publish, Subscribe
from pybroker.queues import Message, UnknownMessageError, new_message_id
from pybroker.router import QueueLimitError, Router
from pybroker.server import Connection, HandledCommand

logger = logging.getLogger(__name__)


class Broker:
    """The CommandHandler the server runs with: router plus dispatcher."""

    def __init__(self, config: BrokerConfig) -> None:
        self.router = Router(config.max_queues)
        self.dispatcher = Dispatcher()

    async def handle(self, connection: Connection, command: HandledCommand) -> Ok | Err:
        """Carry out ``command``. Never sends anything itself (see ``Dispatcher``)."""
        try:
            return self._carry_out(connection, command)
        except (QueueLimitError, UnknownMessageError) as exc:
            # Raised before anything changed, so "failed" is the whole truth.
            return Err(rid=command.rid, code=exc.code, message=str(exc), fatal=False)

    async def disconnected(self, connection: Connection) -> None:
        await self.dispatcher.disconnect(connection)

    def _carry_out(self, connection: Connection, command: HandledCommand) -> Ok:
        if isinstance(command, Publish):
            # Direct routing gives exactly one queue. Unpacking fails loudly if
            # topic routing ever returns more, because the OK has room for only
            # one id and fan-out needs its own design.
            (queue,) = self.router.route(command.queue)
            message = Message(id=new_message_id(), queue=queue, body=command.body)
            # ADR 0007: the write-ahead log will append an ADD record here,
            # before the message is put on the queue and before the OK.
            self.dispatcher.publish(message)
            return Ok(rid=command.rid, id=message.id)
        if isinstance(command, Subscribe):
            queue = self.router.declare(command.queue)
            self.dispatcher.subscribe(connection, queue, command.prefetch)
            return Ok(rid=command.rid)
        if isinstance(command, Ack):
            self.dispatcher.ack(connection, command.id)
            return Ok(rid=command.rid)
        if isinstance(command, Nack):
            self.dispatcher.nack(connection, command.id, command.requeue)
            return Ok(rid=command.rid)
        assert_never(command)
