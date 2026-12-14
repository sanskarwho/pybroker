"""Dispatcher: delivers messages to consumers and tracks acknowledgements.

Responsibility:
    - Hold the message queues, and remember which subscription holds each
      in-flight message, because ACK and NACK name a message only by its id.
    - Choose a consumer for each message: round-robin, skipping any consumer that
      already holds ``prefetch`` unacked messages.
    - On ACK: forget the message. On NACK: requeue it, or drop it if the consumer
      asked for no requeue (there is no dead-letter queue yet).
    - When a connection ends: requeue everything it held and forget its subscriptions.

Delivery guarantee is at-least-once (ADR 0001); the rules for acks are in ADR 0006.

Two kinds of work are kept apart on purpose:

    - Deciding who gets what (``_pump``) is synchronous. With no ``await`` inside,
      each operation runs whole, so no locks are needed, and nothing here ever
      waits on a network.
    - Writing DELIVER frames is done by one sender task per connection, which
      empties that connection's outbox. A consumer that reads slowly blocks only
      its own task, and its outbox never holds more than its prefetch.

Because ``publish``, ``subscribe``, ``ack`` and ``nack`` never send anything
themselves, a DELIVER triggered by a command cannot overtake the reply to it.

Not durable: a crash loses all of this. That is by design, since "who holds what"
only means something while those connections exist. After a restart every
unacked message is simply ready again, with the attempt count the log kept:
``on_deliver`` is called for each message handed out, and the broker writes a
DELIVERED record for it.

Not here yet (layer 2): ack timeouts, retries with backoff, the dead-letter queue.
"""

from __future__ import annotations

import asyncio
import logging
from collections import deque
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field
from typing import Protocol

from pybroker.protocol import Deliver, Reply
from pybroker.queues import Message, MessageQueue, UnknownMessageError

logger = logging.getLogger(__name__)


class Sender(Protocol):
    """The part of a connection the dispatcher needs. ``server.Connection`` fits it.

    Compared by identity, so each object is one client.
    """

    async def send(self, reply: Reply) -> None: ...

    def close(self) -> None:
        """End the connection; the server then reports it as disconnected."""
        ...


@dataclass(eq=False)
class _Subscription:
    """One connection reading from one queue."""

    connection: Sender
    queue: str
    prefetch: int
    # Messages handed to this subscription and not yet acked, in delivery order.
    # Includes ones still waiting in the outbox: they count against the prefetch.
    unacked: dict[str, Message] = field(default_factory=dict)

    def has_room(self) -> bool:
        return len(self.unacked) < self.prefetch


@dataclass(eq=False)
class _Client:
    """Per-connection delivery state: its subscriptions, outbox and sender task."""

    subscriptions: dict[str, _Subscription] = field(default_factory=dict)
    outbox: deque[tuple[_Subscription, Message]] = field(default_factory=deque)
    wake: asyncio.Event = field(default_factory=asyncio.Event)
    task: asyncio.Task[None] | None = None


class Dispatcher:
    """Owns the queues and decides which consumer receives each message."""

    def __init__(self, on_deliver: Callable[[Message], None] | None = None) -> None:
        # Called with each message as it is handed to a consumer. Must not raise
        # or block: it runs inside the synchronous pump.
        self._on_deliver = on_deliver
        self._queues: dict[str, MessageQueue] = {}
        # Per queue, the subscriptions in round-robin order. The front is next.
        self._consumers: dict[str, deque[_Subscription]] = {}
        self._clients: dict[Sender, _Client] = {}
        # Message id -> the subscription holding it. ACK and NACK carry no queue name.
        self._in_flight: dict[str, _Subscription] = {}

    # --- reading state, for stats and tests ------------------------------------

    def queue(self, name: str) -> MessageQueue | None:
        """The queue called ``name``, or None if nothing has used it yet."""
        return self._queues.get(name)

    def unacked(self, connection: Sender) -> tuple[Message, ...]:
        """Every message ``connection`` holds, across all its subscriptions."""
        client = self._clients.get(connection)
        if client is None:
            return ()
        return tuple(m for sub in client.subscriptions.values() for m in sub.unacked.values())

    # --- commands ----------------------------------------------------------------

    def publish(self, message: Message) -> None:
        """Add ``message`` to its queue and deliver it if a consumer has room."""
        self._queue(message.queue).put(message)
        self._pump(message.queue)

    def restore(self, messages: Iterable[Message]) -> None:
        """Put messages recovered from the log on their queues, in the order given.

        Each keeps its ``attempt``, so the next delivery continues the count.
        """
        names: set[str] = set()
        for message in messages:
            self._queue(message.queue).put(message)
            names.add(message.queue)
        for name in names:
            self._pump(name)

    def subscribe(self, connection: Sender, queue: str, prefetch: int) -> None:
        """Start delivering from ``queue`` to ``connection``, at most ``prefetch`` unacked.

        Subscribing again to the same queue only changes the prefetch. Lowering it
        takes nothing back; delivery pauses until acks bring the count under it.
        Must be called from inside the event loop: it may start a sender task.
        """
        if prefetch < 1:
            raise ValueError(f"prefetch must be at least 1, got {prefetch}")
        self._queue(queue)
        client = self._clients.get(connection)
        if client is None:
            client = _Client()
            client.task = asyncio.create_task(self._send_loop(connection, client))
            self._clients[connection] = client
        subscription = client.subscriptions.get(queue)
        if subscription is None:
            subscription = _Subscription(connection, queue, prefetch)
            client.subscriptions[queue] = subscription
            self._consumers.setdefault(queue, deque()).append(subscription)
        else:
            subscription.prefetch = prefetch
        self._pump(queue)

    def ack(self, connection: Sender, message_id: str) -> Message:
        """Forget message ``message_id`` for good and return it.

        Raises UnknownMessageError unless the message is in flight to ``connection``.
        """
        subscription = self._owned_by(connection, message_id)
        message = self._queues[subscription.queue].ack(message_id)
        self._forget(subscription, message_id)
        self._pump(subscription.queue)
        return message

    def nack(self, connection: Sender, message_id: str, requeue: bool) -> Message:
        """Give message ``message_id`` back: to the front of its queue, or dropped.

        Dropping is what the consumer asked for with ``requeue=False``. There is no
        dead-letter queue yet, so the message is gone; a warning records it.
        Raises UnknownMessageError unless the message is in flight to ``connection``.
        """
        subscription = self._owned_by(connection, message_id)
        queue = self._queues[subscription.queue]
        if requeue:
            message = queue.requeue(message_id)
        else:
            message = queue.ack(message_id)
            logger.warning(
                "dropped message %s from queue %r after NACK without requeue (attempt %d)",
                message.id,
                message.queue,
                message.attempt,
            )
        self._forget(subscription, message_id)
        self._pump(subscription.queue)
        return message

    async def disconnect(self, connection: Sender) -> None:
        """``connection`` has ended: requeue everything it held, drop its subscriptions.

        The state changes happen before the first ``await``, so no other task can
        see a half-cleaned connection. A connection that never subscribed is ignored.
        """
        client = self._clients.pop(connection, None)
        if client is None:
            return
        for subscription in client.subscriptions.values():
            self._consumers[subscription.queue].remove(subscription)
            queue = self._queues[subscription.queue]
            # requeue puts a message at the front, so going newest-first leaves
            # the oldest at the very front: the original order is kept.
            for message_id in reversed(subscription.unacked):
                queue.requeue(message_id)
                del self._in_flight[message_id]
            subscription.unacked.clear()
        client.outbox.clear()
        for name in client.subscriptions:
            self._pump(name)
        if client.task is not None:
            client.task.cancel()
            # wait, not await: awaiting a cancelled task raises CancelledError,
            # which could not be told apart from our own task being cancelled.
            await asyncio.wait([client.task])

    # --- internals ---------------------------------------------------------------

    def _queue(self, name: str) -> MessageQueue:
        queue = self._queues.get(name)
        if queue is None:
            queue = self._queues[name] = MessageQueue(name)
        return queue

    def _owned_by(self, connection: Sender, message_id: str) -> _Subscription:
        """The subscription holding ``message_id``, if it belongs to ``connection``.

        A message held by another connection is refused like an unknown one (ADR
        0006), and the error does not say which queue it is on.
        """
        subscription = self._in_flight.get(message_id)
        if subscription is None or subscription.connection is not connection:
            raise UnknownMessageError(None, message_id)
        return subscription

    def _forget(self, subscription: _Subscription, message_id: str) -> None:
        del subscription.unacked[message_id]
        del self._in_flight[message_id]

    def _pump(self, name: str) -> None:
        """Hand ready messages of queue ``name`` to consumers with room, round-robin.

        Only fills outboxes and wakes sender tasks; it never sends, so it is safe
        to call from inside a command handler.
        """
        queue = self._queues[name]
        consumers = self._consumers.get(name)
        if not consumers:
            return
        while queue.ready_count:
            subscription = _next_with_room(consumers)
            if subscription is None:
                return
            message = queue.take()
            assert message is not None  # ready_count was not zero
            subscription.unacked[message.id] = message
            self._in_flight[message.id] = subscription
            if self._on_deliver is not None:
                self._on_deliver(message)
            client = self._clients[subscription.connection]
            client.outbox.append((subscription, message))
            client.wake.set()

    async def _send_loop(self, connection: Sender, client: _Client) -> None:
        """Write this connection's DELIVER frames, one at a time, until it ends.

        A failed send leaves the messages in flight; ``disconnect`` requeues them.
        """
        try:
            while True:
                while client.outbox:
                    subscription, message = client.outbox.popleft()
                    # Skip a delivery overtaken while it waited: the consumer
                    # acked or nacked the id (it can know it from an earlier
                    # attempt) and the message may since have gone elsewhere.
                    if subscription.unacked.get(message.id) is not message:
                        continue
                    await connection.send(
                        Deliver(
                            queue=message.queue,
                            id=message.id,
                            body=message.body,
                            attempt=message.attempt,
                        )
                    )
                client.wake.clear()
                await client.wake.wait()
        except ConnectionError as exc:
            logger.info("stopped delivering to a closed connection: %s", exc)
        except Exception:
            # A bug. Close the connection so that disconnect() runs and requeues
            # what it held; otherwise those messages would be stuck in flight.
            logger.exception("delivery failed; closing the connection")
            connection.close()


def _next_with_room(consumers: deque[_Subscription]) -> _Subscription | None:
    """The next subscription in turn that can take a message, or None if all are full.

    The chosen one moves to the back, so the following message goes to the next.
    """
    for _ in range(len(consumers)):
        subscription = consumers[0]
        consumers.rotate(-1)
        if subscription.has_room():
            return subscription
    return None
