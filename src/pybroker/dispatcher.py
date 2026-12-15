"""Dispatcher: delivers messages to consumers and tracks acknowledgements.

Responsibility:
    - Hold back a message published with a delay until it is due (ADR 0013).
    - Hold the message queues, and remember which subscription holds each
      in-flight message, because ACK and NACK name a message only by its id.
    - Choose a consumer for each message: round-robin, skipping any consumer that
      already holds ``prefetch`` unacked messages.
    - On ACK: forget the message. On NACK: retry it later, or dead-letter it if
      the consumer asked for no requeue.
    - Take a message back when its consumer does not answer within the ack timeout.
    - When a connection ends: requeue everything it held and forget its subscriptions.
    - Move a message that has used up its attempts to its dead-letter queue.

Delivery guarantee is at-least-once (ADR 0001); the rules for acks are in ADR 0006
and those for retries and dead letters in ADR 0011 and ``retries.py``.

What happens to a message that was not acked:

    ===========================  =========================================
    NACK with requeue            retried after a backoff delay
    ack timeout                  retried after a backoff delay
    connection ended             requeued at once: the consumer failed, and
                                 another one may be waiting
    ... never actually sent      requeued at once, the attempt not counted
    any of these on the last     dead-letter queue (except "never sent")
    attempt
    NACK without requeue         dead-letter queue; dropped if already on one
    ===========================  =========================================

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
``on_deliver`` is called for each message as it is sent, and the broker writes a
DELIVERED record for it. Timers are lost too. A message that was waiting for its
retry is ready at once after a restart; one published with a delay carries its due
time, so ``restore`` starts a new timer for whatever is left of it.
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections import deque
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field, replace
from typing import Protocol

from pybroker.protocol import Deliver, Reply
from pybroker.queues import Message, MessageQueue, UnknownMessageError
from pybroker.retries import RetryPolicy, dead_letter_queue, is_dead_letter_queue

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
class _Delivery:
    """One in-flight message: who holds it, and since it was sent, its deadline."""

    subscription: _Subscription
    # None until the DELIVER is being written. The clock starts then and not when
    # the message joined the outbox, so waiting behind others costs it nothing.
    timer: asyncio.TimerHandle | None = None


@dataclass(eq=False)
class _Client:
    """Per-connection delivery state: its subscriptions, outbox and sender task."""

    subscriptions: dict[str, _Subscription] = field(default_factory=dict)
    outbox: deque[tuple[_Subscription, Message]] = field(default_factory=deque)
    wake: asyncio.Event = field(default_factory=asyncio.Event)
    task: asyncio.Task[None] | None = None


class Dispatcher:
    """Owns the queues and decides which consumer receives each message."""

    def __init__(
        self,
        policy: RetryPolicy | None = None,
        *,
        on_deliver: Callable[[Message], None] | None = None,
        on_dead_letter: Callable[[Message], None] | None = None,
    ) -> None:
        self._policy = policy or RetryPolicy()
        # Called with each message just before it is sent, and with each message
        # just before it joins its dead-letter queue. Must not raise or block.
        self._on_deliver = on_deliver
        self._on_dead_letter = on_dead_letter
        self._queues: dict[str, MessageQueue] = {}
        # Per queue, the subscriptions in round-robin order. The front is next.
        self._consumers: dict[str, deque[_Subscription]] = {}
        self._clients: dict[Sender, _Client] = {}
        # Message id -> its delivery. ACK and NACK carry no queue name.
        self._in_flight: dict[str, _Delivery] = {}

    # --- reading state, for stats and tests ------------------------------------

    def queue(self, name: str) -> MessageQueue | None:
        """The queue called ``name``, or None if nothing has used it yet."""
        return self._queues.get(name)

    def consumer_count(self, name: str) -> int:
        """How many connections are subscribed to queue ``name``."""
        return len(self._consumers.get(name, ()))

    def unacked(self, connection: Sender) -> tuple[Message, ...]:
        """Every message ``connection`` holds, across all its subscriptions."""
        client = self._clients.get(connection)
        if client is None:
            return ()
        return tuple(m for sub in client.subscriptions.values() for m in sub.unacked.values())

    # --- commands ----------------------------------------------------------------

    def publish(self, message: Message) -> None:
        """Add ``message`` to its queue and deliver it if it is due and a consumer has room.

        Must be called from inside the event loop: a delayed message starts a timer.
        """
        self._add(message)
        self._pump(message.queue)

    def restore(self, messages: Iterable[Message]) -> None:
        """Put messages recovered from the log on their queues, in the order given.

        Each keeps its ``attempt``, so the next delivery continues the count. One
        that has none left goes to its dead-letter queue: otherwise a message that
        brings the broker down could escape the limit forever.
        """
        names: set[str] = set()
        for message in messages:
            if self._policy.exhausted(message.queue, message.attempt):
                self._dead_letter(message, "no attempts left after a restart")
                continue
            self._add(message)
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

    def nack(self, connection: Sender, message_id: str, requeue: bool) -> Message | None:
        """Give message ``message_id`` back, to be retried or dead-lettered.

        Returns the message, on its dead-letter queue if it went there. Returns
        None if it is gone for good: rejected without requeue by a consumer of a
        dead-letter queue, which has nowhere further to send it.
        Raises UnknownMessageError unless the message is in flight to ``connection``.
        """
        subscription = self._owned_by(connection, message_id)
        message = subscription.unacked[message_id]
        result: Message | None
        self._forget(subscription, message_id)
        if requeue:
            result = self._retry(message, "NACK")
        else:
            self._queues[message.queue].ack(message_id)
            if is_dead_letter_queue(message.queue):
                logger.warning(
                    "dropped message %s from %r after NACK without requeue",
                    message.id,
                    message.queue,
                )
                result = None
            else:
                result = self._dead_letter(message, "NACK without requeue")
        self._pump(subscription.queue)
        return result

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
            back: list[tuple[str, bool]] = []
            for message in list(subscription.unacked.values()):
                sent = self._in_flight[message.id].timer is not None
                self._forget(subscription, message.id)
                if sent and self._policy.exhausted(message.queue, message.attempt):
                    queue.ack(message.id)
                    self._dead_letter(message, "the consumer disconnected")
                else:
                    back.append((message.id, not sent))
            # requeue puts a message at the front, so going newest-first leaves
            # the oldest at the very front: the original order is kept.
            for message_id, undelivered in reversed(back):
                queue.requeue(message_id, undelivered=undelivered)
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

    def _add(self, message: Message) -> None:
        """Put ``message`` in line, or aside with a timer if it is not due yet.

        The due time is wall-clock time, the only kind a restart can read, but the
        wait is measured once and then kept by the event loop's own clock: changing
        the system clock does not disturb timers that are already running.
        """
        wait = 0.0 if message.due_ms is None else message.due_ms / 1000 - time.time()
        if wait <= 0:
            self._queue(message.queue).put(message)
            return
        self._queue(message.queue).put_delayed(message)
        asyncio.get_running_loop().call_later(wait, self._release, message)

    def _owned_by(self, connection: Sender, message_id: str) -> _Subscription:
        """The subscription holding ``message_id``, if it belongs to ``connection``.

        A message held by another connection is refused like an unknown one (ADR
        0006), and the error does not say which queue it is on.
        """
        delivery = self._in_flight.get(message_id)
        if delivery is None or delivery.subscription.connection is not connection:
            raise UnknownMessageError(None, message_id)
        return delivery.subscription

    def _forget(self, subscription: _Subscription, message_id: str) -> None:
        """``subscription`` no longer holds the message. Stops its ack timer."""
        del subscription.unacked[message_id]
        timer = self._in_flight.pop(message_id).timer
        if timer is not None:
            timer.cancel()

    def _retry(self, message: Message, reason: str) -> Message:
        """Deliver a failed in-flight message again after its backoff, or give up on it.

        The queue still counts it as in flight; its subscription has let go of it.
        """
        queue = self._queues[message.queue]
        if self._policy.exhausted(message.queue, message.attempt):
            queue.ack(message.id)
            return self._dead_letter(message, reason)
        delay = self._policy.delay(message.attempt)
        if delay <= 0:
            return queue.requeue(message.id)
        queue.delay(message.id)
        asyncio.get_running_loop().call_later(delay, self._release, message)
        return message

    def _release(self, message: Message) -> None:
        self._queues[message.queue].release(message.id)
        self._pump(message.queue)

    def _dead_letter(self, message: Message, reason: str) -> Message:
        """Put ``message``, already off its own queue, on its dead-letter queue.

        It keeps its id, so it can be traced, and starts counting attempts afresh.
        """
        moved = replace(message, queue=dead_letter_queue(message.queue), attempt=0, due_ms=None)
        logger.warning(
            "message %s moved from %r to %r after attempt %d: %s",
            message.id,
            message.queue,
            moved.queue,
            message.attempt,
            reason,
        )
        # Recorded first: the MOVE must come before any record of its new life.
        if self._on_dead_letter is not None:
            self._on_dead_letter(moved)
        self._queue(moved.queue).put(moved)
        self._pump(moved.queue)
        return moved

    def _timed_out(self, subscription: _Subscription, message: Message) -> None:
        """The consumer did not answer in time: take the message back.

        Its connection stays open, since it may only be slow. A late ACK is then
        refused as unknown, unless the same connection was given the message again.
        """
        logger.warning(
            "no answer for message %s from %r within %g s (attempt %d)",
            message.id,
            message.queue,
            self._policy.ack_timeout,
            message.attempt,
        )
        self._forget(subscription, message.id)
        self._retry(message, "ack timeout")
        self._pump(message.queue)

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
            self._in_flight[message.id] = _Delivery(subscription)
            client = self._clients[subscription.connection]
            client.outbox.append((subscription, message))
            client.wake.set()

    async def _send_loop(self, connection: Sender, client: _Client) -> None:
        """Write this connection's DELIVER frames, one at a time, until it ends.

        A failed send leaves the messages in flight; ``disconnect`` requeues them.
        """
        loop = asyncio.get_running_loop()
        timeout = self._policy.ack_timeout
        try:
            while True:
                while client.outbox:
                    subscription, message = client.outbox.popleft()
                    # Skip a delivery overtaken while it waited: the consumer
                    # acked or nacked the id (it can know it from an earlier
                    # attempt) and the message may since have gone elsewhere.
                    if subscription.unacked.get(message.id) is not message:
                        continue
                    self._in_flight[message.id].timer = loop.call_later(
                        timeout, self._timed_out, subscription, message
                    )
                    if self._on_deliver is not None:
                        self._on_deliver(message)
                    deliver = Deliver(
                        queue=message.queue,
                        id=message.id,
                        body=message.body,
                        attempt=message.attempt,
                        topic=message.topic,
                    )
                    async with asyncio.timeout(timeout):
                        await connection.send(deliver)
                client.wake.clear()
                await client.wake.wait()
        except TimeoutError:
            # The client reads nothing, so it will never answer either. Everything
            # behind this message is stuck in the outbox with no timer: give it all
            # back by ending the connection.
            logger.warning("closing a connection that did not read for %g s", timeout)
            connection.close()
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
