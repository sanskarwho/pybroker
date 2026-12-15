"""Client library: what applications import to talk to the broker.

Typical use::

    client = await Client.connect("127.0.0.1", 5555)
    async with client:
        message_id = await client.publish("emails", {"to": "asha"})

        subscription = await client.subscribe("emails", prefetch=10)
        async for message in subscription:
            send_email(message.body)   # must be safe to do twice
            await message.ack()

Delivery is at-least-once (ADR 0001): the same message can arrive again, after
a crash, a disconnect or a lost ack. A consumer must be idempotent: handling a
message twice must have the same effect as handling it once. ``attempt > 1``
means it was delivered before, but ``attempt == 1`` does not prove it was not:
the broker records deliveries best effort, so a crash can make a count low.

Responsibility:
    - Open the connection and send HELLO before anything else (ADR 0003).
    - Match each reply to its command by ``rid``, while DELIVER frames for
      subscriptions arrive in between.
    - Hand each DELIVER to the right subscription, and send acks on the
      connection that received the message (ADR 0006).
    - Turn every way a command can end into a return value or an exception that
      says what is known about it (see the exception classes below).

How it works: one reader task is the only code that reads the socket. Commands
register a future in ``_pending`` under their rid just before they are written,
and the reader resolves it when the reply comes. Replies come back in the order
commands were sent (the broker handles one at a time), so ``_pending``, in
insertion order, is also the order the replies will arrive in.

The reader never waits for the application. A subscription's buffer has no
limit in code, but the broker never sends more than ``prefetch`` unacked
messages, and a buffered message is unacked, so the buffer holds at most
``prefetch``. If the reader waited for room instead, the OK for the
application's own ack would sit unread behind a DELIVER and both would wait
forever.

Nothing here is durable, and nothing needs to be: the broker is the source of
truth. If this process dies, the broker sees the connection close and requeues
what it had handed us. If the broker dies, every command waiting for a reply
fails with ``OutcomeUnknownError``.

Deliberately not here: automatic reconnect (ADR 0008 explains why) and producer
de-duplication.
"""

from __future__ import annotations

import asyncio
import itertools
import logging
import math
import ssl
from collections import deque
from types import TracebackType

from pybroker.protocol import (
    DEFAULT_MAX_FRAME_BYTES,
    MAX_DELAY_MS,
    PROTOCOL_VERSION,
    Ack,
    Bind,
    Command,
    Deliver,
    Err,
    Hello,
    JsonValue,
    Nack,
    Ok,
    ProtocolError,
    Publish,
    PublishTopic,
    Reply,
    Stats,
    Subscribe,
    Unbind,
    decode_reply,
    encode_command,
    encode_frame,
    read_frame,
)

logger = logging.getLogger(__name__)

DEFAULT_TIMEOUT_SECONDS = 10.0
# Unacked messages the broker may send one subscription at once. Also the most a
# subscription's buffer can hold. Higher is faster; lower spreads work more evenly.
DEFAULT_PREFETCH = 10
# How long close() lets the socket flush before cutting it off.
_CLOSE_TIMEOUT_SECONDS = 1.0


# --- Exceptions -----------------------------------------------------------------


class ClientError(Exception):
    """Base class for every error this module raises on purpose."""


class BrokerError(ClientError):
    """The broker answered the command with ERR.

    A non-fatal error (``QUEUE_LIMIT``, ``BAD_FIELD``, ...) means the command was
    not carried out and the connection is still usable. A fatal one means the
    broker is closing the connection; the client is then unusable.
    """

    def __init__(self, code: str, message: str, *, fatal: bool) -> None:
        super().__init__(f"{code}: {message}")
        self.code = code
        self.message = message
        self.fatal = fatal


class QueueFullError(BrokerError):
    """The broker refused a PUBLISH because it holds too many unacked messages.

    Nothing was stored, so publishing the same message again cannot create a
    duplicate. Wait before trying again, longer each time, or drop the message or
    slow its source. The connection still works, and acks on it help to make room.
    """


class ConnectionLostError(ClientError):
    """The connection is gone.

    Raised as this exact class, it means the command was never sent, so retrying
    it on a new connection cannot create a duplicate.
    """


class OutcomeUnknownError(ConnectionLostError):
    """The command was sent, but the connection ended before its reply arrived.

    The broker may or may not have carried it out. Retrying a PUBLISH after this
    can store the message twice (ADR 0001); consumers must be idempotent.
    """


class CommandTimeoutError(OutcomeUnknownError):
    """No reply within the command timeout. The client has closed the connection.

    The broker handles one command at a time and replies in order, so a reply
    that does not come means everything behind it is stuck too.
    """


# --- Client ---------------------------------------------------------------------


class Client:
    """One connection to the broker. Safe to share between tasks.

    Create it with ``await Client.connect(...)``, not the constructor.
    """

    def __init__(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
        *,
        command_timeout: float,
        max_frame_bytes: int,
    ) -> None:
        self._reader = reader
        self._writer = writer
        self._command_timeout = command_timeout
        self._max_frame_bytes = max_frame_bytes
        self._rids = itertools.count()
        # rid -> future, for every command written and not yet answered, in the
        # order sent. A future whose caller gave up (cancelled) stays here until
        # its reply arrives, so the order still matches the broker's replies.
        self._pending: dict[int, asyncio.Future[Ok]] = {}
        self._send_lock = asyncio.Lock()
        self._subscriptions: dict[str, Subscription] = {}
        self._closing = False  # close() was called: no new commands
        self._lost: str | None = None  # why the connection ended, once it has
        self._reader_task = asyncio.create_task(self._read_loop())

    @classmethod
    async def connect(
        cls,
        host: str,
        port: int,
        *,
        connect_timeout: float = DEFAULT_TIMEOUT_SECONDS,
        command_timeout: float = DEFAULT_TIMEOUT_SECONDS,
        max_frame_bytes: int = DEFAULT_MAX_FRAME_BYTES,
        token: str | None = None,
        tls: ssl.SSLContext | None = None,
    ) -> Client:
        """Open a connection and complete the HELLO handshake.

        ``token`` is the shared secret, if the broker requires one. ``tls`` turns on
        TLS: use ``ssl.create_default_context()``, with ``cafile=`` for a private
        certificate. Never send a token without TLS outside your own machine.

        Raises OSError (including TimeoutError) if the broker cannot be reached or its
        certificate is not trusted, and BrokerError if it refuses the handshake, for
        example with ``AUTH_FAILED``. A failed handshake leaves nothing open.
        """
        async with asyncio.timeout(connect_timeout):
            reader, writer = await asyncio.open_connection(host, port, ssl=tls)
        client = cls(
            reader, writer, command_timeout=command_timeout, max_frame_bytes=max_frame_bytes
        )
        try:
            ok = await client._call(Hello(rid=client._next_rid(), token=token))
            if ok.version != PROTOCOL_VERSION:
                raise ClientError(f"broker answered HELLO with version {ok.version!r}")
        except BaseException:
            client._shut("the handshake failed", clean=False)
            await client.close()
            raise
        return client

    @property
    def closed(self) -> bool:
        """True once the connection has ended, by close() or otherwise."""
        return self._lost is not None

    async def publish(self, queue: str, body: JsonValue, *, delay: float = 0) -> str:
        """Store ``body`` on ``queue`` and return the id the broker gave it.

        With ``delay``, the broker stores it now and delivers it no earlier than that
        many seconds later, even if it restarts in between.

        Returning means the broker has the message. On OutcomeUnknownError it may
        or may not: publishing again can create a duplicate, with a new id.
        Raises QueueFullError if the broker has no room; try again later.
        Raises ValueError (before sending) if the body cannot be encoded as JSON or
        the frame would be larger than ``max_frame_bytes``, or if ``delay`` is negative or
        over a year.
        """
        delay_ms = _milliseconds(delay)
        ok = await self._call(
            Publish(rid=self._next_rid(), queue=queue, body=body, delay_ms=delay_ms)
        )
        if ok.id is None:
            self._shut("the broker's OK for PUBLISH had no message id", clean=False)
            raise OutcomeUnknownError("the broker's OK for PUBLISH had no message id")
        return ok.id

    async def publish_topic(self, topic: str, body: JsonValue, *, delay: float = 0) -> int:
        """Store a copy of ``body`` on every queue bound to a pattern matching ``topic``.

        Returns how many queues that was. Zero means that nobody has asked for this
        topic, and the message is gone. All copies are stored or none: if one of the
        queues is full, this raises QueueFullError and the others get nothing.
        Other errors and ``delay`` are as for ``publish``.
        """
        delay_ms = _milliseconds(delay)
        ok = await self._call(
            PublishTopic(rid=self._next_rid(), topic=topic, body=body, delay_ms=delay_ms)
        )
        if ok.queues is None:
            self._shut("the broker's OK for PUBLISH_TOPIC had no queue count", clean=False)
            raise OutcomeUnknownError("the broker's OK for PUBLISH_TOPIC had no queue count")
        return ok.queues

    async def bind(self, queue: str, pattern: str) -> None:
        """From now on, copy messages to ``queue`` if their topic matches ``pattern``.

        Topics are words joined by dots. In a pattern, ``*`` stands for one word and
        ``#`` for any number of words. The queue is created if needed, the binding
        lasts until ``unbind``, even if the broker restarts, and binding twice is
        harmless. Consumers that share a queue share its messages; a group that should
        see every message needs a queue of its own.
        """
        await self._call(Bind(rid=self._next_rid(), queue=queue, pattern=pattern))

    async def unbind(self, queue: str, pattern: str) -> None:
        """Undo ``bind``. Messages already on the queue stay. Harmless if not bound."""
        await self._call(Unbind(rid=self._next_rid(), queue=queue, pattern=pattern))

    async def stats(self) -> dict[str, JsonValue]:
        """What the broker is doing: totals since it started, and each queue's state.

        The fields are listed in docs/protocol.md. Totals only go up until the
        broker restarts; for a rate, ask twice and divide the difference.
        """
        ok = await self._call(Stats(rid=self._next_rid()))
        return ok.stats or {}

    async def subscribe(self, queue: str, *, prefetch: int = DEFAULT_PREFETCH) -> Subscription:
        """Start receiving messages from ``queue``; returns once the broker agreed.

        At most ``prefetch`` messages are unacked at once, counting the ones
        waiting in the subscription and the ones the application is working on.
        Subscribing again to the same queue returns the same Subscription with
        the new prefetch (ADR 0006). There is no unsubscribe: a subscription
        lasts as long as the connection.
        """
        self._check_open()  # a subscription added after _shut would never end
        subscription = self._subscriptions.get(queue)
        is_new = subscription is None
        if subscription is None:
            # Registered before sending: the first DELIVER can come right behind
            # the OK, and the reader may handle it before this coroutine resumes.
            subscription = self._subscriptions[queue] = Subscription(queue, prefetch)
        try:
            await self._call(Subscribe(rid=self._next_rid(), queue=queue, prefetch=prefetch))
        except BrokerError:
            # Refused, so the broker will send nothing for it. (If the outcome is
            # unknown, the connection is gone and _shut has ended it already.)
            if is_new:
                del self._subscriptions[queue]
            raise
        subscription.prefetch = prefetch
        return subscription

    async def close(self) -> None:
        """End the connection cleanly.

        New commands are refused at once. Commands already sent get up to the
        command timeout to be answered; any still waiting after that fail with
        OutcomeUnknownError. Calling close() again is harmless.

        Subscriptions stop (an ``async for`` over one ends normally), and messages
        not yet acked, including ones still buffered, go back to the broker,
        which delivers them again, to another consumer if there is one.
        """
        self._closing = True
        if self._lost is None:
            waiting = [f for f in self._pending.values() if not f.done()]
            if waiting:
                await asyncio.wait(waiting, timeout=self._command_timeout)
            self._shut("the client was closed", clean=True)
            try:
                async with asyncio.timeout(_CLOSE_TIMEOUT_SECONDS):
                    await self._writer.wait_closed()
            except OSError:  # includes TimeoutError
                self._writer.transport.abort()
        # wait, not await: the reader task never raises, and this does not turn
        # our own cancellation into something else.
        await asyncio.wait([self._reader_task])

    async def __aenter__(self) -> Client:
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        await self.close()

    # --- sending ------------------------------------------------------------------

    def _next_rid(self) -> int:
        return next(self._rids)

    async def _settle(self, command: Ack | Nack) -> bool:
        """Send an ACK or NACK. False if the broker no longer held the message."""
        try:
            await self._call(command)
        except BrokerError as exc:
            if exc.code != "UNKNOWN_MESSAGE":
                raise
            # ADR 0006: not in flight to us any more, so it has been or will be
            # delivered again. Not a failure for an idempotent consumer.
            logger.warning(
                "broker no longer held message %s; it will be delivered again", command.id
            )
            return False
        return True

    def _check_open(self) -> None:
        if self._lost is not None:
            raise ConnectionLostError(f"not sent: {self._lost}")
        if self._closing:
            raise ConnectionLostError("not sent: the client is closing")

    async def _call(self, command: Command) -> Ok:
        """Send ``command`` and wait for its OK. An ERR raises BrokerError."""
        body = encode_command(command)  # ValueError or TypeError for a bad body
        if len(body) > self._max_frame_bytes:
            # Checked here because the broker's answer, FRAME_TOO_LARGE, is fatal
            # and would end every subscription on this connection.
            raise ValueError(
                f"command of {len(body)} bytes exceeds the limit of {self._max_frame_bytes}"
            )
        frame = encode_frame(body)
        self._check_open()
        future: asyncio.Future[Ok] = asyncio.get_running_loop().create_future()
        sent = False
        try:
            async with asyncio.timeout(self._command_timeout):
                async with self._send_lock:
                    self._check_open()  # it may have ended while we waited
                    # Registered under the lock, right before writing, so the
                    # order of _pending is exactly the order on the wire.
                    self._pending[command.rid] = future
                    # write() buffers the whole frame at once, so being
                    # cancelled during drain() cannot leave half a frame.
                    self._writer.write(frame)
                    sent = True
                    await self._writer.drain()
                return await future
        except TimeoutError:
            name = type(command).__name__.upper()
            if not sent:
                self._shut(f"timed out waiting to send {name}", clean=False)
                raise ConnectionLostError(f"not sent: timed out waiting to send {name}") from None
            self._shut(f"no reply to {name} in time", clean=False)
            raise CommandTimeoutError(
                f"no reply to {name} within {self._command_timeout} s; connection closed"
            ) from None
        except ConnectionError as exc:  # drain() found the connection gone
            self._shut(f"sending failed: {exc}", clean=False)
            raise OutcomeUnknownError(f"connection lost while sending: {exc}") from exc
        finally:
            # If the reader set an exception just as we were cancelled, nobody
            # would read it and asyncio would log a warning. Mark it as read.
            if future.done() and not future.cancelled():
                future.exception()

    # --- receiving ----------------------------------------------------------------

    async def _read_loop(self) -> None:
        """Read every frame from the broker until the connection ends."""
        reason = "the broker closed the connection"
        try:
            while self._lost is None:
                body = await read_frame(self._reader, self._max_frame_bytes)
                if body is None:
                    break
                self._on_reply(decode_reply(body))
        except OSError as exc:  # reset, or the broker died mid-frame (IncompleteFrame)
            reason = f"connection lost: {exc}"
        except ProtocolError as exc:
            logger.error("closing the connection: the broker sent a bad frame: %s", exc)
            reason = f"the broker broke the protocol: {exc}"
        except Exception:
            logger.exception("closing the connection after an unexpected error")
            reason = "unexpected error in the client's reader"
        finally:
            self._shut(reason, clean=False)

    def _on_reply(self, reply: Reply) -> None:
        if isinstance(reply, Deliver):
            subscription = self._subscriptions.get(reply.queue)
            if subscription is None:
                raise ProtocolError("UNEXPECTED_DELIVER", f"DELIVER from {reply.queue!r}")
            subscription._push(Message(self, reply))
            return
        rid = reply.rid
        if rid is None:
            # The broker could not read the rid. Replies come in order, so this
            # answers the oldest command still waiting.
            rid = next(iter(self._pending), None)
        future = self._pending.pop(rid, None) if rid is not None else None
        if future is None:
            logger.warning("reply for rid %s, which no command is waiting for", reply.rid)
        elif not future.done():  # done means the caller gave up waiting
            if isinstance(reply, Ok):
                future.set_result(reply)
            else:
                error = QueueFullError if reply.code == "QUEUE_FULL" else BrokerError
                future.set_exception(error(reply.code, reply.message, fatal=reply.fatal))
        if isinstance(reply, Err) and reply.fatal:
            self._shut(f"fatal error from the broker: {reply.code}", clean=False)

    # --- ending -------------------------------------------------------------------

    def _shut(self, reason: str, *, clean: bool) -> None:
        """Mark the connection as ended and fail everything still waiting on it.

        Runs once; later calls do nothing. ``clean`` is True only for close(),
        which flushes the socket itself; any other ending cuts it off at once.
        """
        if self._lost is not None:
            return
        self._lost = reason
        pending = list(self._pending.values())
        self._pending.clear()
        for future in pending:
            if not future.done():
                future.set_exception(OutcomeUnknownError(f"no reply: {reason}"))
        for subscription in self._subscriptions.values():
            subscription._end(None if clean else reason)
        if clean:
            self._writer.close()
        else:
            logger.info("connection to the broker ended: %s", reason)
            self._writer.transport.abort()


def _milliseconds(delay: float) -> int:
    """Rounded up, so a message is never early."""
    if not 0 <= delay * 1000 <= MAX_DELAY_MS:  # also refuses NaN
        raise ValueError(f"delay must be between 0 and {MAX_DELAY_MS // 1000} seconds, got {delay}")
    return math.ceil(delay * 1000)


# --- Consuming ------------------------------------------------------------------


class Message:
    """One delivery. Settle it exactly once, with ack() or nack().

    It may be a repeat of a message already handled (see the module docstring),
    so the work done for it must be safe to do twice. A message belongs to the
    connection that received it: once that connection ends it cannot be acked,
    and the broker delivers it again.
    """

    __slots__ = ("queue", "id", "body", "attempt", "topic", "_client", "_settled")

    def __init__(self, client: Client, deliver: Deliver) -> None:
        self.queue = deliver.queue
        self.id = deliver.id
        self.body: JsonValue = deliver.body
        self.attempt = deliver.attempt  # 1 on first delivery, as far as the broker knows
        self.topic = deliver.topic  # None unless it was published to a topic
        self._client = client
        self._settled = False

    def __repr__(self) -> str:
        return f"Message(queue={self.queue!r}, id={self.id!r}, attempt={self.attempt})"

    async def ack(self) -> bool:
        """Tell the broker the work is done, so it forgets the message.

        Returns True once the broker confirms. Returns False if the broker no
        longer held it for us (UNKNOWN_MESSAGE): it has been or will be delivered
        again, which an idempotent consumer can ignore. Raises
        ConnectionLostError if the connection has ended (the broker then delivers
        it again) and OutcomeUnknownError if it ended before the reply.
        """
        self._mark_settled()
        return await self._client._settle(Ack(rid=self._client._next_rid(), id=self.id))

    async def nack(self, *, requeue: bool = True) -> bool:
        """Give the message back. Returns and raises as ack().

        With ``requeue`` it is delivered again after a delay that doubles with
        each attempt, until its attempts run out. Without, or once they have run
        out, it goes to the dead-letter queue ``<queue>.dlq``, which is read like
        any other queue. On a dead-letter queue, ``requeue=False`` deletes it.
        """
        self._mark_settled()
        command = Nack(rid=self._client._next_rid(), id=self.id, requeue=requeue)
        return await self._client._settle(command)

    def _mark_settled(self) -> None:
        # Checked locally: a second ack could only get UNKNOWN_MESSAGE, and it is
        # a bug in the application, not something that happened on the network.
        if self._settled:
            raise RuntimeError(f"message {self.id} was already acked or nacked")
        self._settled = True


class Subscription:
    """Messages from one queue, in the order the broker sends them.

    Iterate with ``async for``. Several tasks may iterate the same subscription;
    each message goes to one of them. Iteration ends normally after
    ``Client.close()`` and raises ConnectionLostError if the connection was lost.
    Either way, messages still buffered are dropped, not handed out: they can no
    longer be acked, and the broker delivers them again.
    """

    def __init__(self, queue: str, prefetch: int) -> None:
        self.queue = queue
        self.prefetch = prefetch
        self._buffer: deque[Message] = deque()
        self._changed = asyncio.Event()
        self._ended = False
        self._lost: str | None = None  # why, if the connection was lost

    @property
    def buffered(self) -> int:
        """Messages received and not yet handed to the application."""
        return len(self._buffer)

    def __aiter__(self) -> Subscription:
        return self

    async def __anext__(self) -> Message:
        while True:
            if self._ended:
                if self._lost is not None:
                    raise ConnectionLostError(self._lost)
                raise StopAsyncIteration
            if self._buffer:
                return self._buffer.popleft()
            self._changed.clear()
            await self._changed.wait()

    def _push(self, message: Message) -> None:
        self._buffer.append(message)
        self._changed.set()

    def _end(self, lost: str | None) -> None:
        self._ended = True
        self._lost = lost
        self._buffer.clear()
        self._changed.set()
