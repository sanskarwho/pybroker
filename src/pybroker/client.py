"""Client library: what applications import to talk to the broker.

Typical use::

    client = await Client.connect("127.0.0.1", 5555)
    async with client:
        message_id = await client.publish("emails", {"to": "asha"})

Responsibility:
    - Open the connection and send HELLO before anything else (ADR 0003).
    - Match each reply to its command by ``rid``, while DELIVER frames for
      subscriptions arrive in between.
    - Turn every way a command can end into a return value or an exception that
      says what is known about it (see the exception classes below).

How it works: one reader task is the only code that reads the socket. Commands
register a future in ``_pending`` under their rid just before they are written,
and the reader resolves it when the reply comes. Replies come back in the order
commands were sent (the broker handles one at a time), so ``_pending``, in
insertion order, is also the order the replies will arrive in.

Nothing here is durable, and nothing needs to be: the broker is the source of
truth. If this process dies, the broker sees the connection close and requeues
what it had handed us. If the broker dies, every command waiting for a reply
fails with ``OutcomeUnknownError``.

Deliberately not here: automatic reconnect (ADR 0008 explains why), TLS, and
producer de-duplication.
"""

from __future__ import annotations

import asyncio
import itertools
import logging
from types import TracebackType

from pybroker.protocol import (
    DEFAULT_MAX_FRAME_BYTES,
    PROTOCOL_VERSION,
    Command,
    Deliver,
    Err,
    Hello,
    JsonValue,
    Ok,
    ProtocolError,
    Publish,
    Reply,
    decode_reply,
    encode_command,
    encode_frame,
    read_frame,
)

logger = logging.getLogger(__name__)

DEFAULT_TIMEOUT_SECONDS = 10.0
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
    ) -> Client:
        """Open a connection and complete the HELLO handshake.

        Raises OSError (including TimeoutError) if the broker cannot be reached,
        and BrokerError if it refuses the handshake, for example with
        ``UNSUPPORTED_VERSION``. A failed handshake leaves nothing open.
        """
        async with asyncio.timeout(connect_timeout):
            reader, writer = await asyncio.open_connection(host, port)
        client = cls(
            reader, writer, command_timeout=command_timeout, max_frame_bytes=max_frame_bytes
        )
        try:
            ok = await client._call(Hello(rid=client._next_rid()))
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

    async def publish(self, queue: str, body: JsonValue) -> str:
        """Store ``body`` on ``queue`` and return the id the broker gave it.

        Returning means the broker has the message. On OutcomeUnknownError it may
        or may not: publishing again can create a duplicate, with a new id.
        Raises ValueError (before sending) if the body cannot be encoded as JSON or
        the frame would be larger than ``max_frame_bytes``.
        """
        ok = await self._call(Publish(rid=self._next_rid(), queue=queue, body=body))
        if ok.id is None:
            self._shut("the broker's OK for PUBLISH had no message id", clean=False)
            raise OutcomeUnknownError("the broker's OK for PUBLISH had no message id")
        return ok.id

    async def close(self) -> None:
        """End the connection cleanly.

        New commands are refused at once. Commands already sent get up to the
        command timeout to be answered; any still waiting after that fail with
        OutcomeUnknownError. Calling close() again is harmless.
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
            raise ProtocolError("UNEXPECTED_DELIVER", f"DELIVER from {reply.queue!r}")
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
                future.set_exception(BrokerError(reply.code, reply.message, fatal=reply.fatal))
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
        if clean:
            self._writer.close()
        else:
            logger.info("connection to the broker ended: %s", reason)
            self._writer.transport.abort()
