"""Network layer: the front door of the broker.

Responsibility:
    - Listen on a TCP port and accept many clients at once (asyncio).
    - Speak TLS if configured, and check each client's token (ADR 0016).
    - Read frames from each connection, require HELLO, hand every other command
      to a CommandHandler, and write the reply back.
    - Tell the handler when a connection ends, so unacked messages can be returned.

Does not decide where a message goes and does not store anything, so a crash of
the broker loses nothing here: clients just see their connections drop.
"""

from __future__ import annotations

import asyncio
import logging
from typing import Protocol, TypeAlias

from pybroker.config import BrokerConfig
from pybroker.protocol import (
    Ack,
    Bind,
    Err,
    Hello,
    Nack,
    Ok,
    ProtocolError,
    Publish,
    PublishTopic,
    Replicate,
    Reply,
    Stats,
    Subscribe,
    Unbind,
    decode_command,
    encode_frame,
    encode_reply,
    read_frame,
)
from pybroker.security import is_loopback, server_tls, token_matches

logger = logging.getLogger(__name__)

# The largest frame read from a client that has not been let in yet. Big enough for
# a HELLO with the longest token, in which each character can take several bytes.
_MAX_HELLO_BYTES = 16 * 1024

# After a fatal ERR, how long to keep discarding the client's input before closing.
_LINGER_SECONDS = 1.0
# How long a closing connection may take to flush before it is cut off.
_CLOSE_TIMEOUT_SECONDS = 1.0

# The commands the server passes on. HELLO is about the connection itself, so the
# server answers it and nobody else sees it.
HandledCommand: TypeAlias = Publish | Subscribe | Ack | Nack | PublishTopic | Bind | Unbind | Stats


class CommandHandler(Protocol):
    """What the server hands commands to. The router and dispatcher will sit behind this."""

    async def handle(self, connection: Connection, command: HandledCommand) -> Ok | Err:
        """Carry out ``command`` and return the reply to send.

        Do not call ``connection.send`` from inside this method for messages that
        must follow the reply (DELIVER after SUBSCRIBE): they would arrive first.
        """
        ...

    async def disconnected(self, connection: Connection) -> None:
        """``connection`` has ended. Called exactly once for every connection served."""
        ...


class FollowerHandler(Protocol):
    """What the server hands a follower's connection to. ``ReplicationHub`` fits it."""

    def accept(self, command: Replicate) -> Ok:
        """Check the follower, or raise a fatal ProtocolError."""
        ...

    async def serve(self, connection: Connection, reader: asyncio.StreamReader) -> None:
        """Take over the connection, after the OK, until it ends."""
        ...


class _HandlerError(Exception):
    """The CommandHandler raised. The original exception is the cause."""


class Connection:
    """One client. Its identity (``is``, hashing) is how other components remember it."""

    def __init__(self, writer: asyncio.StreamWriter) -> None:
        self._writer = writer
        self._send_lock = asyncio.Lock()
        self.peer = writer.get_extra_info("peername")

    async def send(self, reply: Reply) -> None:
        """Write one frame, waiting if the client is slow to read.

        Returning does not mean the client received it, only that it was handed to
        the network. Raises ConnectionError if the connection is already closed.
        """
        await self.send_frame(encode_reply(reply))

    async def send_frame(self, body: bytes) -> None:
        """``send``, for a body that is already encoded."""
        async with self._send_lock:
            if self._writer.is_closing():
                raise ConnectionResetError("connection is closed")
            self._writer.write(encode_frame(body))
            await self._writer.drain()

    def close(self) -> None:
        """End the connection from the broker's side.

        The read loop then sees the stream end, and the handler's
        ``disconnected`` runs exactly as for a client that went away. What is
        already written gets a moment to go out. Then the socket is cut off: a
        client that has stopped reading would otherwise keep it open for good.
        """
        self._writer.close()
        asyncio.get_running_loop().call_later(_CLOSE_TIMEOUT_SECONDS, self._writer.transport.abort)


class Server:
    """Accepts clients and runs one read-handle-reply loop for each."""

    def __init__(
        self,
        config: BrokerConfig,
        handler: CommandHandler,
        followers: FollowerHandler | None = None,
    ) -> None:
        self._config = config
        self._followers = followers
        self._handler = handler
        self._server: asyncio.Server | None = None
        self._tasks: set[asyncio.Task[None]] = set()
        self._cleaning_up: set[asyncio.Task[None] | None] = set()
        self._closing = False

    @property
    def port(self) -> int:
        """The port actually listened on (useful when the config asked for port 0)."""
        if self._server is None:
            raise RuntimeError("the server has not been started")
        port: int = self._server.sockets[0].getsockname()[1]
        return port

    async def start(self) -> None:
        self._closing = False
        config = self._config
        tls = None
        if config.tls_certificate is not None:
            tls = server_tls(config.tls_certificate, config.tls_key)
        self._server = await asyncio.start_server(
            self._accept,
            config.host,
            config.port,
            ssl=tls,
            ssl_handshake_timeout=config.hello_timeout_seconds if tls else None,
        )
        if config.auth_token is not None and tls is None and not is_loopback(config.host):
            logger.warning("tokens and messages cross the network unencrypted; set up TLS")
        logger.info("listening on %s:%s", self._config.host, self.port)

    async def close(self) -> None:
        """Stop listening, end every connection, and wait until that is done.

        A command still being handled is cancelled and gets no reply, so its
        client sees the same "outcome unknown" as after a crash.
        """
        if self._server is None:
            return
        self._closing = True
        self._server.close()
        tasks = list(self._tasks)
        for task in tasks:
            # A connection that is already ending is left to finish: cancelling it
            # would cut handler.disconnected() off halfway.
            if task not in self._cleaning_up:
                task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        await self._server.wait_closed()

    def _accept(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        # We create the task ourselves, instead of giving asyncio a coroutine, so
        # that close() knows about every connection from the moment it is accepted.
        if self._closing:
            writer.close()
            return
        task = asyncio.create_task(self._serve(reader, writer))
        self._tasks.add(task)  # the event loop alone keeps only a weak reference
        task.add_done_callback(self._tasks.discard)
        task.add_done_callback(self._cleaning_up.discard)
        # Covers a task cancelled before it ran at all, so _serve never closed it.
        task.add_done_callback(lambda _: writer.close())

    async def _serve(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        connection = Connection(writer)
        try:
            if await self._converse(connection, reader):
                await _discard_input(reader, writer)
        except OSError as exc:
            # The client vanished: reset, broken pipe, or died halfway through a
            # frame (IncompleteFrame). Normal on a network, so not worth a traceback.
            logger.info("connection from %s lost: %s", connection.peer, exc)
        except Exception:
            logger.exception("closing the connection from %s after an error", connection.peer)
        finally:
            self._cleaning_up.add(asyncio.current_task())
            try:
                await self._handler.disconnected(connection)
            except Exception:
                logger.exception("handler failed while disconnecting %s", connection.peer)
            await _close(writer)

    def _greet(self, command: Hello) -> Ok:
        """Let the client in, or raise a fatal ProtocolError."""
        expected = self._config.auth_token
        if expected is not None and not token_matches(expected, command.token):
            # The same answer for a missing and a wrong token.
            raise ProtocolError(
                "AUTH_FAILED", "a valid token is required", fatal=True, rid=command.rid
            )
        return Ok(rid=command.rid, version=command.version)

    def _accept_follower(self, command: Replicate) -> Ok:
        if self._followers is None:
            raise ProtocolError(
                "REPLICATION_OFF",
                "this broker was started without --replicas",
                fatal=True,
                rid=command.rid,
            )
        return self._followers.accept(command)

    async def _read_command(
        self, reader: asyncio.StreamReader, hello_deadline: float | None
    ) -> bytes | None:
        config = self._config
        if hello_deadline is None:
            return await read_frame(reader, config.max_frame_bytes)
        try:
            async with asyncio.timeout_at(hello_deadline):
                return await read_frame(reader, min(_MAX_HELLO_BYTES, config.max_frame_bytes))
        except TimeoutError:
            raise ProtocolError("HELLO_TIMEOUT", "no HELLO arrived in time", fatal=True) from None

    async def _converse(self, connection: Connection, reader: asyncio.StreamReader) -> bool:
        """Handle one command at a time, so replies and effects keep the client's order.

        Returns False if the client ended the stream and True if we sent a fatal
        ERR. An exception from the handler propagates, which closes the connection
        with no reply: the command may have half happened, so an ERR saying it
        failed could be a lie. The client must treat the outcome as unknown.
        """
        # Set until the client has said HELLO. One deadline for all its attempts, or a
        # client could stay for ever by sending a bad frame now and then.
        hello_deadline: float | None = (
            asyncio.get_running_loop().time() + self._config.hello_timeout_seconds
        )
        if len(self._tasks) > self._config.max_connections:
            logger.warning("refusing %s: too many connections", connection.peer)
            error = ProtocolError("TOO_MANY_CONNECTIONS", "try again later", fatal=True)
            await connection.send(Err.from_error(error))
            return True
        while True:
            reply: Ok | Err
            try:
                body = await self._read_command(reader, hello_deadline)
                if body is None:
                    return False
                command = decode_command(body)
                if hello_deadline is not None and not isinstance(command, Hello):
                    raise ProtocolError(
                        "HELLO_REQUIRED",
                        "the first command on a connection must be HELLO",
                        fatal=True,
                        rid=command.rid,
                    )
                if isinstance(command, Hello):
                    reply = self._greet(command)
                    hello_deadline = None
                elif isinstance(command, Replicate):
                    reply = self._accept_follower(command)
            except ProtocolError as exc:
                if exc.code == "AUTH_FAILED":
                    logger.warning("refusing %s: no valid token", connection.peer)
                reply = Err.from_error(exc)
            else:
                if isinstance(command, Replicate):
                    assert self._followers is not None  # or it was not accepted
                    await connection.send(reply)
                    await self._followers.serve(connection, reader)
                    return False
                if not isinstance(command, Hello):
                    try:
                        reply = await self._handler.handle(connection, command)
                    except Exception as exc:
                        # Wrapped so that a handler's OSError (a full disk, say) is
                        # not mistaken for the client disconnecting and hidden.
                        raise _HandlerError(f"handler failed on {type(command).__name__}") from exc

            await connection.send(reply)
            if isinstance(reply, Err) and reply.fatal:
                return True


async def _close(writer: asyncio.StreamWriter) -> None:
    """Close the socket, cutting it off if the client will not take the last bytes."""
    writer.close()
    try:
        async with asyncio.timeout(_CLOSE_TIMEOUT_SECONDS):
            await writer.wait_closed()
    except OSError:  # includes TimeoutError
        writer.transport.abort()


async def _discard_input(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    """Let a fatal ERR reach the client before the socket is closed.

    Closing a socket that still has unread input makes the operating system reset
    the connection, which can destroy the ERR before the client reads it. So we
    stop sending, then read and throw away what is coming, for a limited time.
    """
    if writer.can_write_eof():
        writer.write_eof()
    try:
        async with asyncio.timeout(_LINGER_SECONDS):
            while await reader.read(65536):
                pass
    except TimeoutError:
        pass
