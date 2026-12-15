"""The network server, tested over real sockets with a fake command handler."""

from __future__ import annotations

import asyncio
import logging
import socket
from collections.abc import AsyncIterator
from dataclasses import replace

import pytest
from helpers import TIMEOUT, Client, Connect, wait_until

from pybroker.config import BrokerConfig
from pybroker.protocol import (
    Ack,
    Deliver,
    Err,
    Hello,
    Nack,
    Ok,
    Publish,
    Subscribe,
    encode_command,
    encode_frame,
)
from pybroker.server import Connection, HandledCommand, Server


class FakeHandler:
    """Records what the server hands on.

    PUBLISH to the "slow" queue waits for ``release``; to the "broken" queue it raises.
    """

    def __init__(self) -> None:
        self.commands: list[HandledCommand] = []
        self.connections: list[Connection] = []
        self.gone: list[Connection] = []
        self.release = asyncio.Event()

    async def handle(self, connection: Connection, command: HandledCommand) -> Ok | Err:
        self.connections.append(connection)
        self.commands.append(command)
        if isinstance(command, Publish):
            if command.queue == "slow":
                await self.release.wait()
            if command.queue == "broken":
                raise OSError("disk full")
            return Ok(rid=command.rid, id=f"m{len(self.commands)}")
        return Ok(rid=command.rid)

    async def disconnected(self, connection: Connection) -> None:
        self.gone.append(connection)


@pytest.fixture
def handler() -> FakeHandler:
    return FakeHandler()


@pytest.fixture
async def server(config: BrokerConfig, handler: FakeHandler) -> AsyncIterator[Server]:
    server = Server(config, handler)
    await server.start()
    yield server
    async with asyncio.timeout(TIMEOUT):
        await server.close()


@pytest.fixture
async def connect(server: Server) -> AsyncIterator[Connect]:
    clients: list[Client] = []

    async def _connect() -> Client:
        client = Client(*await asyncio.open_connection("127.0.0.1", server.port))
        clients.append(client)
        return client

    yield _connect
    for client in clients:
        client.writer.close()


# --- Handshake and dispatch ---------------------------------------------------


async def test_hello_is_answered_by_the_server_itself(
    connect: Connect, handler: FakeHandler
) -> None:
    client = await connect()
    await client.send(Hello(rid=42))
    assert await client.receive() == Ok(rid=42, version=1)
    assert handler.commands == []


async def test_commands_are_handed_on_and_replies_come_back(
    connect: Connect, handler: FakeHandler
) -> None:
    client = await connect()
    await client.hello()
    commands: list[HandledCommand] = [
        Publish(rid=1, queue="emails", body={"to": "asha"}),
        Subscribe(rid=2, queue="emails", prefetch=10),
        Ack(rid=3, id="m1"),
        Nack(rid=4, id="m1", requeue=True),
    ]
    for command in commands:
        await client.send(command)
        reply = await client.receive()
        assert isinstance(reply, Ok)
        assert reply.rid == command.rid
    assert handler.commands == commands


async def test_second_hello_is_harmless(connect: Connect) -> None:
    client = await connect()
    await client.hello()
    await client.hello()


async def test_frame_arriving_one_byte_at_a_time(connect: Connect) -> None:
    client = await connect()
    for byte in encode_frame(encode_command(Hello(rid=1))):
        await client.send_raw(bytes([byte]))
        await asyncio.sleep(0)
    assert await client.receive() == Ok(rid=1, version=1)


async def test_several_frames_in_one_write_are_answered_in_order(
    connect: Connect, handler: FakeHandler
) -> None:
    client = await connect()
    commands = [Hello(rid=0)] + [Publish(rid=n, queue="q", body=n) for n in range(1, 21)]
    await client.send_raw(b"".join(encode_frame(encode_command(c)) for c in commands))
    replies = [await client.receive() for _ in commands]
    assert [r.rid for r in replies if isinstance(r, Ok)] == list(range(21))
    assert handler.commands == commands[1:]


async def test_one_stalled_client_does_not_block_the_others(
    connect: Connect, handler: FakeHandler
) -> None:
    stalled = await connect()
    await stalled.hello()
    await stalled.send(Publish(rid=1, queue="slow", body=None))
    await wait_until(lambda: len(handler.commands) == 1)

    others = [await connect() for _ in range(20)]
    for number, client in enumerate(others):
        await client.hello()
        await client.send(Publish(rid=number, queue="fast", body=None))
    for number, client in enumerate(others):
        reply = await client.receive()
        assert isinstance(reply, Ok)
        assert reply.rid == number

    handler.release.set()
    reply = await stalled.receive()
    assert isinstance(reply, Ok)
    assert reply.rid == 1


# --- Bad input ----------------------------------------------------------------


@pytest.mark.parametrize(
    ("body", "code", "rid"),
    [
        (b"not json", "BAD_JSON", None),
        (b'{"cmd":"DANCE","rid":5}', "UNKNOWN_COMMAND", 5),
        (b'{"cmd":"ACK","rid":6}', "BAD_FIELD", 6),
    ],
)
async def test_bad_content_gets_an_error_and_the_connection_survives(
    connect: Connect, handler: FakeHandler, body: bytes, code: str, rid: int | None
) -> None:
    client = await connect()
    await client.hello()
    await client.send_raw(encode_frame(body))
    reply = await client.receive()
    assert isinstance(reply, Err)
    assert (reply.code, reply.rid, reply.fatal) == (code, rid, False)
    assert handler.commands == []

    await client.send(Ack(rid=7, id="m1"))
    assert await client.receive() == Ok(rid=7)


@pytest.mark.parametrize(
    ("frame", "code"),
    [
        (b"\x00\x00\x00\x00", "BAD_FRAME"),
        (b"\xff\xff\xff\xff", "FRAME_TOO_LARGE"),
        (encode_frame(b'{"cmd":"HELLO","rid":1,"version":99}'), "UNSUPPORTED_VERSION"),
        (encode_frame(b'{"cmd":"ACK","rid":1,"id":"m1"}'), "HELLO_REQUIRED"),
    ],
)
async def test_fatal_errors_are_reported_then_the_connection_closes(
    connect: Connect, handler: FakeHandler, frame: bytes, code: str
) -> None:
    client = await connect()
    await client.send_raw(frame)
    reply = await client.receive()
    assert isinstance(reply, Err)
    assert (reply.code, reply.fatal) == (code, True)
    assert await client.receive() is None
    assert handler.commands == []


async def test_error_arrives_even_if_the_oversized_body_was_already_sent(
    connect: Connect,
) -> None:
    client = await connect()
    await client.send_raw(b"\xff\xff\xff\xff" + b"x" * 500_000)
    reply = await client.receive()
    assert isinstance(reply, Err)
    assert reply.code == "FRAME_TOO_LARGE"
    assert await client.receive() is None


async def test_configured_frame_limit_is_used(config: BrokerConfig, handler: FakeHandler) -> None:
    server = Server(replace(config, max_frame_bytes=10), handler)
    await server.start()
    client = Client(*await asyncio.open_connection("127.0.0.1", server.port))
    try:
        await client.send(Hello(rid=1))
        reply = await client.receive()
        assert isinstance(reply, Err)
        assert reply.code == "FRAME_TOO_LARGE"
    finally:
        client.writer.close()
        await server.close()


# --- Disconnects and failures -------------------------------------------------


@pytest.mark.parametrize(
    "unfinished",
    [
        b"",  # a clean disconnect
        b"\x00\x00",  # half a header
        encode_frame(encode_command(Publish(rid=1, queue="q", body="x")))[:-3],  # half a body
    ],
)
async def test_disconnect_is_reported_once_and_half_a_frame_is_never_used(
    connect: Connect, handler: FakeHandler, unfinished: bytes
) -> None:
    client = await connect()
    await client.hello()
    await client.send(Ack(rid=1, id="m1"))
    assert await client.receive() == Ok(rid=1)

    await client.send_raw(unfinished)
    client.writer.close()
    await wait_until(lambda: bool(handler.gone))
    await asyncio.sleep(0.05)
    assert handler.gone == handler.connections
    assert handler.commands == [Ack(rid=1, id="m1")]


async def test_client_resetting_the_connection_is_not_an_error(
    connect: Connect, handler: FakeHandler, caplog: pytest.LogCaptureFixture
) -> None:
    client = await connect()
    await client.hello()
    await client.send(Publish(rid=1, queue="slow", body=None))
    await wait_until(lambda: bool(handler.commands))

    client.writer.transport.abort()  # reset while the broker is still working
    await asyncio.sleep(0.05)
    handler.release.set()
    await wait_until(lambda: bool(handler.gone))
    assert [r for r in caplog.records if r.levelno >= logging.ERROR] == []


async def test_handler_failure_closes_without_a_reply(
    connect: Connect, handler: FakeHandler, caplog: pytest.LogCaptureFixture
) -> None:
    client = await connect()
    await client.hello()
    await client.send(Publish(rid=1, queue="broken", body=None))
    assert await client.receive() is None  # no OK and no ERR: the outcome is unknown
    await wait_until(lambda: bool(handler.gone))
    assert "disk full" in caplog.text

    other = await connect()  # the server itself carries on
    await other.hello()


async def test_failure_in_disconnected_does_not_hurt_the_server(
    connect: Connect, handler: FakeHandler, caplog: pytest.LogCaptureFixture
) -> None:
    async def explode(connection: Connection) -> None:
        raise RuntimeError("boom")

    handler.disconnected = explode  # type: ignore[method-assign]
    client = await connect()
    await client.hello()
    client.writer.close()
    await wait_until(lambda: "boom" in caplog.text)

    other = await connect()
    await other.hello()


async def test_sending_on_a_closed_connection_raises(
    connect: Connect, handler: FakeHandler
) -> None:
    client = await connect()
    await client.hello()
    await client.send(Ack(rid=1, id="m1"))
    assert await client.receive() == Ok(rid=1)
    client.writer.close()
    await wait_until(lambda: bool(handler.gone))
    await asyncio.sleep(0.05)

    with pytest.raises(ConnectionError):
        await handler.connections[0].send(Ok(rid=2))


async def test_closing_a_connection_from_the_broker_reports_it_as_gone(
    connect: Connect, handler: FakeHandler
) -> None:
    client = await connect()
    await client.hello()
    await client.send(Ack(rid=1, id="m1"))
    assert await client.receive() == Ok(rid=1)

    handler.connections[0].close()
    await wait_until(lambda: handler.gone == handler.connections[:1])
    assert await client.receive() is None  # the client sees the stream end


# --- Shutdown -----------------------------------------------------------------


async def test_close_ends_idle_and_busy_connections(
    server: Server, connect: Connect, handler: FakeHandler
) -> None:
    idle = await connect()
    await idle.hello()
    busy = await connect()
    await busy.hello()
    await busy.send(Publish(rid=1, queue="slow", body=None))
    await wait_until(lambda: bool(handler.commands))
    port = server.port

    async with asyncio.timeout(TIMEOUT):
        await server.close()

    assert await idle.receive() is None
    assert await busy.receive() is None  # no OK for the unfinished publish
    assert len(handler.gone) == 2
    with pytest.raises(OSError):
        async with asyncio.timeout(TIMEOUT):
            await asyncio.open_connection("127.0.0.1", port)


async def test_close_does_not_hang_on_a_client_that_stopped_reading(
    server: Server, connect: Connect, handler: FakeHandler
) -> None:
    client = await connect()
    await client.hello()
    await client.send(Ack(rid=1, id="m1"))
    assert await client.receive() == Ok(rid=1)

    # Push far more than the socket buffers hold, and never read it.
    big = Deliver(queue="q", id="m1", body="x" * 8_000_000, attempt=1)

    async def push_forever() -> None:
        while True:
            await handler.connections[0].send(big)

    pushing = asyncio.create_task(push_forever())
    await asyncio.sleep(0.2)
    assert not pushing.done()  # blocked in drain(): the slow reader is felt

    async with asyncio.timeout(TIMEOUT):
        await server.close()
        with pytest.raises(ConnectionError):
            await pushing


async def test_closing_a_connection_that_stopped_reading_ends_it(
    server: Server, handler: FakeHandler
) -> None:
    # The dispatcher closes a consumer that does not read. Its unsent data can never
    # be flushed, so without a cut-off the connection would stay open for good.
    ended = asyncio.Event()

    async def disconnected(connection: Connection) -> None:
        ended.set()

    handler.disconnected = disconnected  # type: ignore[method-assign]
    # A fixed, small receive buffer. By default the OS grows the buffer of a client
    # that does not read, and can swallow enough for the close to succeed anyway.
    sock = socket.socket()
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 8192)
    sock.setblocking(False)
    await asyncio.get_running_loop().sock_connect(sock, ("127.0.0.1", server.port))
    client = Client(*await asyncio.open_connection(sock=sock))
    await client.hello()
    await client.send(Ack(rid=1, id="m1"))
    assert await client.receive() == Ok(rid=1)

    big = Deliver(queue="q", id="m1", body="x" * 8_000_000, attempt=1)

    pushed = 0

    async def push_forever() -> None:
        nonlocal pushed
        while True:
            await handler.connections[0].send(big)
            pushed += 1

    sending = asyncio.create_task(push_forever())
    # Wait until it is really stuck: for a while the socket buffers still fill up.
    async with asyncio.timeout(TIMEOUT):
        before = -1
        while pushed != before:
            before = pushed
            await asyncio.sleep(0.5)
    assert not sending.done()
    handler.connections[0].close()
    async with asyncio.timeout(TIMEOUT):
        await ended.wait()
    with pytest.raises(ConnectionError):
        await sending
    client.writer.close()


async def test_close_lets_a_disconnect_in_progress_finish(
    server: Server, connect: Connect, handler: FakeHandler
) -> None:
    entered = asyncio.Event()
    finished: list[Connection] = []

    async def slow_disconnected(connection: Connection) -> None:
        entered.set()
        await handler.release.wait()
        finished.append(connection)  # e.g. its unacked messages are now requeued

    handler.disconnected = slow_disconnected  # type: ignore[method-assign]
    client = await connect()
    await client.hello()
    client.writer.close()
    async with asyncio.timeout(TIMEOUT):
        await entered.wait()

    closing = asyncio.create_task(server.close())
    await asyncio.sleep(0.05)
    assert not closing.done()
    handler.release.set()
    async with asyncio.timeout(TIMEOUT):
        await closing
    assert len(finished) == 1
