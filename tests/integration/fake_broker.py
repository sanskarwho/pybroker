"""A scripted stand-in for the broker, for client tests that need it to misbehave.

Each test passes a script: a coroutine that talks to one connected client through
a ``Peer``. The real broker never stalls, sends garbage or drops a connection on
cue; this one does whatever the script says.
"""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import AsyncIterator, Awaitable, Callable

from helpers import TIMEOUT

from pybroker.protocol import (
    Command,
    Hello,
    Ok,
    Reply,
    decode_command,
    encode_frame,
    encode_reply,
    read_frame,
)


class Peer:
    """The broker's end of one client connection."""

    def __init__(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        self.reader = reader
        self.writer = writer

    async def receive(self) -> Command | None:
        """The client's next command, or None if it closed the connection."""
        async with asyncio.timeout(TIMEOUT):
            body = await read_frame(self.reader)
        return None if body is None else decode_command(body)

    async def send(self, reply: Reply) -> None:
        await self.send_raw(encode_frame(encode_reply(reply)))

    async def send_raw(self, data: bytes) -> None:
        self.writer.write(data)
        await self.writer.drain()

    async def hello(self) -> None:
        """Answer the client's HELLO the way the real broker does."""
        command = await self.receive()
        assert isinstance(command, Hello)
        await self.send(Ok(rid=command.rid, version=command.version))

    def close(self) -> None:
        self.writer.close()


Script = Callable[[Peer], Awaitable[None]]


@contextlib.asynccontextmanager
async def fake_broker(script: Script) -> AsyncIterator[int]:
    """Run ``script`` for each client that connects; yield the port to connect to.

    An exception in the script is re-raised when the block exits, so a script's
    own asserts fail the test.
    """
    tasks: list[asyncio.Task[None]] = []

    async def serve(peer: Peer) -> None:
        try:
            await script(peer)
        finally:
            peer.close()

    def accept(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        tasks.append(asyncio.create_task(serve(Peer(reader, writer))))

    server = await asyncio.start_server(accept, "127.0.0.1", 0)
    try:
        yield server.sockets[0].getsockname()[1]
        async with asyncio.timeout(TIMEOUT):
            for task in tasks:
                await task
    finally:
        for task in tasks:
            task.cancel()
        server.close()
        await server.wait_closed()
