"""A minimal TCP client for integration tests, shared by every file here."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable

from pybroker.protocol import (
    Command,
    Hello,
    Ok,
    Reply,
    decode_reply,
    encode_command,
    encode_frame,
    read_frame,
)

TIMEOUT = 5.0  # no test should ever wait this long; it turns a hang into a failure


class Client:
    def __init__(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        self.reader = reader
        self.writer = writer

    async def send(self, command: Command) -> None:
        self.writer.write(encode_frame(encode_command(command)))
        await self.writer.drain()

    async def send_raw(self, data: bytes) -> None:
        self.writer.write(data)
        await self.writer.drain()

    async def receive(self) -> Reply | None:
        """The next reply, or None if the server closed the connection."""
        async with asyncio.timeout(TIMEOUT):
            body = await read_frame(self.reader)
        return None if body is None else decode_reply(body)

    async def hello(self) -> None:
        await self.send(Hello(rid=0))
        assert await self.receive() == Ok(rid=0, version=1)


Connect = Callable[[], Awaitable[Client]]


async def wait_until(condition: Callable[[], bool]) -> None:
    async with asyncio.timeout(TIMEOUT):
        while not condition():
            await asyncio.sleep(0.01)
