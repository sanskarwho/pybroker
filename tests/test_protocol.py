"""Tests for the wire protocol: framing first, then command and reply encoding.

Everything here runs without a network. An ``asyncio.StreamReader`` is fed bytes
directly, which is exactly what the server's socket would do.
"""

from __future__ import annotations

import asyncio
import struct

import pytest

from pybroker.config import BrokerConfig
from pybroker.protocol import (
    DEFAULT_MAX_FRAME_BYTES,
    HEADER_SIZE,
    IncompleteFrame,
    ProtocolError,
    encode_frame,
    read_frame,
)


def reader_with(data: bytes, *, eof: bool = True) -> asyncio.StreamReader:
    """A StreamReader that has already received ``data`` (and then EOF)."""
    reader = asyncio.StreamReader()
    reader.feed_data(data)
    if eof:
        reader.feed_eof()
    return reader


def header(length: int) -> bytes:
    return struct.pack(">I", length)


# --- encode_frame -------------------------------------------------------------


def test_encode_frame_prefixes_big_endian_length() -> None:
    assert encode_frame(b"hello") == b"\x00\x00\x00\x05hello"


def test_encode_frame_rejects_empty_body() -> None:
    with pytest.raises(ValueError):
        encode_frame(b"")


def test_default_frame_limit_matches_config() -> None:
    assert BrokerConfig().max_frame_bytes == DEFAULT_MAX_FRAME_BYTES == 1024 * 1024


# --- read_frame: happy paths --------------------------------------------------


async def test_read_single_frame() -> None:
    reader = reader_with(encode_frame(b'{"cmd":"ACK"}'))
    assert await read_frame(reader) == b'{"cmd":"ACK"}'


async def test_read_back_to_back_frames_then_clean_eof() -> None:
    reader = reader_with(encode_frame(b"one") + encode_frame(b"two") + encode_frame(b"three"))
    assert await read_frame(reader) == b"one"
    assert await read_frame(reader) == b"two"
    assert await read_frame(reader) == b"three"
    assert await read_frame(reader) is None


async def test_clean_eof_before_any_frame_returns_none() -> None:
    assert await read_frame(reader_with(b"")) is None


async def test_frame_arriving_one_byte_at_a_time() -> None:
    """TCP may split a frame anywhere; the reader must wait for all of it."""
    data = encode_frame(b"split across many packets")
    reader = asyncio.StreamReader()
    task = asyncio.create_task(read_frame(reader))
    for i in range(len(data)):
        await asyncio.sleep(0)  # let the reader run; it must still be waiting
        assert not task.done(), f"returned after only {i} bytes"
        reader.feed_data(data[i : i + 1])
    assert await task == b"split across many packets"


async def test_frame_exactly_at_the_limit_is_accepted() -> None:
    body = b"x" * 100
    assert await read_frame(reader_with(encode_frame(body)), max_size=100) == body


# --- read_frame: failure paths ------------------------------------------------


@pytest.mark.parametrize("received", [1, 2, 3])
async def test_eof_inside_header_raises_incomplete(received: int) -> None:
    reader = reader_with(header(10)[:received])
    with pytest.raises(IncompleteFrame):
        await read_frame(reader)


async def test_eof_inside_body_raises_incomplete() -> None:
    reader = reader_with(header(10) + b"only5")
    with pytest.raises(IncompleteFrame):
        await read_frame(reader)


async def test_incomplete_frame_is_a_connection_error() -> None:
    """The server can treat it like any other dropped connection."""
    assert issubclass(IncompleteFrame, ConnectionError)


async def test_oversized_frame_is_fatal_and_body_is_not_read() -> None:
    reader = reader_with(header(101) + b"body bytes")
    with pytest.raises(ProtocolError) as info:
        await read_frame(reader, max_size=100)
    assert info.value.code == "FRAME_TOO_LARGE"
    assert info.value.fatal
    # The body is still sitting unread in the buffer: we refused before reading it.
    assert await reader.read() == b"body bytes"


async def test_huge_announced_length_fails_without_waiting_for_data() -> None:
    """A 4 GB claim must fail at once, not wait for (or allocate) 4 GB."""
    reader = reader_with(header(2**32 - 1), eof=False)
    with pytest.raises(ProtocolError) as info:
        await asyncio.wait_for(read_frame(reader), timeout=1)
    assert info.value.code == "FRAME_TOO_LARGE"


async def test_zero_length_frame_is_fatal() -> None:
    with pytest.raises(ProtocolError) as info:
        await read_frame(reader_with(header(0)))
    assert info.value.code == "BAD_FRAME"
    assert info.value.fatal


def test_header_is_four_bytes() -> None:
    assert HEADER_SIZE == 4
