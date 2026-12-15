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
    Ack,
    Command,
    Deliver,
    Err,
    Hello,
    IncompleteFrame,
    Nack,
    Ok,
    ProtocolError,
    Publish,
    Reply,
    Subscribe,
    decode_command,
    decode_reply,
    encode_command,
    encode_frame,
    encode_reply,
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


# --- Commands: round trips ----------------------------------------------------

VALID_COMMANDS: list[Command] = [
    Hello(rid=0, version=1),
    Publish(rid=1, queue="emails", body={"to": "asha", "tags": [1, 2.5, None, True]}),
    Publish(rid=2, queue="emails", body="plain string", id="order-42"),
    Publish(rid=3, queue="q", body=None),
    Publish(rid=4, queue="q", body={"text": "héllo ✓ 你好"}),
    Subscribe(rid=5, queue="jobs.high_priority", prefetch=10),
    Ack(rid=6, id="0f3a9c"),
    Nack(rid=7, id="0f3a9c", requeue=True),
    Nack(rid=2**63 - 1, id="x", requeue=False),
]


@pytest.mark.parametrize("command", VALID_COMMANDS, ids=repr)
def test_command_round_trip(command: Command) -> None:
    assert decode_command(encode_command(command)) == command


def test_publish_without_id_omits_the_field() -> None:
    body = encode_command(Publish(rid=1, queue="q", body=1))
    assert b'"id"' not in body
    assert decode_command(body) == Publish(rid=1, queue="q", body=1, id=None)


def test_encoding_is_compact_utf8_not_escaped() -> None:
    body = encode_command(Publish(rid=1, queue="q", body="✓"))
    assert body == '{"cmd":"PUBLISH","rid":1,"queue":"q","body":"✓"}'.encode()


def test_encoding_refuses_nan_in_body() -> None:
    with pytest.raises(ValueError):
        encode_command(Publish(rid=1, queue="q", body=float("nan")))


def test_decode_example_from_the_docs() -> None:
    body = b'{"cmd": "PUBLISH", "rid": 1, "queue": "emails", "body": {"to": "asha"}}'
    assert decode_command(body) == Publish(rid=1, queue="emails", body={"to": "asha"})


# --- Commands: failure paths --------------------------------------------------

DEEP = b'{"cmd":"PUBLISH","rid":1,"queue":"q","body":' + b"[" * 100_000 + b"]" * 100_000 + b"}"


@pytest.mark.parametrize(
    ("body", "code"),
    [
        # Not JSON at all, or not the right kind of JSON.
        pytest.param(b"\xff\xfe", "BAD_JSON", id="invalid-utf8"),
        pytest.param(b"{not json", "BAD_JSON", id="invalid-json"),
        pytest.param(b'["cmd", "ACK"]', "BAD_JSON", id="array-not-object"),
        pytest.param(b'"ACK"', "BAD_JSON", id="string-not-object"),
        pytest.param(b'{"cmd":"ACK","rid":1,"id":"a"} trailing', "BAD_JSON", id="trailing-garbage"),
        # Python's json module accepts these unless told not to.
        pytest.param(b'{"cmd":"PUBLISH","rid":1,"queue":"q","body":NaN}', "BAD_JSON", id="nan"),
        pytest.param(
            b'{"cmd":"PUBLISH","rid":1,"queue":"q","body":-Infinity}', "BAD_JSON", id="infinity"
        ),
        pytest.param(b'{"cmd":"PUBLISH","rid":1,"queue":"q","body":1e999}', "BAD_JSON", id="1e999"),
        pytest.param(b'{"cmd":"ACK","rid":1,"id":"a","id":"b"}', "BAD_JSON", id="duplicate-key"),
        pytest.param(
            b'{"cmd":"PUBLISH","rid":1,"queue":"q","body":{"a":1,"a":2}}',
            "BAD_JSON",
            id="duplicate-key-nested",
        ),
        pytest.param(DEEP, "BAD_JSON", id="deep-nesting"),
        pytest.param(
            b'{"cmd":"PUBLISH","rid":1,"queue":"q","body":' + b"9" * 5000 + b"}",
            "BAD_JSON",
            id="huge-integer",
        ),
        # The cmd field.
        pytest.param(b'{"rid":1}', "BAD_FIELD", id="missing-cmd"),
        pytest.param(b'{"cmd":7,"rid":1}', "BAD_FIELD", id="cmd-not-string"),
        pytest.param(b'{"cmd":"DELETE","rid":1}', "UNKNOWN_COMMAND", id="unknown-cmd"),
        pytest.param(b'{"cmd":"ack","rid":1,"id":"a"}', "UNKNOWN_COMMAND", id="lowercase-cmd"),
        pytest.param(b'{"cmd":"OK","rid":1}', "UNKNOWN_COMMAND", id="reply-sent-as-command"),
        # Missing and unknown fields.
        pytest.param(b'{"cmd":"ACK","id":"a"}', "BAD_FIELD", id="missing-rid"),
        pytest.param(b'{"cmd":"PUBLISH","rid":1,"queue":"q"}', "BAD_FIELD", id="missing-body"),
        pytest.param(
            b'{"cmd":"NACK","rid":1,"id":"a","requeu":true}', "BAD_FIELD", id="typo-field"
        ),
        pytest.param(b'{"cmd":"ACK","rid":1,"id":"a","extra":1}', "BAD_FIELD", id="unknown-field"),
        # Wrong types and ranges.
        pytest.param(b'{"cmd":"ACK","rid":"1","id":"a"}', "BAD_FIELD", id="rid-string"),
        pytest.param(b'{"cmd":"ACK","rid":1.0,"id":"a"}', "BAD_FIELD", id="rid-float"),
        pytest.param(b'{"cmd":"ACK","rid":true,"id":"a"}', "BAD_FIELD", id="rid-bool"),
        pytest.param(b'{"cmd":"ACK","rid":-1,"id":"a"}', "BAD_FIELD", id="rid-negative"),
        pytest.param(
            b'{"cmd":"ACK","rid":9223372036854775808,"id":"a"}', "BAD_FIELD", id="rid-too-big"
        ),
        pytest.param(
            b'{"cmd":"SUBSCRIBE","rid":1,"queue":"q","prefetch":true}',
            "BAD_FIELD",
            id="prefetch-bool",
        ),
        pytest.param(
            b'{"cmd":"SUBSCRIBE","rid":1,"queue":"q","prefetch":0}', "BAD_FIELD", id="prefetch-0"
        ),
        pytest.param(
            b'{"cmd":"SUBSCRIBE","rid":1,"queue":"q","prefetch":65536}',
            "BAD_FIELD",
            id="prefetch-too-big",
        ),
        pytest.param(b'{"cmd":"NACK","rid":1,"id":"a","requeue":1}', "BAD_FIELD", id="requeue-int"),
        pytest.param(b'{"cmd":"ACK","rid":1,"id":5}', "BAD_FIELD", id="id-not-string"),
        # Queue names and message ids.
        pytest.param(
            b'{"cmd":"PUBLISH","rid":1,"queue":"","body":1}', "BAD_FIELD", id="queue-empty"
        ),
        pytest.param(
            b'{"cmd":"PUBLISH","rid":1,"queue":"..","body":1}', "BAD_FIELD", id="queue-dotdot"
        ),
        pytest.param(
            b'{"cmd":"PUBLISH","rid":1,"queue":".","body":1}', "BAD_FIELD", id="queue-dot"
        ),
        pytest.param(
            b'{"cmd":"PUBLISH","rid":1,"queue":"../etc","body":1}', "BAD_FIELD", id="queue-slash"
        ),
        pytest.param(
            b'{"cmd":"PUBLISH","rid":1,"queue":"a b","body":1}', "BAD_FIELD", id="queue-space"
        ),
        pytest.param(
            b'{"cmd":"PUBLISH","rid":1,"queue":"' + b"q" * 256 + b'","body":1}',
            "BAD_FIELD",
            id="queue-too-long",
        ),
        pytest.param(
            '{"cmd":"PUBLISH","rid":1,"queue":"émails","body":1}'.encode(),
            "BAD_FIELD",
            id="queue-non-ascii",
        ),
        pytest.param(
            b'{"cmd":"PUBLISH","rid":1,"queue":"q","body":1,"id":""}',
            "BAD_FIELD",
            id="publish-id-empty",
        ),
        pytest.param(
            b'{"cmd":"PUBLISH","rid":1,"queue":"q","body":1,"id":null}',
            "BAD_FIELD",
            id="publish-id-null",
        ),
        pytest.param(
            b'{"cmd":"PUBLISH","rid":1,"queue":"q","body":1,"id":"a/b"}',
            "BAD_FIELD",
            id="publish-id-slash",
        ),
    ],
)
def test_bad_command_is_rejected(body: bytes, code: str) -> None:
    with pytest.raises(ProtocolError) as info:
        decode_command(body)
    assert info.value.code == code
    # Bad content leaves the frame boundaries intact, so the connection survives.
    assert not info.value.fatal


def test_queue_name_at_maximum_length_is_accepted() -> None:
    name = "q" * 255
    assert decode_command(encode_command(Subscribe(rid=1, queue=name, prefetch=1))).queue == name


def test_unsupported_version_is_fatal() -> None:
    with pytest.raises(ProtocolError) as info:
        decode_command(b'{"cmd":"HELLO","rid":3,"version":2}')
    assert info.value.code == "UNSUPPORTED_VERSION"
    assert info.value.fatal
    assert info.value.rid == 3


def test_error_carries_the_rid_when_it_could_be_read() -> None:
    with pytest.raises(ProtocolError) as info:
        decode_command(b'{"cmd":"SUBSCRIBE","rid":42,"queue":"q","prefetch":0}')
    assert info.value.rid == 42


def test_error_carries_the_rid_for_an_unknown_command() -> None:
    with pytest.raises(ProtocolError) as info:
        decode_command(b'{"cmd":"DELETE","rid":42}')
    assert info.value.rid == 42


@pytest.mark.parametrize(
    "body",
    [b"{not json", b'{"cmd":"ACK","id":"a"}', b'{"cmd":"ACK","rid":-1,"id":"a"}'],
)
def test_error_has_no_rid_when_it_could_not_be_read(body: bytes) -> None:
    with pytest.raises(ProtocolError) as info:
        decode_command(body)
    assert info.value.rid is None


def test_err_reply_built_from_an_error() -> None:
    error = ProtocolError("BAD_FIELD", "prefetch must be between 1 and 65535", rid=9)
    assert Err.from_error(error) == Err(
        rid=9, code="BAD_FIELD", message="prefetch must be between 1 and 65535", fatal=False
    )


# --- Replies ------------------------------------------------------------------

VALID_REPLIES: list[Reply] = [
    Ok(rid=1),
    Ok(rid=2, id="msg-1"),
    Ok(rid=3, version=1),
    Err(rid=4, code="BAD_FIELD", message="prefetch must be an integer"),
    Err(rid=None, code="BAD_JSON", message="body is not valid JSON", fatal=False),
    Err(rid=None, code="FRAME_TOO_LARGE", message="too big", fatal=True),
    Deliver(queue="emails", id="msg-1", body={"to": "asha"}, attempt=1),
    Deliver(queue="emails", id="msg-1", body=[1, "two"], attempt=3),
]


@pytest.mark.parametrize("reply", VALID_REPLIES, ids=repr)
def test_reply_round_trip(reply: Reply) -> None:
    assert decode_reply(encode_reply(reply)) == reply


def test_err_with_unknown_rid_is_sent_as_null() -> None:
    assert b'"rid":null' in encode_reply(Err(rid=None, code="BAD_JSON", message="x"))


@pytest.mark.parametrize(
    ("body", "code"),
    [
        pytest.param(b"[]", "BAD_JSON", id="not-object"),
        pytest.param(
            b'{"cmd":"PUBLISH","rid":1,"queue":"q","body":1}',
            "UNKNOWN_COMMAND",
            id="command-sent-as-reply",
        ),
        pytest.param(b'{"cmd":"OK"}', "BAD_FIELD", id="ok-missing-rid"),
        pytest.param(
            b'{"cmd":"ERR","rid":1,"code":"X","message":"m"}', "BAD_FIELD", id="err-missing-fatal"
        ),
        pytest.param(
            b'{"cmd":"DELIVER","queue":"q","id":"a","body":1,"attempt":0}',
            "BAD_FIELD",
            id="deliver-attempt-0",
        ),
        pytest.param(
            b'{"cmd":"DELIVER","queue":"q","id":"a","body":1,"attempt":1,"rid":1}',
            "BAD_FIELD",
            id="deliver-has-no-rid",
        ),
    ],
)
def test_bad_reply_is_rejected(body: bytes, code: str) -> None:
    with pytest.raises(ProtocolError) as info:
        decode_reply(body)
    assert info.value.code == code


@pytest.mark.parametrize("body", [r'"\ud800"', r'{"\udfff": 1}', r'["ok", "\ud83d x"]'])
def test_half_a_surrogate_pair_is_refused(body: str) -> None:
    frame = f'{{"cmd":"PUBLISH","rid":1,"queue":"q","body":{body}}}'
    with pytest.raises(ProtocolError, match="surrogate") as caught:
        decode_command(frame.encode())
    assert (caught.value.code, caught.value.fatal) == ("BAD_JSON", False)


def test_a_whole_surrogate_pair_is_a_character() -> None:
    command = decode_command(rb'{"cmd":"PUBLISH","rid":1,"queue":"q","body":"\ud83d\ude00"}')
    assert isinstance(command, Publish) and command.body == "\U0001f600"
