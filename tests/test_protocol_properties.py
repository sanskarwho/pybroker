"""Property-based tests for the wire protocol.

The example tests in test_protocol.py check cases someone thought of. These ask
hypothesis to generate thousands of inputs and check rules that must hold for
all of them:

1. Any valid command or reply survives encode -> decode unchanged.
2. Any sequence of frames survives being cut into arbitrary TCP-sized pieces.
3. Arbitrary input never crashes the decoder: it either decodes or raises
   ProtocolError (or IncompleteFrame for a cut-off stream), nothing else.

When a property fails, hypothesis shrinks the input to the smallest example that
still fails and prints it, which makes the bug easy to reproduce.
"""

from __future__ import annotations

import asyncio
import json

from hypothesis import given, settings
from hypothesis import strategies as st

from pybroker.protocol import (
    MAX_DELAY_MS,
    MAX_PREFETCH,
    MAX_RID,
    Ack,
    Bind,
    Command,
    Deliver,
    Err,
    Hello,
    IncompleteFrame,
    JsonValue,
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
    decode_reply,
    encode_command,
    encode_frame,
    encode_reply,
    read_frame,
)

# --- Strategies: how to generate valid values ---------------------------------

names = st.from_regex(r"[A-Za-z0-9._-]{1,255}", fullmatch=True).filter(lambda s: s.strip("."))
rids = st.integers(min_value=0, max_value=MAX_RID)

# Text that can be encoded as UTF-8 (excludes lone surrogates, which JSON in
# Python can hold but UTF-8 cannot).
utf8_text = st.text(st.characters(codec="utf-8"), max_size=20)

json_values: st.SearchStrategy[JsonValue] = st.recursive(
    st.none()
    | st.booleans()
    | st.integers(min_value=-(2**63), max_value=2**63)
    | st.floats(allow_nan=False, allow_infinity=False)
    | utf8_text,
    lambda children: (
        st.lists(children, max_size=5) | st.dictionaries(utf8_text, children, max_size=5)
    ),
    max_leaves=20,
)

words = st.from_regex(r"[A-Za-z0-9_-]{1,10}", fullmatch=True)
topics = st.lists(words, min_size=1, max_size=16).map(".".join)
patterns = st.lists(words | st.sampled_from("*#"), min_size=1, max_size=16).map(".".join)

commands: st.SearchStrategy[Command] = st.one_of(
    st.builds(Hello, rid=rids, version=st.just(1)),
    st.builds(
        Publish,
        rid=rids,
        queue=names,
        body=json_values,
        id=st.none() | names,
        delay_ms=st.integers(min_value=0, max_value=MAX_DELAY_MS),
    ),
    st.builds(
        Subscribe, rid=rids, queue=names, prefetch=st.integers(min_value=1, max_value=MAX_PREFETCH)
    ),
    st.builds(Ack, rid=rids, id=names),
    st.builds(Nack, rid=rids, id=names, requeue=st.booleans()),
    st.builds(PublishTopic, rid=rids, topic=topics, body=json_values),
    st.builds(Bind, rid=rids, queue=names, pattern=patterns),
    st.builds(Unbind, rid=rids, queue=names, pattern=patterns),
    st.builds(Stats, rid=rids),
    st.builds(Replicate, rid=rids, cluster=st.none() | names, term=rids),
)

replies: st.SearchStrategy[Reply] = st.one_of(
    st.builds(
        Ok,
        rid=rids,
        id=st.none() | names,
        version=st.none() | st.just(1),
        queues=st.none() | rids,
        stats=st.none() | st.dictionaries(utf8_text, json_values, max_size=3),
    ),
    st.builds(Err, rid=st.none() | rids, code=utf8_text, message=utf8_text, fatal=st.booleans()),
    st.builds(
        Deliver,
        queue=names,
        id=names,
        body=json_values,
        attempt=st.integers(min_value=1, max_value=MAX_RID),
        topic=st.none() | topics,
    ),
)

# JSON objects that look roughly like commands: real field names and commands
# mixed with junk, so the fuzzer reaches the field checks instead of stopping at
# "not valid JSON" every time.
FIELDS = ["cmd", "rid", "queue", "body", "id", "prefetch", "requeue", "version", "attempt"]
CMDS = ["HELLO", "PUBLISH", "SUBSCRIBE", "ACK", "NACK", "OK", "ERR", "DELIVER"]
command_like_objects = st.dictionaries(
    st.sampled_from(FIELDS) | utf8_text,
    st.sampled_from(CMDS) | names | json_values,
    max_size=6,
)


# --- 1. Round trips -----------------------------------------------------------


@given(commands)
def test_any_valid_command_round_trips(command: Command) -> None:
    assert decode_command(encode_command(command)) == command


@given(replies)
def test_any_valid_reply_round_trips(reply: Reply) -> None:
    assert decode_reply(encode_reply(reply)) == reply


# --- 2. Framing survives arbitrary chunking ------------------------------------


async def _feed_in_chunks(reader: asyncio.StreamReader, data: bytes, cuts: list[int]) -> None:
    """Feed ``data`` split at ``cuts``, yielding between pieces like a real socket."""
    start = 0
    for end in [*sorted(set(cuts)), len(data)]:
        reader.feed_data(data[start:end])
        start = end
        await asyncio.sleep(0)
    reader.feed_eof()


async def _read_all(reader: asyncio.StreamReader) -> list[bytes]:
    frames = []
    while (frame := await read_frame(reader)) is not None:
        frames.append(frame)
    return frames


@settings(deadline=None)
@given(st.lists(st.binary(min_size=1, max_size=300), max_size=10), st.data())
def test_frames_survive_arbitrary_chunking(bodies: list[bytes], data: st.DataObject) -> None:
    stream = b"".join(encode_frame(body) for body in bodies)
    cuts = data.draw(st.lists(st.integers(min_value=0, max_value=len(stream)), max_size=20))

    async def scenario() -> list[bytes]:
        reader = asyncio.StreamReader()
        frames, _ = await asyncio.gather(_read_all(reader), _feed_in_chunks(reader, stream, cuts))
        return frames

    assert asyncio.run(scenario()) == bodies


# --- 3. Arbitrary input never crashes the decoder -----------------------------


def _decode_command_or_protocol_error(body: bytes) -> None:
    try:
        decode_command(body)
    except ProtocolError:
        pass  # the only exception allowed


@given(st.binary(max_size=200))
def test_random_bytes_only_raise_protocol_error(body: bytes) -> None:
    _decode_command_or_protocol_error(body)


@given(command_like_objects)
def test_command_like_json_only_raises_protocol_error(obj: dict[str, JsonValue]) -> None:
    _decode_command_or_protocol_error(json.dumps(obj).encode())


@given(command_like_objects)
def test_reply_like_json_only_raises_protocol_error(obj: dict[str, JsonValue]) -> None:
    try:
        decode_reply(json.dumps(obj).encode())
    except ProtocolError:
        pass


@given(commands, st.data())
def test_corrupted_command_only_raises_protocol_error(
    command: Command, data: st.DataObject
) -> None:
    """Flip one byte of a valid command: still only ProtocolError, never a crash."""
    body = bytearray(encode_command(command))
    index = data.draw(st.integers(min_value=0, max_value=len(body) - 1))
    body[index] = data.draw(st.integers(min_value=0, max_value=255))
    _decode_command_or_protocol_error(bytes(body))


@settings(deadline=None)
@given(st.binary(max_size=100), st.integers(min_value=1, max_value=64))
def test_random_stream_only_raises_framing_errors(stream: bytes, max_size: int) -> None:
    """Garbage on the socket ends in a clean result or a framing error, never a hang."""

    async def scenario() -> None:
        reader = asyncio.StreamReader()
        reader.feed_data(stream)
        reader.feed_eof()
        try:
            await asyncio.wait_for(_read_all(reader), timeout=1)
        except (ProtocolError, IncompleteFrame):
            pass

    asyncio.run(scenario())
