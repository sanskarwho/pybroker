"""Wire protocol: turning bytes into commands, and replies back into bytes.

Responsibility:
    - Framing: where one message ends and the next begins on a TCP stream.
    - Encoding and decoding commands (HELLO, PUBLISH, SUBSCRIBE, ACK, NACK, BIND, ...)
      and replies (OK, ERR, DELIVER).
    - Rejecting malformed or oversized input with a clear error.

Knows nothing about queues or disk. See docs/protocol.md for the format.

A frame is a 4-byte big-endian unsigned length followed by exactly that many bytes of body::

    +----------------------+---------------------------+
    | 4 bytes: body length | body: UTF-8 JSON object   |
    +----------------------+---------------------------+

Typical use on the broker side::

    body = await read_frame(reader, config.max_frame_bytes)
    command = decode_command(body)                # raises ProtocolError if bad
    writer.write(encode_frame(encode_reply(Ok(rid=command.rid))))
"""

from __future__ import annotations

import asyncio
import json
import math
import re
import struct
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any, TypeAlias, assert_never

# ">I" = big-endian ("network order") unsigned 32-bit integer.
_HEADER = struct.Struct(">I")
HEADER_SIZE = _HEADER.size  # 4 bytes
_HEADER_MAX = 2**32 - 1  # the largest length 4 bytes can express

DEFAULT_MAX_FRAME_BYTES = 1024 * 1024  # 1 MiB, the limit on the body length


# for when the protocol breaks
class ProtocolError(Exception):
    """The peer sent something that breaks the protocol.

    ``code`` is a short machine-readable string that goes into the ``ERR`` reply.
    ``fatal`` says whether the connection must be closed. A fatal error means the
    byte stream itself is no longer trustworthy (we cannot find where the next
    frame starts), so the only safe move is to disconnect. A non-fatal error means
    one frame had bad content but the frame boundaries are intact, so the
    connection can carry on after an ``ERR`` reply.

    ``rid`` is the request id of the command that failed, when it could be read,
    so the ``ERR`` reply can name the command it answers.
    """

    def __init__(
        self, code: str, message: str, *, fatal: bool = False, rid: int | None = None
    ) -> None:
        super().__init__(f"{code}: {message}")
        self.code = code
        self.message = message
        self.fatal = fatal
        self.rid = rid


class IncompleteFrame(ConnectionError):
    """The stream ended partway through a frame.

    The peer disconnected (or crashed) mid-write. The partial bytes are thrown
    away: half a frame is never treated as a message.
    """


# This function reads the actual and hence marks the first 4 bytes with the number of bytes of
# the note itself.
def encode_frame(body: bytes) -> bytes:
    """Prefix ``body`` with its length so the receiver knows where it ends."""
    if not body:
        raise ValueError("a frame body cannot be empty")
    if len(body) > _HEADER_MAX:
        raise ValueError(f"frame body of {len(body)} bytes does not fit a 4-byte length")
    return _HEADER.pack(len(body)) + body


# read_frame reads one message from a client's connection. It first reads the 4-byte header from
# the reader, which tells it how many bytes the message body has. It checks that this length isn't
# zero or over the size limit, then reads exactly that many bytes from the reader and returns them
# as the body. If the client disconnects cleanly between messages, it returns None, and if the
# connection breaks halfway through a message, it raises IncompleteFrame.
async def read_frame(
    reader: asyncio.StreamReader, max_size: int = DEFAULT_MAX_FRAME_BYTES
) -> bytes | None:
    """Read one frame body from ``reader``.

    Returns ``None`` if the stream ends cleanly before a new frame starts (a
    normal disconnect). Raises ``IncompleteFrame`` if it ends partway through a
    frame, and a fatal ``ProtocolError`` if the announced length is 0 or larger
    than ``max_size``. The size check happens before the body is read, so a
    client cannot make the broker allocate a huge buffer just by lying in the
    header.
    """
    try:
        header = await reader.readexactly(HEADER_SIZE)
    except asyncio.IncompleteReadError as exc:
        if not exc.partial:
            return None  # clean end of stream, between frames
        raise IncompleteFrame(
            f"stream ended after {len(exc.partial)} of {HEADER_SIZE} header bytes"
        ) from exc

    (length,) = _HEADER.unpack(header)
    if length == 0:
        raise ProtocolError("BAD_FRAME", "frame length is 0", fatal=True)
    if length > max_size:
        raise ProtocolError(
            "FRAME_TOO_LARGE",
            f"frame length {length} exceeds the limit of {max_size} bytes",
            fatal=True,
        )

    try:
        return await reader.readexactly(length)
    except asyncio.IncompleteReadError as exc:
        raise IncompleteFrame(
            f"stream ended after {len(exc.partial)} of {length} body bytes"
        ) from exc


# --- Messages -----------------------------------------------------------------
#
# Every command a client sends carries ``rid``, a request id the client picks.
# The broker copies it into the OK or ERR reply, so a client that has several
# commands in flight (or is receiving DELIVER frames at the same time) can tell
# which reply answers which command. DELIVER frames are not replies and have no rid.

PROTOCOL_VERSION = 1
SUPPORTED_VERSIONS = frozenset({PROTOCOL_VERSION})

MAX_RID = 2**63 - 1
MAX_PREFETCH = 65_535
MAX_DELAY_MS = 365 * 24 * 60 * 60 * 1000  # one year
MAX_NAME_LENGTH = 255

# Queue names and message ids. Queue names may one day become file names (today
# one log serves all queues, ADR 0009), so only a safe character set is allowed,
# and names made only of dots ("." and "..") are refused because they mean
# "this/parent directory".
_NAME_RE = re.compile(rf"[A-Za-z0-9._-]{{1,{MAX_NAME_LENGTH}}}")

MAX_TOKEN_LENGTH = 1024

# Topics and patterns are dot-separated words (ADR 0014). The limit on words bounds
# the work of matching one topic against one pattern.
MAX_TOPIC_WORDS = 16
_WORD_RE = re.compile(r"[A-Za-z0-9_-]+")

# Any value JSON can represent. A message body can be any of these.
JsonValue: TypeAlias = "None | bool | int | float | str | list[JsonValue] | dict[str, JsonValue]"


@dataclass(frozen=True)
class Hello:
    """First command on a connection: the protocol version, and who is asking.

    ``token`` is needed if the broker was given one (ADR 0016). It is left out of
    ``repr`` so that it cannot end up in a log.
    """

    rid: int
    version: int = PROTOCOL_VERSION
    token: str | None = field(default=None, repr=False)


@dataclass(frozen=True)
class Publish:
    """Store ``body`` on ``queue``. The OK reply means it is safely stored.

    ``id`` is optional and chosen by the producer. It is validated and passed
    through, but not used yet: it exists so de-duplication of producer retries can
    be added later without changing the protocol.

    ``delay_ms`` holds the message back: it is stored now and delivered no
    earlier than that many milliseconds later (ADR 0013).
    """

    rid: int
    queue: str
    body: JsonValue
    id: str | None = None
    delay_ms: int = 0


@dataclass(frozen=True)
class Subscribe:
    """Start receiving DELIVER frames from ``queue``, at most ``prefetch`` unacked at once."""

    rid: int
    queue: str
    prefetch: int


@dataclass(frozen=True)
class Ack:
    """The consumer has finished with message ``id``; the broker may forget it."""

    rid: int
    id: str


@dataclass(frozen=True)
class Nack:
    """The consumer gives message ``id`` back, to be redelivered if ``requeue``."""

    rid: int
    id: str
    requeue: bool


@dataclass(frozen=True)
class PublishTopic:
    """Store a copy of ``body`` on every queue bound to a pattern that ``topic`` matches.

    The OK says how many queues that was. All copies are stored, or none.
    """

    rid: int
    topic: str
    body: JsonValue
    delay_ms: int = 0


@dataclass(frozen=True)
class Bind:
    """From now on, copy messages whose topic matches ``pattern`` to ``queue``."""

    rid: int
    queue: str
    pattern: str


@dataclass(frozen=True)
class Unbind:
    """Undo a BIND. Messages already on the queue stay there."""

    rid: int
    queue: str
    pattern: str


@dataclass(frozen=True)
class Stats:
    """Ask what the broker is doing. Changes nothing."""

    rid: int


@dataclass(frozen=True)
class Replicate:
    """Sent by a follower broker. After the OK the connection carries the log instead of
    commands (see ``replication.py``).

    ``cluster`` and ``term`` say which log the follower has a copy of, if any.
    """

    rid: int
    cluster: str | None = None
    term: int = 0


Command: TypeAlias = (
    Hello | Publish | Subscribe | Ack | Nack | PublishTopic | Bind | Unbind | Stats | Replicate
)


# These are by the broker
@dataclass(frozen=True)
class Ok:
    """The command ``rid`` succeeded.

    ``id`` is set for PUBLISH, ``version`` for HELLO, ``queues`` for PUBLISH_TOPIC
    and ``stats`` for STATS.
    """

    rid: int
    id: str | None = None
    version: int | None = None
    queues: int | None = None
    stats: dict[str, JsonValue] | None = None


@dataclass(frozen=True)
class Err:
    """The command failed. ``rid`` is None if the request id could not be read.

    If ``fatal`` is true, the broker closes the connection after sending this.
    """

    rid: int | None
    code: str
    message: str
    fatal: bool = False

    @classmethod
    def from_error(cls, error: ProtocolError) -> Err:
        return cls(rid=error.rid, code=error.code, message=error.message, fatal=error.fatal)


@dataclass(frozen=True)
class Deliver:
    """A message for a subscribed consumer. ``attempt`` starts at 1.

    ``topic`` is set if the message was published to a topic.
    """

    queue: str
    id: str
    body: JsonValue
    attempt: int
    topic: str | None = None


Reply: TypeAlias = Ok | Err | Deliver


# --- JSON parsing -------------------------------------------------------------
#
# Python's json module is lenient in ways a protocol must not be. Each hook
# below closes one of those gaps.


def _reject_duplicate_keys(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    # json.loads would silently keep the last of two equal keys, so
    # {"queue": "a", "queue": "b"} could mean different things to different parsers.
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise ProtocolError("BAD_JSON", f"duplicate key {key!r}")
        result[key] = value
    return result


def _reject_constant(name: str) -> Any:
    # json.loads accepts NaN, Infinity and -Infinity, which are not valid JSON.
    raise ProtocolError("BAD_JSON", f"{name} is not valid JSON")


def _parse_finite_float(text: str) -> float:
    # "1e999" is valid JSON syntax but becomes float("inf") in Python.
    value = float(text)
    if not math.isfinite(value):
        raise ProtocolError("BAD_JSON", f"number {text} is too large")
    return value


def _reject_lone_surrogates(value: Any) -> None:
    # JSON can spell half of a UTF-16 pair ("\\ud800"), which is no character and has no
    # UTF-8 form. Let in, it would fail later, when the message is logged or delivered.
    try:
        json.dumps(value, ensure_ascii=False).encode("utf-8")
    except UnicodeEncodeError as exc:
        raise ProtocolError("BAD_JSON", "a string holds half of a surrogate pair") from exc


def _loads(body: bytes) -> dict[str, Any]:
    """Parse a frame body into a JSON object, or raise a non-fatal ProtocolError."""
    try:
        text = body.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise ProtocolError("BAD_JSON", f"body is not valid UTF-8: {exc.reason}") from exc
    try:
        value = json.loads(
            text,
            object_pairs_hook=_reject_duplicate_keys,
            parse_constant=_reject_constant,
            parse_float=_parse_finite_float,
        )
    except (ValueError, RecursionError) as exc:
        # ValueError covers syntax errors and over-long integers; RecursionError
        # covers deeply nested input such as [[[[...]]]].
        raise ProtocolError("BAD_JSON", f"body is not valid JSON: {exc}") from exc
    if "\\" in text:  # only an escape can produce one
        _reject_lone_surrogates(value)
    if not isinstance(value, dict):
        raise ProtocolError("BAD_JSON", "body must be a JSON object")
    return value


def _dumps(obj: dict[str, JsonValue]) -> bytes:
    # allow_nan=False makes encoding fail rather than emit invalid JSON.
    text = json.dumps(obj, ensure_ascii=False, allow_nan=False, separators=(",", ":"))
    return text.encode("utf-8")


# --- Field validation ---------------------------------------------------------


def _bad(message: str) -> ProtocolError:
    return ProtocolError("BAD_FIELD", message)


def _check_keys(
    obj: dict[str, Any], cmd: str, required: set[str], optional: set[str] | None = None
) -> None:
    present = obj.keys() - {"cmd"}
    missing = required - present
    if missing:
        raise _bad(f"{cmd} is missing field(s): {', '.join(sorted(missing))}")
    unknown = present - required - (optional or set())
    if unknown:
        raise _bad(f"{cmd} has unknown field(s): {', '.join(sorted(unknown))}")


def _int(obj: dict[str, Any], key: str, *, minimum: int, maximum: int) -> int:
    value = obj[key]
    # bool is a subclass of int in Python, so True would pass isinstance(value, int).
    if isinstance(value, bool) or not isinstance(value, int):
        raise _bad(f"{key} must be an integer")
    if not minimum <= value <= maximum:
        raise _bad(f"{key} must be between {minimum} and {maximum}")
    return value


def _bool(obj: dict[str, Any], key: str) -> bool:
    value = obj[key]
    if not isinstance(value, bool):
        raise _bad(f"{key} must be true or false")
    return value


def _str(obj: dict[str, Any], key: str) -> str:
    value = obj[key]
    if not isinstance(value, str):
        raise _bad(f"{key} must be a string")
    return value


def _object(obj: dict[str, Any], key: str) -> dict[str, JsonValue]:
    value = obj[key]
    if not isinstance(value, dict):
        raise _bad(f"{key} must be an object")
    return value


def _name(obj: dict[str, Any], key: str) -> str:
    """A queue name or message id: 1-255 characters from [A-Za-z0-9._-], not all dots."""
    value = _str(obj, key)
    if not _NAME_RE.fullmatch(value):
        raise _bad(
            f"{key} must be 1 to {MAX_NAME_LENGTH} characters from A-Z, a-z, 0-9, '.', '_', '-'"
        )
    if not value.strip("."):
        raise _bad(f"{key} cannot be made only of dots")
    return value


def _topic(obj: dict[str, Any], key: str, *, wildcards: bool = False) -> str:
    """A topic, or with ``wildcards`` a pattern: 1-16 words joined by single dots."""
    value = _str(obj, key)
    words = value.split(".")
    if len(value) > MAX_NAME_LENGTH or len(words) > MAX_TOPIC_WORDS:
        raise _bad(f"{key} is longer than {MAX_NAME_LENGTH} characters or {MAX_TOPIC_WORDS} words")
    for word in words:
        if not _WORD_RE.fullmatch(word) and not (wildcards and word in ("*", "#")):
            extra = ", or be '*' or '#'" if wildcards else ""
            raise _bad(f"{key} must be words joined by '.', each from A-Z a-z 0-9 _ -{extra}")
    return value


def _rid(obj: dict[str, Any]) -> int:
    return _int(obj, "rid", minimum=0, maximum=MAX_RID)


def _peek_rid(obj: dict[str, Any]) -> int | None:
    """The request id if it is present and valid, else None. Never raises."""
    try:
        return _rid(obj) if "rid" in obj else None
    except ProtocolError:
        return None


def _cmd(obj: dict[str, Any]) -> str:
    cmd = obj.get("cmd")
    if not isinstance(cmd, str):
        raise _bad("cmd is missing or not a string")
    return cmd


# --- Commands: decode and encode ----------------------------------------------


def _decode_hello(obj: dict[str, Any]) -> Hello:
    _check_keys(obj, "HELLO", {"rid", "version"}, {"token"})
    rid = _rid(obj)
    version = _int(obj, "version", minimum=0, maximum=MAX_RID)
    if version not in SUPPORTED_VERSIONS:
        # Fatal: if we do not speak the same protocol, nothing else can be understood.
        raise ProtocolError(
            "UNSUPPORTED_VERSION",
            f"version {version} is not supported (supported: {sorted(SUPPORTED_VERSIONS)})",
            fatal=True,
        )
    token = _str(obj, "token") if "token" in obj else None
    if token is not None and len(token) > MAX_TOKEN_LENGTH:
        raise _bad(f"token is longer than {MAX_TOKEN_LENGTH} characters")
    return Hello(rid=rid, version=version, token=token)


def _decode_publish(obj: dict[str, Any]) -> Publish:
    _check_keys(obj, "PUBLISH", {"rid", "queue", "body"}, {"id", "delay_ms"})
    return Publish(
        rid=_rid(obj),
        queue=_name(obj, "queue"),
        body=obj["body"],
        id=_name(obj, "id") if "id" in obj else None,
        delay_ms=_delay_ms(obj),
    )


def _delay_ms(obj: dict[str, Any]) -> int:
    return _int(obj, "delay_ms", minimum=0, maximum=MAX_DELAY_MS) if "delay_ms" in obj else 0


def _decode_publish_topic(obj: dict[str, Any]) -> PublishTopic:
    _check_keys(obj, "PUBLISH_TOPIC", {"rid", "topic", "body"}, {"delay_ms"})
    return PublishTopic(
        rid=_rid(obj), topic=_topic(obj, "topic"), body=obj["body"], delay_ms=_delay_ms(obj)
    )


def _decode_bind(obj: dict[str, Any]) -> Bind:
    _check_keys(obj, "BIND", {"rid", "queue", "pattern"})
    return Bind(
        rid=_rid(obj), queue=_name(obj, "queue"), pattern=_topic(obj, "pattern", wildcards=True)
    )


def _decode_unbind(obj: dict[str, Any]) -> Unbind:
    _check_keys(obj, "UNBIND", {"rid", "queue", "pattern"})
    return Unbind(
        rid=_rid(obj), queue=_name(obj, "queue"), pattern=_topic(obj, "pattern", wildcards=True)
    )


def _decode_subscribe(obj: dict[str, Any]) -> Subscribe:
    _check_keys(obj, "SUBSCRIBE", {"rid", "queue", "prefetch"})
    return Subscribe(
        rid=_rid(obj),
        queue=_name(obj, "queue"),
        prefetch=_int(obj, "prefetch", minimum=1, maximum=MAX_PREFETCH),
    )


def _decode_ack(obj: dict[str, Any]) -> Ack:
    _check_keys(obj, "ACK", {"rid", "id"})
    return Ack(rid=_rid(obj), id=_name(obj, "id"))


def _decode_nack(obj: dict[str, Any]) -> Nack:
    _check_keys(obj, "NACK", {"rid", "id", "requeue"})
    return Nack(rid=_rid(obj), id=_name(obj, "id"), requeue=_bool(obj, "requeue"))


def _decode_stats(obj: dict[str, Any]) -> Stats:
    _check_keys(obj, "STATS", {"rid"})
    return Stats(rid=_rid(obj))


def _decode_replicate(obj: dict[str, Any]) -> Replicate:
    _check_keys(obj, "REPLICATE", {"rid", "term"}, {"cluster"})
    return Replicate(
        rid=_rid(obj),
        cluster=_name(obj, "cluster") if "cluster" in obj else None,
        term=_int(obj, "term", minimum=0, maximum=MAX_RID),
    )


_COMMAND_DECODERS: dict[str, Callable[[dict[str, Any]], Command]] = {
    "HELLO": _decode_hello,
    "PUBLISH": _decode_publish,
    "SUBSCRIBE": _decode_subscribe,
    "ACK": _decode_ack,
    "NACK": _decode_nack,
    "PUBLISH_TOPIC": _decode_publish_topic,
    "BIND": _decode_bind,
    "UNBIND": _decode_unbind,
    "STATS": _decode_stats,
    "REPLICATE": _decode_replicate,
}


def decode_command(body: bytes) -> Command:
    """Turn a frame body from a client into a Command.

    Raises ProtocolError on any bad input. Its ``rid`` is filled in whenever the
    request id could be read, so the ERR reply can name the failed command.
    """
    obj = _loads(body)
    rid = _peek_rid(obj)
    try:
        cmd = _cmd(obj)
        decoder = _COMMAND_DECODERS.get(cmd)
        if decoder is None:
            raise ProtocolError("UNKNOWN_COMMAND", f"unknown command {cmd!r}")
        return decoder(obj)
    except ProtocolError as exc:
        exc.rid = rid
        raise


def encode_command(command: Command) -> bytes:
    """Turn a Command into a frame body (pass the result to encode_frame)."""
    obj: dict[str, JsonValue]
    match command:
        case Hello():
            obj = {"cmd": "HELLO", "rid": command.rid, "version": command.version}
            if command.token is not None:
                obj["token"] = command.token
        case Publish():
            obj = {
                "cmd": "PUBLISH",
                "rid": command.rid,
                "queue": command.queue,
                "body": command.body,
            }
            if command.id is not None:
                obj["id"] = command.id
            if command.delay_ms:
                obj["delay_ms"] = command.delay_ms
        case Subscribe():
            obj = {
                "cmd": "SUBSCRIBE",
                "rid": command.rid,
                "queue": command.queue,
                "prefetch": command.prefetch,
            }
        case Ack():
            obj = {"cmd": "ACK", "rid": command.rid, "id": command.id}
        case Nack():
            obj = {"cmd": "NACK", "rid": command.rid, "id": command.id, "requeue": command.requeue}
        case PublishTopic():
            obj = {
                "cmd": "PUBLISH_TOPIC",
                "rid": command.rid,
                "topic": command.topic,
                "body": command.body,
            }
            if command.delay_ms:
                obj["delay_ms"] = command.delay_ms
        case Bind() | Unbind():
            obj = {
                "cmd": type(command).__name__.upper(),
                "rid": command.rid,
                "queue": command.queue,
                "pattern": command.pattern,
            }
        case Stats():
            obj = {"cmd": "STATS", "rid": command.rid}
        case Replicate():
            obj = {"cmd": "REPLICATE", "rid": command.rid, "term": command.term}
            if command.cluster is not None:
                obj["cluster"] = command.cluster
        case _:
            assert_never(command)
    return _dumps(obj)


# --- Replies: decode and encode -----------------------------------------------


def _decode_ok(obj: dict[str, Any]) -> Ok:
    _check_keys(obj, "OK", {"rid"}, {"id", "version", "queues", "stats"})
    return Ok(
        rid=_rid(obj),
        id=_name(obj, "id") if "id" in obj else None,
        version=_int(obj, "version", minimum=0, maximum=MAX_RID) if "version" in obj else None,
        queues=_int(obj, "queues", minimum=0, maximum=MAX_RID) if "queues" in obj else None,
        stats=_object(obj, "stats") if "stats" in obj else None,
    )


def _decode_err(obj: dict[str, Any]) -> Err:
    _check_keys(obj, "ERR", {"rid", "code", "message", "fatal"})
    return Err(
        rid=None if obj["rid"] is None else _rid(obj),
        code=_str(obj, "code"),
        message=_str(obj, "message"),
        fatal=_bool(obj, "fatal"),
    )


def _decode_deliver(obj: dict[str, Any]) -> Deliver:
    _check_keys(obj, "DELIVER", {"queue", "id", "body", "attempt"}, {"topic"})
    return Deliver(
        queue=_name(obj, "queue"),
        id=_name(obj, "id"),
        body=obj["body"],
        attempt=_int(obj, "attempt", minimum=1, maximum=MAX_RID),
        topic=_topic(obj, "topic") if "topic" in obj else None,
    )


_REPLY_DECODERS: dict[str, Callable[[dict[str, Any]], Reply]] = {
    "OK": _decode_ok,
    "ERR": _decode_err,
    "DELIVER": _decode_deliver,
}


def decode_reply(body: bytes) -> Reply:
    """Turn a frame body from the broker into a Reply (used by the client library)."""
    obj = _loads(body)
    cmd = _cmd(obj)
    decoder = _REPLY_DECODERS.get(cmd)
    if decoder is None:
        raise ProtocolError("UNKNOWN_COMMAND", f"unknown reply {cmd!r}")
    return decoder(obj)


def encode_reply(reply: Reply) -> bytes:
    """Turn a Reply into a frame body (pass the result to encode_frame)."""
    obj: dict[str, JsonValue]
    match reply:
        case Ok():
            obj = {"cmd": "OK", "rid": reply.rid}
            if reply.id is not None:
                obj["id"] = reply.id
            if reply.version is not None:
                obj["version"] = reply.version
            if reply.queues is not None:
                obj["queues"] = reply.queues
            if reply.stats is not None:
                obj["stats"] = reply.stats
        case Err():
            obj = {
                "cmd": "ERR",
                "rid": reply.rid,
                "code": reply.code,
                "message": reply.message,
                "fatal": reply.fatal,
            }
        case Deliver():
            obj = {
                "cmd": "DELIVER",
                "queue": reply.queue,
                "id": reply.id,
                "body": reply.body,
                "attempt": reply.attempt,
            }
            if reply.topic is not None:
                obj["topic"] = reply.topic
        case _:
            assert_never(reply)
    return _dumps(obj)
