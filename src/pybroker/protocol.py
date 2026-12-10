"""Wire protocol: turning bytes into commands, and replies back into bytes.

Responsibility:
    - Framing: where one message ends and the next begins on a TCP stream.
    - Encoding and decoding commands (PUBLISH, SUBSCRIBE, ACK, NACK) and replies.
    - Rejecting malformed or oversized input with a clear error.

Knows nothing about queues or disk. See docs/protocol.md for the format.

A frame is a 4-byte big-endian unsigned length followed by exactly that many bytes of body::

    +----------------------+---------------------------+
    | 4 bytes: body length | body: UTF-8 JSON object   |
    +----------------------+---------------------------+
"""

from __future__ import annotations

import asyncio
import struct

# ">I" = big-endian ("network order") unsigned 32-bit integer.
_HEADER = struct.Struct(">I")
HEADER_SIZE = _HEADER.size  # 4 bytes
_HEADER_MAX = 2**32 - 1  # the largest length 4 bytes can express

DEFAULT_MAX_FRAME_BYTES = 1024 * 1024  # 1 MiB, the limit on the body length


class ProtocolError(Exception):
    """The peer sent something that breaks the protocol.

    ``code`` is a short machine-readable string that goes into the ``ERR`` reply.
    ``fatal`` says whether the connection must be closed. A fatal error means the
    byte stream itself is no longer trustworthy (we cannot find where the next
    frame starts), so the only safe move is to disconnect. A non-fatal error means
    one frame had bad content but the frame boundaries are intact, so the
    connection can carry on after an ``ERR`` reply.
    """

    def __init__(self, code: str, message: str, *, fatal: bool = False) -> None:
        super().__init__(f"{code}: {message}")
        self.code = code
        self.message = message
        self.fatal = fatal


class IncompleteFrame(ConnectionError):
    """The stream ended partway through a frame.

    The peer disconnected (or crashed) mid-write. The partial bytes are thrown
    away: half a frame is never treated as a message.
    """


def encode_frame(body: bytes) -> bytes:
    """Prefix ``body`` with its length so the receiver knows where it ends."""
    if not body:
        raise ValueError("a frame body cannot be empty")
    if len(body) > _HEADER_MAX:
        raise ValueError(f"frame body of {len(body)} bytes does not fit a 4-byte length")
    return _HEADER.pack(len(body)) + body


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
