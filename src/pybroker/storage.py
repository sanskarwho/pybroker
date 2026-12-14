"""Storage: makes messages survive crashes and restarts.

Responsibility:
    - Append-only write-ahead log: one record per event (ADD, ACK, DELIVERED),
      each with checksums, in numbered segment files (ADR 0009).
    - fsync according to ``BrokerConfig.fsync``.
    - Recovery: replay the log at start-up to rebuild the queues; cut off a torn
      last record, refuse to start on corruption anywhere else.

Knows nothing about the network. Tested on its own with a temp directory.

Record layout (all integers big-endian)::

    offset  size
         0     4  payload length
         4     1  record type (1 ADD, 2 ACK, 3 DELIVERED)
         5     4  CRC32 of bytes 0-4: can the length and type be trusted?
         9     4  CRC32 of the payload: can the data be trusted?
        13     n  payload: compact UTF-8 JSON

Each segment starts with an 8-byte header: ``PYBWAL`` and a 2-byte format version.

Why a bad record in the middle cannot be a torn write: payloads are JSON as
written by ``json.dumps``, which never emits a raw byte below 0x20 (control
characters are escaped). A valid header starts with a length below
``MAX_RECORD_BYTES``, so its first byte is 0x00-0x03 and its type byte is
0x01-0x03. So no valid record can be found inside a payload, and finding one
after a bad record means real records follow it: the damage is not at the end.
"""

from __future__ import annotations

import json
import logging
import struct
import zlib
from dataclasses import dataclass
from enum import IntEnum
from pathlib import Path
from typing import TypeAlias

from pybroker.protocol import JsonValue

logger = logging.getLogger(__name__)

SEGMENT_MAGIC = b"PYBWAL"
FORMAT_VERSION = 1
SEGMENT_HEADER = SEGMENT_MAGIC + FORMAT_VERSION.to_bytes(2, "big")

_RECORD_HEADER = struct.Struct(">IBII")  # length, type, header CRC, payload CRC
RECORD_HEADER_BYTES = _RECORD_HEADER.size  # 13
_CHECKED_HEADER_BYTES = 5  # length and type: what the header CRC covers

# A sanity cap, not a config value: the config can change between restarts, and
# recovery must still read what an older config wrote. 64 MiB is far above any
# frame the broker accepts.
MAX_RECORD_BYTES = 64 * 1024 * 1024


class CorruptLogError(Exception):
    """The log is damaged somewhere other than a torn last record.

    Recovery refuses to start rather than skip records: skipping could silently
    drop a message a producer was told is safe (ADR 0009).
    """


class RecordType(IntEnum):
    ADD = 1
    ACK = 2
    DELIVERED = 3


@dataclass(frozen=True)
class AddRecord:
    """A message was published to ``queue``."""

    message_id: str
    queue: str
    body: JsonValue


@dataclass(frozen=True)
class AckRecord:
    """The message is finished with: acked, or nacked without requeue."""

    message_id: str


@dataclass(frozen=True)
class DeliveredRecord:
    """The message was handed to a consumer once more. Counts attempts across restarts."""

    message_id: str


Record: TypeAlias = AddRecord | AckRecord | DeliveredRecord


# --- encoding ---------------------------------------------------------------------


def _dumps(value: dict[str, JsonValue]) -> bytes:
    # Same rules as the wire: compact, UTF-8, no NaN. ensure_ascii=False still
    # escapes control characters, which the module docstring relies on.
    return json.dumps(value, separators=(",", ":"), ensure_ascii=False, allow_nan=False).encode()


def encode_record(record: Record) -> bytes:
    """The bytes of one record, header and payload."""
    if isinstance(record, AddRecord):
        kind = RecordType.ADD
        payload = _dumps({"id": record.message_id, "queue": record.queue, "body": record.body})
    elif isinstance(record, AckRecord):
        kind = RecordType.ACK
        payload = _dumps({"id": record.message_id})
    else:
        kind = RecordType.DELIVERED
        payload = _dumps({"id": record.message_id})
    if len(payload) > MAX_RECORD_BYTES:
        raise ValueError(f"record of {len(payload)} bytes exceeds {MAX_RECORD_BYTES}")
    checked = struct.pack(">IB", len(payload), kind)
    return checked + struct.pack(">II", zlib.crc32(checked), zlib.crc32(payload)) + payload


def _decode_payload(kind: int, payload: bytes) -> Record:
    """Turn a checksummed payload into a record. Raises ValueError if it makes no sense."""
    value = json.loads(payload.decode())
    if not isinstance(value, dict) or not isinstance(value.get("id"), str):
        raise ValueError("payload is not an object with a string id")
    if kind == RecordType.ADD:
        if set(value) != {"id", "queue", "body"} or not isinstance(value["queue"], str):
            raise ValueError("bad ADD payload")
        return AddRecord(value["id"], value["queue"], value["body"])
    if set(value) != {"id"}:
        raise ValueError("unexpected fields")
    if kind == RecordType.ACK:
        return AckRecord(value["id"])
    if kind == RecordType.DELIVERED:
        return DeliveredRecord(value["id"])
    raise ValueError(f"unknown record type {kind}")


# --- reading ----------------------------------------------------------------------


def _record_end(data: bytes, offset: int) -> int | None:
    """Where the record at ``offset`` ends, if both its checksums are good, else None."""
    if len(data) - offset < RECORD_HEADER_BYTES:
        return None
    fields: tuple[int, int, int, int] = _RECORD_HEADER.unpack_from(data, offset)
    length, _kind, header_crc, payload_crc = fields
    if zlib.crc32(data[offset : offset + _CHECKED_HEADER_BYTES]) != header_crc:
        return None
    if length > MAX_RECORD_BYTES:
        return None
    end = offset + RECORD_HEADER_BYTES + length
    if end > len(data):
        return None
    if zlib.crc32(data[offset + RECORD_HEADER_BYTES : end]) != payload_crc:
        return None
    return end


def _valid_record_after(data: bytes, offset: int) -> int | None:
    """The offset of the first good record after ``offset``, or None.

    Checking a position costs one 5-byte CRC unless the header matches, so this
    is linear in the bytes scanned. It only runs on a log damaged by a crash.
    """
    for position in range(offset + 1, len(data) - RECORD_HEADER_BYTES + 1):
        if _record_end(data, position) is not None:
            return position
    return None


@dataclass(frozen=True)
class SegmentContents:
    """What one segment file holds."""

    records: list[Record]
    # Bytes up to the end of the last good record. Smaller than the file only
    # when the tail is torn; recovery truncates the file to this length.
    valid_bytes: int
    torn_bytes: int


def parse_segment(data: bytes, *, name: str, last: bool) -> SegmentContents:
    """Read the records of one segment, given its bytes.

    In the ``last`` segment, a bad record with no good record after it is a torn
    tail: the broker died while writing it. Anything else that is wrong raises
    CorruptLogError. A sealed segment (not ``last``) was fsynced before the next
    one was created, so it cannot have a torn tail.
    """
    if len(data) < len(SEGMENT_HEADER):
        if last and SEGMENT_HEADER.startswith(data):
            # Died while creating the file: nothing was ever written to it.
            return SegmentContents([], 0, len(data))
        raise CorruptLogError(f"{name}: too short for a segment header")
    if not data.startswith(SEGMENT_MAGIC):
        raise CorruptLogError(f"{name}: not a pybroker log segment")
    if data[: len(SEGMENT_HEADER)] != SEGMENT_HEADER:
        version = int.from_bytes(data[len(SEGMENT_MAGIC) : len(SEGMENT_HEADER)], "big")
        raise CorruptLogError(f"{name}: unsupported log format version {version}")

    records: list[Record] = []
    offset = len(SEGMENT_HEADER)
    while offset < len(data):
        end = _record_end(data, offset)
        if end is None:
            if last and _valid_record_after(data, offset) is None:
                return SegmentContents(records, offset, len(data) - offset)
            raise CorruptLogError(f"{name}: damaged record at byte {offset}")
        kind = data[offset + 4]
        try:
            records.append(_decode_payload(kind, data[offset + RECORD_HEADER_BYTES : end]))
        except (ValueError, UnicodeDecodeError) as exc:
            # The checksums matched, so these are the bytes we wrote: a bug or a
            # newer format, never a torn write.
            raise CorruptLogError(f"{name}: unreadable record at byte {offset}: {exc}") from exc
        offset = end
    return SegmentContents(records, offset, 0)


def read_segment(path: Path, *, last: bool) -> SegmentContents:
    """``parse_segment`` on a file. Reads it whole: segments are tens of MiB at most."""
    return parse_segment(path.read_bytes(), name=path.name, last=last)
