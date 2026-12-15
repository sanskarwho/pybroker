"""Write-ahead log: record format and reading segments, without any I/O but bytes."""

from __future__ import annotations

import struct
import zlib

import pytest
from hypothesis import given
from hypothesis import strategies as st

from pybroker.storage import (
    RECORD_HEADER_BYTES,
    SEGMENT_HEADER,
    AckRecord,
    AddRecord,
    CorruptLogError,
    DeliveredRecord,
    MoveRecord,
    Record,
    encode_record,
    parse_segment,
)

ADD = AddRecord("m1", "emails", {"to": "asha", "tags": ["a", "ü"], "n": None})
ACK = AckRecord("m1")
DELIVERED = DeliveredRecord("m1")
MOVE = MoveRecord("m1", "emails.dlq")


def segment(*records: Record) -> bytes:
    return SEGMENT_HEADER + b"".join(encode_record(r) for r in records)


def test_records_round_trip() -> None:
    contents = parse_segment(segment(ADD, DELIVERED, MOVE, ACK), name="s", last=False)
    assert contents.records == [ADD, DELIVERED, MOVE, ACK]
    assert contents.torn_bytes == 0


def test_an_empty_segment_has_no_records() -> None:
    assert parse_segment(SEGMENT_HEADER, name="s", last=False).records == []


def test_control_characters_in_a_body_are_escaped() -> None:
    # The torn-tail rule relies on payloads never containing raw bytes below 0x20.
    record = encode_record(AddRecord("m", "q", "\x00\x01\n\x1f"))
    payload = record[RECORD_HEADER_BYTES:]
    assert all(byte >= 0x20 for byte in payload)


# --- torn tails ---------------------------------------------------------------------


@pytest.mark.parametrize("cut", range(1, len(encode_record(ADD))))
def test_a_last_record_cut_anywhere_is_a_torn_tail(cut: int) -> None:
    good = segment(ACK, DELIVERED)
    data = good + encode_record(ADD)[:cut]
    contents = parse_segment(data, name="s", last=True)
    assert contents.records == [ACK, DELIVERED]
    assert contents.valid_bytes == len(good)
    assert contents.torn_bytes == cut


def test_a_zero_filled_tail_is_torn() -> None:
    # Some file systems extend a file with zeros when a crash interrupts a write.
    good = segment(ADD)
    contents = parse_segment(good + bytes(4096), name="s", last=True)
    assert contents.records == [ADD]
    assert contents.valid_bytes == len(good)


def test_a_last_record_with_a_bad_payload_checksum_is_torn() -> None:
    record = bytearray(encode_record(ADD))
    record[-1] ^= 0xFF
    contents = parse_segment(segment(ACK) + bytes(record), name="s", last=True)
    assert contents.records == [ACK]


def test_a_torn_segment_header_counts_as_empty() -> None:
    contents = parse_segment(SEGMENT_HEADER[:3], name="s", last=True)
    assert contents.records == []
    assert contents.valid_bytes == 0


@given(
    st.lists(
        st.one_of(
            st.builds(AddRecord, st.text(min_size=1), st.text(min_size=1), st.text()),
            st.builds(AckRecord, st.text(min_size=1)),
            st.builds(DeliveredRecord, st.text(min_size=1)),
            st.builds(MoveRecord, st.text(min_size=1), st.text(min_size=1)),
        ),
        max_size=6,
    ),
    st.data(),
)
def test_any_cut_keeps_exactly_the_complete_records(
    records: list[Record], data: st.DataObject
) -> None:
    encoded = [encode_record(r) for r in records]
    full = SEGMENT_HEADER + b"".join(encoded)
    cut = data.draw(st.integers(len(SEGMENT_HEADER), len(full)))
    contents = parse_segment(full[:cut], name="s", last=True)

    complete, end = [], len(SEGMENT_HEADER)
    for record, raw in zip(records, encoded, strict=True):
        if end + len(raw) > cut:
            break
        complete.append(record)
        end += len(raw)
    assert contents.records == complete
    assert contents.valid_bytes == end


# --- corruption ---------------------------------------------------------------------


def test_damage_followed_by_good_records_is_corruption() -> None:
    first = bytearray(encode_record(ADD))
    first[RECORD_HEADER_BYTES + 3] ^= 0x01  # flip one bit in the payload
    data = SEGMENT_HEADER + bytes(first) + encode_record(ACK)
    with pytest.raises(CorruptLogError, match="byte 8"):
        parse_segment(data, name="s", last=True)


def test_a_corrupt_length_in_the_middle_is_not_mistaken_for_a_torn_tail() -> None:
    # A length that points past the end of the file looks like a torn write,
    # but the good record after it proves it is not the end.
    first = bytearray(encode_record(ADD))
    first[0] = 0x02
    data = SEGMENT_HEADER + bytes(first) + encode_record(ACK)
    with pytest.raises(CorruptLogError):
        parse_segment(data, name="s", last=True)


def test_a_torn_tail_in_a_sealed_segment_is_corruption() -> None:
    data = segment(ADD) + encode_record(ACK)[:5]
    with pytest.raises(CorruptLogError):
        parse_segment(data, name="s", last=False)


def test_a_checksummed_but_unreadable_record_is_corruption() -> None:
    record = bytearray(encode_record(ACK))
    record[4] = 9  # unknown type; fix the header checksum so only the type is wrong
    record[5:9] = struct.pack(">I", zlib.crc32(bytes(record[:5])))
    with pytest.raises(CorruptLogError, match="unreadable"):
        parse_segment(SEGMENT_HEADER + bytes(record), name="s", last=True)


@pytest.mark.parametrize(
    ("data", "match"),
    [
        (b"NOTALOG!", "not a pybroker"),
        (b"PYBWAL\x00\x02", "version 2"),
        (b"PY", "too short"),
    ],
)
def test_a_bad_segment_header_is_corruption(data: bytes, match: str) -> None:
    with pytest.raises(CorruptLogError, match=match):
        parse_segment(data, name="s", last=False)
