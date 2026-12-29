"""Full-payload H.264 emulation validation against the original bytewise parser."""

import itertools
import random

import pytest

from halo_server.media.h264 import MAX_ACCESS_UNIT_BYTES, H264Error, _rbsp, slice_pps_id


def _reference_rbsp(data):
    """Keep the former implementation as an independent differential oracle."""
    output = bytearray()
    zeros = 0
    for index, value in enumerate(data):
        if zeros >= 2 and value == 3:
            if index + 1 == len(data) or data[index + 1] > 3:
                raise H264Error("Invalid H.264 emulation prevention")
            zeros = 0
            continue
        output.append(value)
        zeros = zeros + 1 if value == 0 else 0
    return bytes(output)


def _outcome(parser, data):
    try:
        return ("value", parser(data))
    except H264Error as error:
        return ("error", type(error), str(error))


def _escape(data):
    output = bytearray()
    zeros = 0
    for value in data:
        if zeros >= 2 and value <= 3:
            output.append(3)
            zeros = 0
        output.append(value)
        zeros = zeros + 1 if value == 0 else 0
    return bytes(output)


@pytest.mark.parametrize("length", range(8))
def test_exhaustive_short_inputs_preserve_values_and_validation_errors(length):
    # All 335,923 inputs across these lengths. Include every byte behavior class
    # and both boundaries of the invalid continuation range.
    for values in itertools.product((0, 1, 2, 3, 4, 255), repeat=length):
        data = bytes(values)
        assert _outcome(_rbsp, data) == _outcome(_reference_rbsp, data), data


def test_every_possible_escape_continuation_preserves_validation():
    for value in range(256):
        data = b"\x00\x00\x03" + bytes([value])
        assert _outcome(_rbsp, data) == _outcome(_reference_rbsp, data)
        if value <= 3:
            assert _rbsp(data) == b"\x00\x00" + bytes([value])
        else:
            with pytest.raises(H264Error, match="^Invalid H.264 emulation prevention$"):
                _rbsp(data)


@pytest.mark.parametrize(
    ("data", "expected"),
    [
        (b"", b""),
        (b"\x00\x00\x00\x03\x00", b"\x00" * 4),
        (b"\x00\x00\x03\x03", b"\x00\x00\x03"),
        (b"\x00\x00\x03\x00\x03", b"\x00\x00\x00\x03"),
        (b"\x00\x00\x03\x00\x00\x03\x00", b"\x00" * 5),
        (b"\x00" * 64 + b"\x03\x03", b"\x00" * 64 + b"\x03"),
        (b"\x00\x00\x01\x02\x04\xff", b"\x00\x00\x01\x02\x04\xff"),
    ],
)
def test_overlapping_zero_runs_and_literal_escape_bytes_are_not_reprocessed(data, expected):
    assert _reference_rbsp(data) == expected
    assert _rbsp(data) == expected


@pytest.mark.parametrize("length", [256, 4096, 65536, 1024 * 1024])
def test_seeded_large_valid_and_malformed_packets_match_original(length):
    rng = random.Random(0x48414C4F + length)
    raw = bytearray(rng.randbytes(length))
    for offset in range(0, length - 8, 97):
        raw[offset : offset + 8] = bytes(rng.choices((0, 0, 0, 1, 2, 3), k=8))
    data = _escape(raw)
    assert _reference_rbsp(data) == bytes(raw)
    assert _rbsp(data) == bytes(raw)
    for tail in (b"\x00\x00\x03", b"\x00\x00\x03\x04", b"\x00\x00\x03\xff"):
        malformed = data + b"\x80" + tail
        assert _outcome(_rbsp, malformed) == _outcome(_reference_rbsp, malformed)
        with pytest.raises(H264Error, match="^Invalid H.264 emulation prevention$"):
            _rbsp(malformed)


def test_seeded_unescaped_packets_match_original_for_all_byte_values():
    rng = random.Random(0x52425350)
    for length in (1, 2, 16, 257, 4096, 65536):
        for _ in range(16):
            data = rng.randbytes(length)
            assert _outcome(_rbsp, data) == _outcome(_reference_rbsp, data)


@pytest.mark.parametrize("tail", [b"\x00\x00\x03", b"\x00\x00\x03\x04"])
def test_slice_with_valid_header_still_rejects_malformed_end_of_maximum_payload(tail):
    # All three slice-header Exp-Golomb values are zero. The malformed tail is
    # almost 8 MiB later, so scanning only enough bytes to parse IDs is unsafe.
    nal = b"\x65\xe0" + b"\x55" * (MAX_ACCESS_UNIT_BYTES - 2 - len(tail)) + tail
    with pytest.raises(H264Error, match="^Invalid H.264 emulation prevention$"):
        slice_pps_id(nal)


def test_maximum_payload_without_escapes_preserves_all_bytes():
    data = b"\x55" * MAX_ACCESS_UNIT_BYTES
    assert _rbsp(data) == _reference_rbsp(data) == data
