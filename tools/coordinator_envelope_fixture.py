"""Independent KAS-77 Kafka v2 envelope fixture builder (no Rust codec calls).

Run `python3 tools/coordinator_envelope_fixture.py --write` to regenerate;
without --write this checks the frozen bytes. Existing KAS-12 literals provide
key/value bytes. This constructs Kafka's big-endian header and zigzag record
fields directly, with the independent bitwise Castagnoli implementation.
"""
import argparse
import pathlib
import struct

from storage_oracle import crc32c, native_header

ROOT = pathlib.Path(__file__).resolve().parents[1] / "tests/fixtures/storage-v1"


def literal(name):
    return bytes.fromhex((ROOT / (name + ".hex")).read_text())


def varint(number):
    number *= 2  # all fixture deltas/lengths are nonnegative
    result = bytearray()
    while number >= 128:
        result.append((number & 127) | 128)
        number >>= 7
    result.append(number)
    return bytes(result)


def envelope():
    key = literal("coordinator-standalone-vector-key")
    value = literal("coordinator-standalone-vector")
    record = b"\0\0\0" + varint(len(key)) + key + varint(len(value)) + value + b"\0"
    body = varint(len(record)) + record
    # base offset, batch length, leader epoch, magic, CRC, attributes,
    # last delta, first/max timestamp, producer triple, record count.
    header = struct.pack(">qiibIhiqqqhii", 0, 49 + len(body), -1, 2, 0,
                         0, 0, 110, 110, -1, -1, -1, 1)
    batch = bytearray(header + body)
    struct.pack_into(">I", batch, 17, crc32c(batch[21:]))
    info = native_header(batch, stored=False)
    assert (info["count"], info["base_timestamp"], info["max_timestamp"]) == (1, 110, 110)
    return bytes(batch)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--write", action="store_true")
    args = parser.parse_args()
    result = envelope()
    target = ROOT / "coordinator-native-envelope.hex"
    if args.write:
        target.write_text(result.hex() + "\n")
    else:
        assert literal("coordinator-native-envelope") == result, "frozen envelope differs"
    print(f"Independent coordinator envelope: {len(result)} bytes; exact match")
