"""Independent literal request/assigned envelope authority regression."""
import pathlib
import struct
import sys

sys.path.insert(0, str(pathlib.Path('tools').resolve()))
from coordinator_recovery_oracle import envelope, request_envelope
from storage_oracle import Invalid, coordinator_command, crc32c


def vi(value):
    value *= 2
    result = bytearray()
    while value >= 128:
        result.append((value & 127) | 128)
        value >>= 7
    return result + bytes([value])


def refuses(decoder, value):
    try:
        decoder(value)
    except Invalid:
        return
    raise AssertionError('wrong envelope authority accepted')


root = pathlib.Path('tests/fixtures/storage-v1')
key = bytes.fromhex((root / 'coordinator-standalone-vector-key.hex').read_text())
value = bytes.fromhex((root / 'coordinator-standalone-vector.hex').read_text())
time = coordinator_command(value)['time']
record = b'\0\0\0' + vi(len(key)) + key + vi(len(value)) + value + b'\0'
packet = bytearray(61) + vi(len(record)) + record
struct.pack_into('>i', packet, 8, len(packet) - 12)
struct.pack_into('>i', packet, 12, -1)
packet[16] = 2
struct.pack_into('>qqqhi', packet, 27, time, time, -1, -1, -1)
struct.pack_into('>i', packet, 57, 1)
struct.pack_into('>I', packet, 17, crc32c(packet[21:]))
assert request_envelope(packet) == (key, value)
refuses(envelope, packet)
assigned = bytearray(packet)
struct.pack_into('>q', assigned, 0, 17)
struct.pack_into('>i', assigned, 12, 7)
assert envelope(assigned) == (key, value)
refuses(request_envelope, assigned)
damaged = bytearray(packet)
damaged[-1] ^= 1
refuses(request_envelope, damaged)
refuses(envelope, damaged)
print('request placeholders, strict assigned headers, exact records and CRC refusal: PASS')
