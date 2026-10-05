#!/usr/bin/env python3
"""Independent declarative KAS-17 codec literals, never a durable issuer.

Regeneration uses normative Python packing/CRC only, no production Rust code.
Higher epoch values are codec expectations with no leadership/authority claim.
"""
import hashlib
import json
from pathlib import Path
import struct
from storage_oracle import crc32c, fields

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT/'tests/fixtures/kas-17'
BASE = ROOT/'tests/fixtures/storage-v1'


def literal(name):
    return bytes.fromhex((BASE/(name+'.hex')).read_text())


def field(number, value):
    return struct.pack('<HHI', number, 1, len(value))+value


def full(magic, payload, revision):
    header = bytearray(literal('empty-checkpoint')[:112])
    header[:8] = magic
    struct.pack_into('<QQI', header, 88, revision, len(payload), crc32c(payload))
    struct.pack_into('<I', header, 108, crc32c(header[:108]))
    return bytes(header)+payload


def checkpoint(c, sequence, position, epochs, producers, time):
    p = struct.pack('<I', len(producers))
    for row in producers:
        p += struct.pack('<qhHiqQI', row['pid'], row['epoch'], 0,
                         row['next_sequence'], row['time'], row['activity'], len(row['retries']))
        for r in row['retries']:
            p += struct.pack('<iiqqq', r['first_sequence'], r['last_sequence'],
                             r['base_offset'], r['last_offset'], r['max_timestamp'])
    values = [struct.pack('<q', 0), struct.pack('<q', c), struct.pack('<QQQ', 1, sequence, position),
              struct.pack('<I', len(epochs))+b''.join(struct.pack('<iq', *e) for e in epochs),
              p, b'', struct.pack('<q', time)]
    return full(b'KASCCKP1', b''.join(field(i, v) for i, v in enumerate(values, 1)), 2)


def state(high, revision, cp_generation, cp_c, sequence, position, digest, operation):
    values = fields(literal('fresh-partition-state')[112:], range(1, 9))
    values[1] = struct.pack('<Q', high)
    values[5] = struct.pack('<QqQQ', cp_generation, cp_c, sequence, position)+digest
    values[6] = bytes([operation])*16
    return full(b'KASCSTA1', b''.join(field(i, v) for i, v in values.items()), revision)


def write(name, raw):
    (OUT/(name+'.hex')).write_text('\n'.join(raw[i:i+32].hex() for i in range(0, len(raw), 32))+'\n')


def main():
    OUT.mkdir(parents=True, exist_ok=True)
    ranges = []
    sequence, base = 2147483646, 0
    for index, count in enumerate([3, 3, 2, 3, 3]):
        last = (sequence+count-1) % (2**31)
        ranges.append(dict(first_sequence=sequence, last_sequence=last, base_offset=base,
                           last_offset=base+count-1, max_timestamp=1001+index))
        sequence = (last+1) % (2**31)
        base += count
    producers = [dict(pid=42, epoch=2, next_sequence=12, time=105, activity=5, retries=ranges)]
    cp = checkpoint(14, 6, 4096, [(7, 0), (9, 6)], producers, 105)
    old_cp = literal('empty-checkpoint')
    old_state = literal('fresh-partition-state')
    burn = state(3, 2, 2, 0, 0, 160, hashlib.sha256(old_cp).digest(), 5)
    final = state(3, 3, 3, 14, 6, 4096, hashlib.sha256(cp).digest(), 5)
    for name, raw in [('checkpoint-five-modular', cp), ('old-checkpoint', old_cp),
                      ('old-state', old_state), ('burn-state', burn), ('referencing-state', final),
                      ('checkpoint-expired', checkpoint(14, 7, 4208, [(7, 0), (9, 6)], [], 205)),
                      ('checkpoint-initial-epoch', checkpoint(0, 1, 320, [(7, 0)], [], 0)),
                      ('checkpoint-same-time-empty', checkpoint(0, 2, 480, [(9, 0)], [], 0))]:
        write(name, raw)
    expected = dict(evidence_kind='expectation-only', scope='qualification-checkpoint',
                    fixture_scope='codec-only; higher epoch has no durable issuance proof',
                    identities=['01'*16, '02'*16, '03'*16, '04'*16], partition=0,
                    checkpoint_revision=2, old_state_revision=1, generation=3,
                    config_revision=1, lifecycle_operation='05'*16, request_operation='06'*16, current_c=17,
                    checkpoint=dict(l=0, c=14, source=1, sequence=6, position=4096, time=105,
                                    epochs=[[7, 0], [9, 6]], producers=producers, coordinator=None))
    (OUT/'checkpoint-expectation.json').write_text(json.dumps(expected, indent=2, sort_keys=True)+'\n')
    hashes = {p.name: hashlib.sha256(bytes.fromhex(p.read_text())).hexdigest()
              for p in sorted(OUT.glob('*.hex'))}
    (OUT/'literal-sha256.json').write_text(json.dumps(hashes, indent=2, sort_keys=True)+'\n')


if __name__ == '__main__':
    main()
