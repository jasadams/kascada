"""Independent KAS-79 disk -> native command -> reducer -> owner observation check.

No Rust codec imports. Validates actual canonical framing, both CRCs, ordinal and
seal chain, exact one-record Kafka framing and full typed coordinator state.
"""
import pathlib
import shlex
import struct
import sys

from storage_oracle import (CoordinatorModel, command, coordinator_command,
                            crc32c, frame_header, key_bytes, native_header,
                            require, seal, segment, typed_record)


def envelope(data):
    """Strict assigned canonical disk envelope; request placeholders refuse."""
    return _envelope(data, request=False)


def request_envelope(data):
    """NativeCommandPlan input, before broker offset/epoch assignment."""
    return _envelope(data, request=True)


def _envelope(data, request):
    info = native_header(data, stored=not request)
    if request:
        require(info['base'] == 0 and info['epoch'] == -1,
                'exact unassigned coordinator request placeholders')
    require(info['count'] == 1 and struct.unpack_from('>h', data, 21)[0] == 0,
            'coordinator one uncompressed record')
    require(struct.unpack_from('>i', data, 23)[0] == 0, 'one offset delta')
    require(data[43:57] == bytes.fromhex('ffffffffffffffffffffffffffff'), 'no producer identity')
    position = 61

    def vi():
        nonlocal position
        value = 0
        for shift in range(0, 70, 7):
            require(position < len(data), 'varint truncated')
            byte = data[position]
            position += 1
            value |= (byte & 127) << shift
            if byte < 128:
                return (value >> 1) ^ -(value & 1)
        raise ValueError('varint overflow')

    length = vi()
    end = position + length
    require(0 <= length and end == len(data), 'exact record length')
    require(data[position] == 0, 'record attributes')
    position += 1
    require(vi() == 0 and vi() == 0, 'record timestamp/offset deltas')
    length = vi()
    require(0 <= length <= end - position, 'key length')
    key = data[position:position + length]
    position += length
    length = vi()
    require(0 <= length <= end - position, 'value length')
    value = data[position:position + length]
    position += length
    require(vi() == 0 and position == end, 'no headers/trailing record')
    cmd = coordinator_command(value)
    require(struct.unpack_from('>q', data, 27)[0] == cmd['time']
            == struct.unpack_from('>q', data, 35)[0], 'command timestamp')
    return key, value


def disk(path, model=None):
    data = path.read_bytes()
    header = segment(data[:160])
    if model is None:
        require(header['generation'] == 1 and header['predecessor'] == 0, 'genesis source')
        model = CoordinatorModel()
    else:
        require(header['predecessor'] == model.disk_generation, 'exact source predecessor generation')
    require(header['base'] == model.offset + 1, 'exact successor base')
    at, ordinal, previous_end, sequence, frontier = 160, 0, 160, getattr(model, 'disk_sequence', 0), model.offset + 1
    epoch = header['epoch']
    group, pending = [], []
    while at < len(data):
        kind, length = frame_header(data[at:at + 32])
        end = at + 32 + length
        require(end <= len(data), 'complete observed history')
        raw = data[at:end]
        require(crc32c(raw[:24] + raw[28:]) == struct.unpack_from('<I', raw, 24)[0], 'frame CRC')
        require(struct.unpack_from('<Q', raw, 16)[0] == ordinal, 'ordinal chain')
        ordinal += 1
        if kind == 1:
            key, value = envelope(raw[32:])
            base = struct.unpack_from('>q', raw, 32)[0]
            require(base == frontier, 'native contiguous offset')
            frontier += 1
            pending.append((base, key, value))
            group.append(raw)
        elif kind == 2:
            cmd = command(raw[32:])
            require(cmd['kind'] == 1 and cmd['start'] == frontier and cmd['epoch'] >= epoch,
                    'canonical EpochStart')
            epoch = cmd['epoch']
            group.append(raw)
        else:
            s = seal(raw[32:])
            require((s['sequence'], s['previous_end'], s['end']) == (sequence + 1, previous_end, end),
                    'canonical seal position chain')
            require(s['count'] == len(group) and s['first_ordinal'] == ordinal - len(group) - 1,
                    'seal membership')
            require(s['previous_c'] == model.offset + 1 and s['next_c'] == frontier and s['epoch'] == epoch,
                    'seal committed prefix')
            require(s['rolling_crc'] == crc32c(b''.join(group)), 'rolling group CRC')
            for offset, key, value in pending:
                model.apply(value, dict(offset=offset, generation=header['generation'],
                                        sequence=s['sequence'], end=end, c=frontier), key)
            group, pending = [], []
            previous_end, sequence = end, s['sequence']
        require(len(group) <= 32, 'bounded group')
        at = end
    require(not group, 'complete committed source history')
    model.disk_generation = header['generation']
    model.disk_sequence = sequence
    return model


def observation(path, expected_version=141):
    values, fence_c = {}, {}
    version = None
    for line in path.read_text().splitlines():
        p = shlex.split(line)
        tag = p[0]
        if tag == 'V':
            version = int(p[1])
            continue
        identity = bytes.fromhex(p[1])
        if tag in ('G', 'I', 'S', 'O'):
            group = identity.decode()
        if tag == 'G':
            values[key_bytes(1, group)] = {1:int(p[2]), 2:int(p[3]), 3:int(p[4]),
                4:int(p[5]), 5:bytes.fromhex(p[6]), 6:int(p[7])}
        elif tag == 'I':
            operation, time = bytes.fromhex(p[3]), int(p[4])
            values[key_bytes(2, group)] = {1:-1, 2:1, 3:bool(int(p[2])), 4:None,
                5:None, 6:None, 7:[], 8:time, 9:1, 10:operation, 11:time}
        elif tag == 'S':
            values[key_bytes(2, group)] = typed_record('group', b'\x01\x00\x00\x00' + bytes.fromhex(p[2]))
        elif tag == 'O':
            values[key_bytes(3, group, bytes.fromhex(p[2]), int(p[3]))] = typed_record(
                'offset', b'\x01\x00\x00\x00' + bytes.fromhex(p[4]))
        elif tag == 'F':
            values[key_bytes(4, topic=identity)] = {1:bytes.fromhex(p[2]),
                2:int(p[4]), 3:int(p[3]), 4:int(p[5]), 5:bool(int(p[6])),
                6:int(p[7]), 7:int(p[8]), 8:int(p[9]), 9:int(p[10]), 10:None}
        elif tag == 'C':
            fence_c[identity] = int(p[2])
    for topic, c in fence_c.items():
        values[key_bytes(4, topic=topic)][10] = c
    require(version == expected_version, 'owner version')
    return values


def main(root, reframed=False):
    model = disk(root / 'topic-02020202020202020202020202020202-partition-0000000000'
                 / 'segment-0000000000000001.log')
    require(model.offset == 140, 'exact 141 committed commands')
    names = ('recovered.txt',) if reframed else ('live.txt', 'recovered.txt')
    for name in names:
        actual = observation(root / name)
        require(actual == model.values, f'{name}: exact full committed state differs')
    label = ('recovered == host-reframed canonical fixture' if reframed else
             'live == SIGKILL/restart == canonical sealed native history')
    print(f'Independent oracle: 141 committed commands; {len(model.values)} exact state rows; {label}')


def rewrite_history(path, mode):
    """Host fault fixture: rebuild all outer checksums so semantics are decisive."""
    data = path.read_bytes()
    frames = []
    at = 160
    while at < len(data):
        kind, length = frame_header(data[at:at + 32])
        if kind != 3:
            frames.append([kind, bytearray(data[at + 32:at + 32 + length])])
        at += 32 + length
    if mode in ('unsupported', 'malformed', 'impossible'):
        native = frames[1][1]
        _, value = envelope(native)
        start = native.index(value, 61)
        if mode == 'unsupported':
            struct.pack_into('<H', native, start, 2)
        elif mode == 'malformed':
            struct.pack_into('<I', native, start + 28, 65536)
        else:
            # First IssuedGeneration expected-issued floor must be -1, not0.
            pos = start + 40
            while struct.unpack_from('<H', native, pos)[0] != 2:
                pos += 8 + struct.unpack_from('<I', native, pos + 4)[0]
            struct.pack_into('<i', native, pos + 8, 0)
        struct.pack_into('>I', native, 17, crc32c(native[21:]))
    if mode == 'corrupt-native':
        frames[1][1][-1] ^= 1  # outer CRC is repaired; native CRC must refuse
    if mode == 'tail':
        # Fully valid speculative native prefix, deliberately no final seal.
        tail = bytearray(frames[-2][1])
        struct.pack_into('>q', tail, 0, 141)
    out = bytearray(data[:160])
    ordinal = sequence = frontier = 0
    previous_end = 160

    def framed(kind, payload):
        nonlocal ordinal
        raw = bytearray(struct.pack('<4sHHQQII', b'KFR1', kind, 1, len(payload), ordinal, 0, 0) + payload)
        ordinal += 1
        struct.pack_into('<I', raw, 24, crc32c(raw[:24] + raw[28:]))
        return raw

    width = 32 if mode == 'full32' else 1
    for first in range(0, len(frames), width):
        group = frames[first:first + width]
        old_c, first_ordinal = frontier, ordinal
        raw = bytearray()
        for kind, payload in group:
            raw += framed(kind, payload)
            if kind == 1:
                frontier += 1
        sequence += 1
        end = len(out) + len(raw) + 104
        payload = struct.pack('<QQQIIqqQiIII', sequence, previous_end, first_ordinal,
                              len(group), 0, old_c, frontier, end, 7, 0, crc32c(raw), 0)
        out += raw + framed(3, payload)
        previous_end = end
    if mode == 'tail':
        out += framed(1, tail)
    path.write_bytes(out)


if __name__ == '__main__':
    if len(sys.argv) == 3 and sys.argv[1] == '--multi-live':
        root = pathlib.Path(sys.argv[2])
        directory = root / 'topic-02020202020202020202020202020202-partition-0000000000'
        model = None
        for path in sorted(directory.glob('segment-*.log')):
            model = disk(path, model)
        require(model.offset == 140, 'all141 actual multi-source commands')
        require(observation(root / 'live.txt') == model.values, 'live versus independent sealed history')
        print('Actual multi-source sealed history independently matches complete live projection')
    elif len(sys.argv) == 3 and sys.argv[1] == '--observations':
        root = pathlib.Path(sys.argv[2])
        require(observation(root / 'live.txt') == observation(root / 'recovered.txt'), 'all recovered fields match qualified live history')
    elif len(sys.argv) == 4 and sys.argv[1] == '--rewrite':
        rewrite_history(pathlib.Path(sys.argv[2]), sys.argv[3])
    elif len(sys.argv) == 3 and sys.argv[1] == '--reframed':
        main(pathlib.Path(sys.argv[2]), reframed=True)
    else:
        main(pathlib.Path(sys.argv[1]))
