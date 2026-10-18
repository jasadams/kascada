#!/usr/bin/env python3
"""Independent little-endian KAS-81 golden history; no Rust implementation import.

--write emits reviewed finite fixtures. Default verifies exact frozen bytes and
literal expected state history, including deadline refusal and row retirement.
This is a state/codec oracle, not native marker or Kafka compatibility evidence.
"""
import argparse
import pathlib
import struct

ROOT = pathlib.Path(__file__).resolve().parents[1]
FIXTURES = ROOT / "tests/fixtures/storage-v1"
ID = b"shared"


def n(fmt, value):
    return struct.pack("<" + fmt, value)


def fields(values):
    return b"\x01\0\0\0" + b"".join(
        struct.pack("<HHI", i, 1, len(v)) + v
        for i, v in enumerate(values, 1)
    )


def optional(value):
    return b"\0" if value is None else b"\x01" + n("q", value)


def partition(topic, done=False):
    return fields([
        bytes([topic]) * 16, n("i", 0), bytes([done]), n("q", 3 if done else -1),
        n("Q", int(done)), n("Q", int(done)), n("Q", 256 if done else 0),
        n("q", 4 if done else 0),
    ])


def state(pid, revision, cycle, status, time, operation, reason=0, done=False):
    members = [] if status in (1,5,6) else [partition(1, done), partition(2, done)]
    return fields([
        n("q", pid), n("h", 0), optional(None), b"\0", n("Q", revision),
        n("Q", cycle), bytes([status]), n("i", 100),
        optional(None if status == 1 else 110), optional(None if status == 1 else 210),
        optional(time + 1000 if status in (1, 5, 6) else None),
        n("I", len(members)) + b"".join(n("I", len(m)) + m for m in members),
        bytes([reason]), bytes([operation]) * 16, n("q", time), n("q", 1000),
    ])


def command(kind, operation, time, entry):
    return struct.pack("<HH", 1, kind) + bytes([operation]) * 16 + struct.pack(
        "<qII", time, 1, len(entry)
    ) + entry


def transition(action, operation, time, expected, after):
    revision, pid, cycle = expected
    entry = fields([
        n("I", len(ID)) + ID, bytes([action]), n("Q", revision), n("q", pid),
        n("h", -1 if pid == -1 else 0), n("Q", cycle), after,
    ])
    return command(7, operation, time, entry)


def fixtures():
    key = struct.pack("<HHI", 1, 5, len(ID)) + ID
    ready = state(41, 1, 0, 1, 100, 1)
    ongoing = state(41, 2, 1, 2, 110, 2)
    decision = state(41, 3, 1, 3, 200, 3, 1)
    progress = state(41, 4, 1, 3, 211, 4, 1, True)
    complete = state(41, 5, 1, 5, 220, 5, 1, True)
    retire = fields([n("I", len(ID)) + ID, n("Q", 5), n("q", 41), n("h", 0), n("Q", 1), n("q", 1220)])
    return {
        "transaction-key": key,
        "transaction-ready": transition(1, 1, 100, (0, -1, 0), ready),
        "transaction-enroll": transition(2, 2, 110, (1, 41, 0), ongoing),
        "transaction-decide": transition(3, 3, 200, (2, 41, 1), decision),
        "transaction-progress": transition(5, 4, 211, (3, 41, 1), progress),
        "transaction-complete": transition(6, 5, 220, (4, 41, 1), complete),
        "transaction-retire": command(8, 6, 1220, retire),
        "transaction-ready-again": transition(1, 7, 1300, (0, -1, 0), state(42, 1, 0, 1, 1300, 7)),
        "transaction-timeout": transition(4, 8, 210, (2, 41, 1), state(41, 3, 1, 4, 210, 8, 2)),
        "transaction-late-commit": transition(3, 9, 210, (2, 41, 1), state(41, 3, 1, 3, 210, 9, 1)),
        "transaction-stale-commit": transition(3, 10, 200, (2, 40, 1), state(41, 3, 1, 3, 200, 10, 1)),
        "transaction-final-snapshot": struct.pack("<HHqII", 1, 0, 4, 1, len(key)) + key + n("I", len(complete)) + complete,
    }


def record(raw):
    assert raw[:4] == b"\x01\0\0\0"
    out, position, previous = {}, 4, 0
    while position < len(raw):
        i, flags, length = struct.unpack_from("<HHI", raw, position)
        assert i > previous and flags == 1
        position += 8
        assert position + length <= len(raw)
        out[i] = raw[position:position + length]
        previous, position = i, position + length
    assert position == len(raw)
    return out


def number(value, signed=False):
    return int.from_bytes(value, "little", signed=signed)


def unpack_optional(raw, width=8):
    assert raw == b"\0" or len(raw) == width + 1 and raw[0] == 1
    return None if raw == b"\0" else number(raw[1:], True)


def members(raw):
    count = number(raw[:4])
    assert 0 <= count <= 128
    out, position = [], 4
    for _ in range(count):
        length = number(raw[position:position + 4])
        position += 4
        item = record(raw[position:position + length])
        position += length
        assert set(item) == set(range(1, 9))
        assert len(item[1]) == 16 and item[1] != bytes(16)
        assert len(item[2]) == 4 and number(item[2], True) >= 0
        assert item[3] in (b"\0", b"\1")
        assert all(len(item[i]) == 8 for i in range(4, 9))
        if item[3] == b"\1":
            assert all(number(item[i]) > 0 for i in (5, 6, 7))
            assert 0 <= number(item[4], True) < number(item[8], True)
        else:
            assert number(item[4], True) == -1
            assert all(number(item[i]) == 0 for i in (5, 6, 7, 8))
        out.append(item)
    assert position == len(raw)
    keys = [(p[1], p[2]) for p in out]
    assert keys == sorted(set(keys))
    return out


def validate_state(state):
    assert set(state) == set(range(1, 17))
    widths = {1: 8, 2: 2, 5: 8, 6: 8, 7: 1, 8: 4, 13: 1, 14: 16, 15: 8, 16: 8}
    assert all(len(state[i]) == width for i, width in widths.items())
    pid, epoch, revision, cycle, status = (number(state[i], i in (1, 2)) for i in (1, 2, 5, 6, 7))
    assert pid >= 0 and 0 <= epoch <= 32767 and revision > 0 and 1 <= status <= 6
    timeout, time, retention = (number(state[i], True) for i in (8, 15, 16))
    assert timeout > 0 and time >= 0 and retention > 0 and state[14] != bytes(16)
    previous_pid = unpack_optional(state[3])
    previous_epoch = unpack_optional(state[4], 4)
    assert (previous_pid is None) == (previous_epoch is None)
    if previous_pid is not None:
        assert 0 <= previous_pid <= pid and 0 <= previous_epoch <= 32767
        assert (previous_pid == pid and previous_epoch + 1 == epoch) or (
            previous_pid < pid and previous_epoch == 32767 and epoch == 0)
    start, deadline, retirement = (unpack_optional(state[i]) for i in (9, 10, 11))
    assert all(t is None or 0 <= t <= (1 << 63) - 1 for t in (start, deadline, retirement))
    enrolled = members(state[12])
    reason = number(state[13])
    if status == 1:
        assert start is None and deadline is None and not enrolled and reason == 0
    else:
        assert previous_pid is None and cycle > 0
        assert bool(enrolled) == (status in (2,3,4))
        assert start is not None and start <= time and deadline == start + timeout
        assert reason == 0 if status == 2 else reason == 1 if status in (3, 5) else 1 <= reason <= 3
        if status == 2:
            assert all(p[3] == b"\0" for p in enrolled)
    assert retirement == time + retention if status in (1, 5, 6) else retirement is None
    return enrolled


def apply(raw, old):
    version, kind = struct.unpack_from("<HH", raw)
    assert version == 1 and kind in (7, 8)
    time, count, length = struct.unpack_from("<qII", raw, 20)
    assert count == 1 and length == len(raw) - 36
    entry = record(raw[36:])
    start = 2 if kind == 8 else 3
    expected = (number(entry[start]), number(entry[start + 1], True), number(entry[start + 2], True), number(entry[start + 3]))
    actual = (0, -1, -1, 0) if old is None else (number(old[5]), number(old[1], True), number(old[2], True), number(old[6]))
    assert expected == actual
    if kind == 8:
        assert number(old[7]) in (1, 5, 6) and old[11][0] == 1
        assert time >= number(old[11][1:], True) == number(entry[6], True)
        return None
    after = record(entry[7])
    enrolled = validate_state(after)
    assert number(after[5]) == actual[0] + 1
    assert after[14] == raw[4:20] and number(after[15], True) == time
    action = number(entry[2])
    if old is not None:
        assert time >= number(old[15], True)
    if action == 1:
        assert number(after[7]) == 1
        if old is None:
            assert number(after[2]) == 0 and number(after[6]) == 0 and after[3] == b"\0"
        else:
            assert number(old[7]) in (1, 5, 6) and old[6] == after[6]
            old_pid, new_pid = number(old[1], True), number(after[1], True)
            old_epoch, new_epoch = number(old[2], True), number(after[2], True)
            assert (old_pid == new_pid and old_epoch < 32767 and new_epoch == old_epoch + 1) or (
                old_epoch == 32767 and new_pid > old_pid and new_epoch == 0)
            assert after[3] == b"\0" or unpack_optional(after[3]) == old_pid and unpack_optional(after[4], 4) == old_epoch
    elif action == 2:
        assert number(old[7]) in (1, 2, 5, 6) and number(after[7]) == 2
        assert all(old[i] == after[i] for i in (1, 2, 8, 16))
        if number(old[7]) == 2:
            assert all(old[i] == after[i] for i in (6, 9, 10))
            assert time < unpack_optional(old[10])
            prior = members(old[12])
            assert len(enrolled) > len(prior)
            assert {(p[1], p[2]) for p in prior} < {(p[1], p[2]) for p in enrolled}
        else:
            assert number(after[6]) == number(old[6]) + 1 and unpack_optional(after[9]) == time
    elif action in (3, 4):
        assert number(old[7]) == 2 and number(after[7]) == action
        assert all(old[i] == after[i] for i in (1, 2, 6, 8, 9, 10, 12, 16))
        deadline = number(old[10][1:], True)
        assert action != 3 or time < deadline
        assert number(after[13]) != 2 or time >= deadline
    elif action == 5:
        assert number(old[7]) in (3, 4) and old[7] == after[7]
        assert all(old[i] == after[i] for i in (1, 2, 6, 8, 9, 10, 13, 16))
        prior = members(old[12])
        assert len(prior) == len(enrolled)
        assert [(p[1], p[2]) for p in prior] == [(p[1], p[2]) for p in enrolled]
        progress = 0
        for a, b in zip(prior, enrolled):
            assert a == b or a[3] == b"\0" and b[3] == b"\1"
            progress += a != b
        assert progress > 0
    elif action == 6:
        assert number(old[7]) in (3, 4)
        assert number(after[7]) == number(old[7]) + 2
        assert all(old[i] == after[i] for i in (1, 2, 6, 8, 9, 10, 13, 16))
        assert not enrolled and all(p[3] == b"\1" for p in members(old[12]))
    else:
        raise AssertionError("unknown action")
    return after


def rebuild(values):
    return b"\1\0\0\0" + b"".join(
        struct.pack("<HHI", i, 1, len(value)) + value
        for i, value in sorted(values.items()))


def change(raw, state_changes=None, entry_changes=None):
    entry = record(raw[36:])
    if state_changes:
        after = record(entry[7])
        after.update(state_changes)
        entry[7] = rebuild(after)
    entry.update(entry_changes or {})
    encoded = rebuild(entry)
    return raw[:28] + struct.pack("<II", 1, len(encoded)) + encoded


def negative_matrix(history, export=False):
    ready = apply(history["transaction-ready"], None)
    ongoing = apply(history["transaction-enroll"], ready)
    decision = apply(history["transaction-decide"], ongoing)
    progress = apply(history["transaction-progress"], decision)
    cases = []
    for field, wrong in {
        1: n("q", 40), 2: n("h", 1), 5: n("Q", 2), 6: n("Q", 2),
        8: n("i", 101), 9: optional(111), 10: optional(211), 11: optional(1200),
        13: b"\0", 14: bytes([99]) * 16, 15: n("q", 201), 16: n("q", 1001),
    }.items():
        cases.append(("decision-preservation-" + str(field),
                      change(history["transaction-decide"], {field: wrong}), ongoing))
    for field, wrong in {3: n("Q", 1), 4: n("q", 40), 5: n("h", 1), 6: n("Q", 0)}.items():
        cases.append(("stale-predecessor-" + str(field),
                      change(history["transaction-decide"], entry_changes={field: wrong}), ongoing))
    for name, wrong in {
        "removed": n("I", 1) + n("I", len(partition(1))) + partition(1),
        "added": n("I", 3) + b"".join(n("I", len(partition(i))) + partition(i) for i in (1, 2, 3)),
        "duplicate": n("I", 2) + b"".join(n("I", len(partition(i))) + partition(i) for i in (1, 1)),
        "reordered": n("I", 2) + b"".join(n("I", len(partition(i))) + partition(i) for i in (2, 1)),
    }.items():
        cases.append(("membership-" + name,
                      change(history["transaction-decide"], {12: wrong}), ongoing))
    for field, wrong in {3: optional(41), 4: b"\1" + n("i", 0),
                         9: b"\0", 10: b"\2", 11: b"\1"}.items():
        cases.append(("null-status-" + str(field),
                      change(history["transaction-enroll"], {field: wrong}), ready))
    cases.extend([
        ("no-progress", change(history["transaction-progress"], {12: decision[12]}), decision),
        ("progress-regress", change(history["transaction-progress"], {5: n("Q", 5), 12: decision[12]},
                                    {3: n("Q", 4)}), progress),
        ("complete-unfinished", change(history["transaction-complete"], {5: n("Q", 4)}, {3: n("Q", 3)}), decision),
        ("timeout-too-early", history["transaction-timeout"][:20] + n("q", 209) + history["transaction-timeout"][28:], ongoing),
        ("retire-before-time", history["transaction-retire"][:20] + n("q", 1219) + history["transaction-retire"][28:],
         apply(history["transaction-complete"], progress)),
    ])
    damaged = members(progress[12])
    damaged[0][4] = n("q", 2)
    encoded = [rebuild(p) for p in damaged]
    changed_receipt = n("I", 2) + b"".join(n("I", len(p)) + p for p in encoded)
    cases.append(("completed-marker-immutable", change(history["transaction-progress"],
                 {5: n("Q", 5), 12: changed_receipt}, {3: n("Q", 4)}), progress))
    # Exhaustion legality is independent of the literal normal-epoch history.
    for old_epoch in (0, 32766, 32767):
        old = dict(ready)
        old[2] = n("h", old_epoch)
        validate_state(old)
        for pid, epoch, accepted in (
            (41, min(old_epoch + 1, 32767), old_epoch < 32767),
            (42, 0, old_epoch == 32767),
            (40, 0, False), (41, old_epoch, False),
        ):
            after = state(pid, 2, 0, 1, 1400, 11)
            after_fields = record(after)
            after_fields[2] = n("h", epoch)
            raw = transition(1, 11, 1400, (1, 41, 0), rebuild(after_fields))
            raw = change(raw, entry_changes={5: n("h", old_epoch)})
            if accepted:
                apply(raw, old)
            else:
                cases.append((f"epoch-{old_epoch}-{pid}-{epoch}", raw, old))
    # Exact-width signed limits must refuse, rather than wrap assigned times.
    cases.append(("retention-overflow", change(history["transaction-ready"],
                 {16: n("q", (1 << 63) - 1), 11: optional(-((1 << 63) - 100))}), None))
    cases.append(("revision-exhausted", change(history["transaction-decide"], {5: n("Q", 0)},
                 {3: n("Q", (1 << 64) - 1)}), dict(ongoing, **{}) | {5: n("Q", (1 << 64) - 1)}))
    for name, raw, old in cases:
        try:
            apply(raw, old)
        except AssertionError:
            pass
        else:
            raise AssertionError(name + " unexpectedly accepted")
    return cases if export else len(cases)


def verify(history):
    current = None
    for name in ("ready", "enroll", "decide", "progress", "complete"):
        current = apply(history["transaction-" + name], current)
    assert (number(current[1]), number(current[5]), number(current[6]), number(current[7])) == (41, 5, 1, 5)
    snapshot = history["transaction-final-snapshot"]
    key_length = number(snapshot[16:20])
    value_length = number(snapshot[20 + key_length:24 + key_length])
    assert record(snapshot[-value_length:]) == current
    assert apply(history["transaction-retire"], current) is None
    recreated = apply(history["transaction-ready-again"], None)
    assert number(recreated[1]) == 42
    ongoing = apply(history["transaction-enroll"], apply(history["transaction-ready"], None))
    assert number(apply(history["transaction-timeout"], ongoing)[7]) == 4
    for name in ("late-commit", "stale-commit"):
        try:
            apply(history["transaction-" + name], ongoing)
        except AssertionError:
            pass
        else:
            raise AssertionError(name + " unexpectedly accepted")
    return negative_matrix(history)


def native_transaction(raw):
    # Reuse repository CRC/header primitives, independently decode the actual
    # one-record native body here; no coordinator/Rust implementation imported.
    from storage_oracle import native_header
    header = native_header(raw)
    assert header["count"] == 1 and header["attributes"] == 0
    assert raw[43:57] == b"\xff" * 14
    cursor = 61

    def varint():
        nonlocal cursor
        result = 0
        for shift in range(0, 35, 7):
            byte = raw[cursor]
            cursor += 1
            result |= (byte & 127) << shift
            if byte < 128:
                return (result >> 1) ^ -(result & 1)
        raise AssertionError("varint overflow")

    length = varint()
    end = cursor + length
    assert end == len(raw) and raw[cursor] == 0
    cursor += 1
    assert varint() == 0 and varint() == 0
    key_length = varint()
    assert 0 <= key_length <= end - cursor
    key = raw[cursor:cursor + key_length]
    cursor += key_length
    value_length = varint()
    assert 0 <= value_length <= end - cursor
    value = raw[cursor:cursor + value_length]
    cursor += value_length
    assert varint() == 0 and cursor == end
    assert key[:4] == b"\1\0\5\0"
    identifier = key[8:]
    assert 0 < number(key[4:8]) == len(identifier) <= 32767
    identifier.decode("utf-8")
    assert header["base_timestamp"] == header["max_timestamp"] == number(value[20:28], True)
    entry = record(value[36:])
    assert entry[1] == n("I", len(identifier)) + identifier
    return header, identifier, value


def verify_disk(root):
    from storage_oracle import command as partition_command, crc32c, fields, frame_header, seal, segment
    directory = root / "topic-02020202020202020202020202020202-partition-0000000000"
    sources = list(directory.glob("segment-*.log"))
    assert len(sources) == 1, "this bounded crash matrix qualifies one retained genesis source"
    raw = sources[0].read_bytes()
    header = segment(raw[:160])
    assert header["generation"] == 1 and header["predecessor"] == 0 and header["base"] == 0
    position, ordinal, sequence, previous_end, frontier = 160, 0, 0, 160, 0
    epoch = header["epoch"]
    group, pending, states, history, seals = [], [], {}, {}, {}
    while position < len(raw):
        kind, length = frame_header(raw[position:position + 32])
        end = position + 32 + length
        frame = raw[position:end]
        assert len(frame) == 32 + length
        assert crc32c(frame[:24] + frame[28:]) == number(frame[24:28])
        assert number(frame[16:24]) == ordinal
        ordinal += 1
        if kind == 1:
            native, identifier, value = native_transaction(frame[32:])
            assert native["base"] == frontier
            frontier += 1
            pending.append((native["base"], identifier, value))
            group.append(frame)
        elif kind == 2:
            decoded = partition_command(frame[32:])
            assert decoded["kind"] == 1 and decoded["start"] == frontier and decoded["epoch"] >= epoch
            epoch = decoded["epoch"]
            group.append(frame)
        else:
            decoded = seal(frame[32:])
            assert (decoded["sequence"], decoded["previous_end"], decoded["end"]) == (sequence + 1, previous_end, end)
            assert decoded["count"] == len(group) and decoded["first_ordinal"] == ordinal - len(group) - 1
            assert decoded["previous_c"] == len(history) and decoded["next_c"] == frontier and decoded["epoch"] == epoch
            assert decoded["rolling_crc"] == crc32c(b"".join(group))
            for offset, identifier, value in pending:
                after = apply(value, states.get(identifier))
                if after is None:
                    del states[identifier]
                else:
                    states[identifier] = after
                history[offset] = dict(states)
            previous_end, sequence = end, decoded["sequence"]
            seals[(header["generation"], sequence, end)] = frontier
            group, pending = [], []
        assert len(group) <= 32
        position = end
    assert not group and position == len(raw)
    observed = (root / "transaction-recovered.txt").read_text().splitlines()
    assert observed[0] == f"V {len(history)}"
    expected = {identifier.hex(): rebuild(state)[4:].hex() for identifier, state in states.items()}
    actual = dict(line.split()[1:] for line in observed[1:])
    assert actual == expected
    checkpoints = list(directory.glob("checkpoint-*"))
    for checkpoint in checkpoints:
        data = checkpoint.read_bytes()
        assert data[:8] == b"KASCCKP1" and len(data) == 112 + number(data[96:104])
        assert struct.unpack_from("<HH", data, 8) == (1, 112)
        assert data[12:16] == bytes(4) and data[84:88] == bytes(4)
        assert number(data[80:84], True) == header["partition"]
        assert number(data[88:96]) > 0
        assert crc32c(data[:108]) == number(data[108:112])
        assert crc32c(data[112:]) == number(data[104:108])
        assert data[16:80] == raw[16:80], "exact persisted identity"
        payload = fields(data[112:], range(1, 8))
        assert [len(payload[i]) for i in (1, 2, 3, 7)] == [8, 8, 24, 8]
        anchor = struct.unpack("<QQQ", payload[3])
        checkpoint_c = number(payload[2], True)
        if anchor == (header["generation"], 0, 160):
            # Exactly the physical genesis prefix: no command or EpochStart has
            # committed there. Never treat an arbitrary absent seal as genesis.
            assert header["predecessor"] == header["base"] == header["predecessor_c"] == 0
            assert number(payload[1], True) == checkpoint_c == 0
            assert payload[4] == payload[5] == bytes(4)
            assert payload[6] == b"" and number(payload[7], True) == 0
            continue
        assert anchor in seals and seals[anchor] == checkpoint_c
        snapshot = payload[6]
        assert snapshot[:4] == b"\1\0\0\0"
        offset, count = struct.unpack_from("<qI", snapshot, 4)
        assert offset + 1 == number(payload[2], True)
        position, snapshot_states = 16, {}
        for _ in range(count):
            length = number(snapshot[position:position + 4]); position += 4
            key = snapshot[position:position + length]; position += length
            length = number(snapshot[position:position + 4]); position += 4
            state = record(snapshot[position:position + length]); position += length
            assert key[:4] == b"\1\0\5\0" and number(key[4:8]) == len(key) - 8
            validate_state(state)
            snapshot_states[key[8:]] = state
        assert position == len(snapshot) and snapshot_states == history[offset]
    print(f"physical native/frame/seal oracle: {len(history)} commands, {len(states)} identities, {len(checkpoints)} exact checkpoint(s); replay == recovered")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--write", action="store_true")
    parser.add_argument("--disk", type=pathlib.Path)
    parser.add_argument("--corpus", action="store_true")
    args = parser.parse_args()
    if args.disk:
        verify_disk(args.disk)
        return
    history = fixtures()
    if args.corpus:
        for name, raw, old in negative_matrix(history, export=True):
            print(name, raw.hex(), "-" if old is None else rebuild(old).hex(), sep="\t")
        return
    negative_count = None if args.write else verify(history)
    for name, raw in history.items():
        path = FIXTURES / (name + ".hex")
        if args.write:
            path.write_text(raw.hex() + "\n")
        else:
            assert bytes.fromhex(path.read_text()) == raw, name
    print("12 transaction fixtures generated" if args.write else
          f"12 transaction fixtures match; {negative_count} independent negative cases refused")


if __name__ == "__main__":
    main()
