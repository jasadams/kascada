#!/usr/bin/env python3
"""Independent empty-preparation oracle; no production codec or filesystem writes.

Reopen checks prove exact reachable bytes and identities. They cannot prove the
producer's syscall ordering, durable authority issuance or physical power loss.
The expected JSON contains independent qualification expectations, not a durable
grant or an authority issuer. Persisted intent bytes are checked separately;
filenames and prepared storage never supply authority. Production catalog is L3.
"""
import argparse
import hashlib
import json
from pathlib import Path
from storage_oracle import (MAX_PAYLOAD, crc32c,
                            fields, ids, number, partition_state_payload,
                            require, segment)


def creation_intent(raw, expected):
    """Decode the fixed test-only intent; byte validity does not prove issuance.

    Expected root/identities are recorded independently before issuer mutation.
    Local owner/assignment are deliberately reconstructed rather than persisted.
    Creation broker incarnation/epoch remain the original immutable intent values.
    """
    require(expected['evidence_kind'] == 'expectation-only', 'expected evidence kind')
    require(expected['scope'] == 'qualification-preparing-intent', 'intent expectation scope')
    require(len(raw) == 272, 'qualification intent width')
    require(raw[:8] == b'KASCQCI1', 'qualification intent magic')
    require(number(raw, 8, 'H') == 1 and number(raw, 10, 'H') == 272,
            'qualification intent version/length')
    require(raw[12:16] == bytes(4) and raw[256:268] == bytes(12),
            'qualification intent reserved')
    require(crc32c(raw[:268]) == number(raw, 268, 'I'), 'qualification intent CRC')
    identities = [raw[start:start+16].hex() for start in (32, 48, 64, 80)]
    operation = raw[104:120].hex()
    require(all(value != '00'*16 for value in identities) and
            operation != '00'*16, 'qualification intent zero identity/operation')
    view = {
        'root_device': number(raw, 16, 'Q'),
        'root_inode': number(raw, 24, 'Q'),
        'identities': identities,
        'partition': number(raw, 96, 'i'),
        'epoch': number(raw, 100, 'i'),
        'operation': operation,
        'catalog_revision': number(raw, 120, 'Q'),
        'config_revision': number(raw, 128, 'Q'),
        'state_revision': number(raw, 136, 'Q'),
        'checkpoint_revision': number(raw, 144, 'Q'),
        'segment_generation': number(raw, 152, 'Q'),
        'checkpoint_generation': number(raw, 160, 'Q'),
        'generation_high_water': number(raw, 168, 'Q'),
        'broker_time': number(raw, 176, 'q'),
        'creation_broker_incarnation': number(raw, 184, 'Q'),
    }
    require(view['partition'] >= 0 and view['epoch'] >= 0,
            'qualification intent partition/epoch')
    require(view['broker_time'] >= 0, 'qualification intent broker time')
    require(all(view[key] > 0 for key in
                ('catalog_revision', 'config_revision', 'state_revision',
                 'checkpoint_revision', 'creation_broker_incarnation')),
            'qualification intent revision/incarnation')
    require((view['segment_generation'], view['checkpoint_generation'],
             view['generation_high_water']) == (1, 2, 2),
            'qualification intent burned generations')
    require(all(number(raw, at, 'q' if at in (192, 208, 216, 224) else 'Q') == 0
                for at in (192, 200, 208, 216, 224, 240)) and
            number(raw, 232, 'Q') == 1 and number(raw, 248, 'Q') == 160,
            'qualification intent empty anchors')
    for key, value in view.items():
        require(value == expected[key], 'qualification intent expected '+key)
    return dict(view, intent_sha256=hashlib.sha256(raw).hexdigest(),
                evidence='decoded qualification intent bytes; no issuance/sync proof')


def state_snapshot(raw):
    require(112 <= len(raw) <= MAX_PAYLOAD + 112, 'state file bound')
    require(raw[:8] == b'KASCSTA1', 'state magic')
    require(number(raw, 8, 'H') == 1 and number(raw, 10, 'H') == 112,
            'state version/length')
    require(raw[12:16] == bytes(4) and raw[84:88] == bytes(4), 'state reserved')
    require(crc32c(raw[:108]) == number(raw, 108, 'I'), 'state header CRC')
    require(number(raw, 96, 'Q') == len(raw)-112, 'state payload length')
    require(crc32c(raw[112:]) == number(raw, 104, 'I'), 'state payload CRC')
    require(number(raw, 80, 'i') >= 0 and number(raw, 88, 'Q') > 0,
            'state identity/revision')
    return {'identities': ids(raw), 'partition': number(raw, 80, 'i'),
            'revision': number(raw, 88, 'Q'),
            'state': partition_state_payload(raw[112:])}


def prepared(segment_raw, checkpoint_raw, state_raw, expected, intent_raw=None):
    """Exact fresh g1/g2 only. Nonempty recovery/roll is explicitly outside scope."""
    from storage_oracle import snapshot
    require(expected['scope'] == 'qualification-preparing-intent', 'grant scope')
    require(expected['evidence_kind'] == 'expectation-only', 'expected evidence kind')
    intent = creation_intent(intent_raw, expected) if intent_raw is not None else None
    require(len(segment_raw) == 160 and len(checkpoint_raw) == 224 and
            len(state_raw) == 340, 'canonical empty file lengths')
    require(expected['segment_generation'] == 1 and
            expected['checkpoint_generation'] == 2 and
            expected['generation_high_water'] == 2, 'initial reserved generations')
    s, c, p = segment(segment_raw), snapshot(checkpoint_raw), state_snapshot(state_raw)
    for view in (s, c, p):
        require(view['identities'] == expected['identities'] and
                view['partition'] == expected['partition'], 'grant identity mismatch')
    require(s['generation'] == 1 and s['base'] == s['predecessor'] ==
            s['predecessor_c'] == 0 and s['epoch'] == expected['epoch'], 'empty segment')
    cp = c['checkpoint']
    require(cp['l'] == cp['c'] == cp['sequence'] == 0 and cp['source'] == 1 and
            cp['position'] == 160 and cp['epochs'] == cp['producers'] == [] and
            cp['coordinator'] is None and cp['time'] == expected['broker_time'],
            'empty checkpoint')
    require(c['revision'] == expected['checkpoint_revision'] and
            p['revision'] == expected['state_revision'], 'grant revision mismatch')
    ps = p['state']
    require(ps['high_water'] == 2 and ps['l'] == 0 and ps['active'] == 1 and
            len(ps['inventory']) == 1 and ps['inventory'][0] ==
            {'generation': 1, 'base': 0, 'status': 2, 'terminal_c': -1,
             'end': 0, 'sequence': 0}, 'fresh inventory')
    require(ps['checkpoint_generation'] == 2 and ps['checkpoint_c'] ==
            ps['checkpoint_sequence'] == 0 and ps['checkpoint_position'] == 160 and
            ps['checkpoint_sha256'] == hashlib.sha256(checkpoint_raw).hexdigest(),
            'exact checkpoint reference')
    f = fields(state_raw[112:], range(1, 9))
    require(f[6].hex() == expected['operation'] and
            number(f[7], 0, 'Q') == expected['config_revision'], 'grant operation/config')
    return {'identity': expected['identities'], 'partition': expected['partition'],
            'segment_sha256': hashlib.sha256(segment_raw).hexdigest(),
            'checkpoint_sha256': hashlib.sha256(checkpoint_raw).hexdigest(),
            'state_sha256': hashlib.sha256(state_raw).hexdigest(), 'c': 0,
            'scope': 'exact empty bytes; no syscall/power-loss proof',
            'intent_sha256': intent['intent_sha256'] if intent is not None else None,
            'authority_evidence': 'qualification intent bytes only' if intent is not None
                                  else 'expectations only; no authority bytes checked'}


def read_bounded(path, maximum=MAX_PAYLOAD+112):
    require(path.stat().st_size <= maximum, 'file read bound')
    with path.open('rb') as source:
        raw = source.read(maximum+1)
    require(len(raw) <= maximum, 'file grew beyond read bound')
    return raw


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ('segment', 'checkpoint', 'state', 'expected'):
        parser.add_argument('--'+name, type=Path, required=True)
    parser.add_argument('--intent', type=Path,
                        help='persisted 272-byte qualification intent; not JSON expectations')
    args = parser.parse_args()
    expected = json.loads(read_bounded(args.expected))
    result = prepared(read_bounded(args.segment), read_bounded(args.checkpoint),
                      read_bounded(args.state), expected,
                      read_bounded(args.intent, 272) if args.intent else None)
    print(json.dumps(result, sort_keys=True))


if __name__ == '__main__':
    main()
