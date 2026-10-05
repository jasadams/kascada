"""Independent codec/publication tests; no durability or authority issuer claim."""
import copy
import hashlib
import json
from pathlib import Path
import struct
import subprocess
import sys
import tempfile
import unittest
from checkpoint_oracle import committed_snapshot, checkpoint_publication, verify_source
from generate_checkpoint_fixtures import checkpoint, full
from storage_oracle import Invalid, crc32c, fields, producer_reduce, snapshot
from test_native_storage_oracle import references, literal as storage_literal, group, epoch_command

FIXTURES = Path(__file__).resolve().parents[1]/'tests/fixtures/kas-17'


def literal(name):
    return bytes.fromhex((FIXTURES/(name+'.hex')).read_text())


def changed_field(raw, key, data):
    values = fields(raw[112:], range(1, 9) if raw[:8] == b'KASCSTA1' else range(1, 8))
    values[key] = data
    payload = b''.join(struct.pack('<HHI', i, 1, len(value))+value for i, value in values.items())
    return full(raw[:8], payload, struct.unpack_from('<Q', raw, 88)[0])


def changed_scalar(raw, field, code, value):
    return changed_field(raw, field, struct.pack('<'+code, value))


class CheckpointTests(unittest.TestCase):
    def setUp(self):
        self.expected = json.loads((FIXTURES/'checkpoint-expectation.json').read_text())
        self.cp = literal('checkpoint-five-modular')
        self.old_cp = literal('old-checkpoint')
        self.old = literal('old-state')
        self.burn = literal('burn-state')
        self.final = literal('referencing-state')

    def check(self):
        return checkpoint_publication(self.old, self.burn, self.old_cp,
                                      self.cp, self.final, self.expected)

    def test_literal_hashes_and_three_stage_chain(self):
        hashes = json.loads((FIXTURES/'literal-sha256.json').read_text())
        for name, digest in hashes.items():
            self.assertEqual(hashlib.sha256(literal(name[:-4])).hexdigest(), digest)
        result = self.check()
        self.assertEqual((result['generation'], result['captured_c'], result['current_c']), (3, 14, 17))
        self.assertEqual((result['retained_checkpoint'], result['retained_source']), (2, 1))
        self.assertIn('no syscall-order', result['evidence'])

    def test_complete_five_modular_ranges_are_preserved(self):
        cp = committed_snapshot(self.cp, self.expected)['checkpoint']
        row = cp['producers'][0]
        self.assertEqual(len(row['retries']), 5)
        self.assertEqual((row['retries'][0]['first_sequence'], row['retries'][0]['last_sequence']),
                         (2147483646, 0))
        self.assertEqual((row['next_sequence'], row['time'], row['activity']), (12, 105, 5))
        state = None
        for index, retry in enumerate(row['retries']):
            result = producer_reduce(state, dict(producer=42, producer_epoch=2,
                                     first_sequence=retry['first_sequence'],
                                     count=retry['last_offset']-retry['base_offset']+1,
                                     base=retry['base_offset'], max_timestamp=retry['max_timestamp']),
                                     101+index)
            state = result['state']
        self.assertEqual(state['retries'], row['retries'])
        self.assertEqual((state['next_sequence'], state['activity'], state['time']), (12, 5, 105))

    def test_omitted_old_retry_or_activity_is_not_last_batch_snapshot(self):
        for label, mutate in [('old retry', lambda x:x['checkpoint']['producers'][0]['retries'].pop(0)),
                              ('activity', lambda x:x['checkpoint']['producers'][0].update(activity=4)),
                              ('speculative time', lambda x:x['checkpoint'].update(time=999)),
                              ('speculative C', lambda x:x['checkpoint'].update(c=17))]:
            expected = copy.deepcopy(self.expected); mutate(expected)
            with self.subTest(label=label), self.assertRaises(Invalid):
                committed_snapshot(self.cp, expected)

    def test_expiry_snapshot_removes_row_but_retains_committed_time_and_epochs(self):
        raw = literal('checkpoint-expired')
        expected = copy.deepcopy(self.expected)
        expected['checkpoint'].update(sequence=7, position=4208, time=205, producers=[])
        view = committed_snapshot(raw, expected)['checkpoint']
        self.assertEqual(view['producers'], [])
        self.assertEqual((view['c'], view['time'], view['epochs']), (14, 205, [[7, 0], [9, 6]]))
        with self.assertRaises(Invalid): committed_snapshot(raw, self.expected)

    def test_same_time_empty_log_epoch_projection_keeps_only_latest_boundary(self):
        # Codec-only synthetic epoch values; no higher EpochGrant is issued.
        for name, sequence, position, epoch in [('checkpoint-initial-epoch', 1, 320, 7),
                                               ('checkpoint-same-time-empty', 2, 480, 9)]:
            expected = copy.deepcopy(self.expected)
            expected['checkpoint'].update(c=0, sequence=sequence, position=position,
                                          time=0, producers=[], epochs=[[epoch, 0]])
            self.assertEqual(committed_snapshot(literal(name), expected)['checkpoint']['c'], 0)
        raw = literal('checkpoint-same-time-empty')
        duplicate = struct.pack('<Iiqiq', 2, 7, 0, 9, 0)
        with self.assertRaisesRegex(Invalid, 'epoch history order'):
            snapshot(changed_field(raw, 4, duplicate))

    def test_every_truncation_and_trailing_byte_refuses(self):
        for raw, checker in [(self.cp, snapshot), (self.old, lambda r:checkpoint_publication(
                r, self.burn, self.old_cp, self.cp, self.final, self.expected))]:
            for cut in range(len(raw)):
                with self.subTest(width=len(raw), cut=cut), self.assertRaises((Invalid, struct.error)):
                    checker(raw[:cut])
            with self.assertRaises(Invalid): checker(raw+b'x')

    def test_header_foreign_identity_partition_revision_with_repaired_crc(self):
        for at in (16, 32, 48, 64, 80, 88):
            raw = bytearray(self.cp); raw[at] ^= 1
            struct.pack_into('<I', raw, 108, crc32c(raw[:108]))
            with self.subTest(at=at), self.assertRaises(Invalid):
                committed_snapshot(raw, self.expected)

    def test_negative_time_and_future_producer_time_refuse(self):
        for time in (-1, 104):
            raw = changed_scalar(self.cp, 7, 'q', time)
            with self.subTest(time=time), self.assertRaises(Invalid):
                committed_snapshot(raw, self.expected)

    def test_crc_and_required_field_damage_refuse(self):
        for at in (104, 108, 120):
            raw = bytearray(self.cp); raw[at] ^= 1
            with self.subTest(at=at), self.assertRaises(Invalid): snapshot(raw)
        raw = bytearray(self.cp); struct.pack_into('<H', raw, 114, 0)
        struct.pack_into('<I', raw, 104, crc32c(raw[112:])); struct.pack_into('<I', raw, 108, crc32c(raw[:108]))
        with self.assertRaises(Invalid): snapshot(raw)

    def test_burn_cannot_alter_anchor_L_inventory_or_skip_generation(self):
        for key, code, value in [(1, 'Q', 4), (2, 'q', 1), (3, 'Q', 3)]:
            original = self.burn
            self.burn = changed_scalar(original, key, code, value)
            with self.subTest(key=key), self.assertRaises(Invalid): self.check()
            self.burn = original
        original = self.burn
        ref = fields(self.final[112:], range(1, 9))[5]
        self.burn = changed_field(original, 5, ref)
        with self.assertRaisesRegex(Invalid, 'burn must preserve'): self.check()
        self.burn = original
        inventory = bytearray(fields(original[112:], range(1, 9))[4]); inventory[12] = 1
        self.burn = changed_field(original, 4, bytes(inventory))
        with self.assertRaises(Invalid): self.check()

    def test_final_hash_source_frontier_and_inventory_are_exact(self):
        ref = fields(self.final[112:], range(1, 9))[5]
        for at in (0, 8, 16, 24, 32, 63):
            changed = bytearray(ref); changed[at] ^= 1
            original = self.final; self.final = changed_field(original, 5, changed)
            with self.subTest(at=at), self.assertRaises(Invalid): self.check()
            self.final = original
        self.expected['current_c'] = 13
        with self.assertRaisesRegex(Invalid, 'roll back C'): self.check()

    def test_revisions_operation_config_roll_and_expectations_cannot_issue_authority(self):
        for name in ('burn', 'final'):
            raw = getattr(self, name)
            for key, value in [(6, bytes([8])*16), (7, struct.pack('<Q', 2)),
                               (8, bytes([6])*16+struct.pack('<QQqq', 1, 3, 14, 14))]:
                setattr(self, name, changed_field(raw, key, value))
                with self.subTest(name=name, key=key), self.assertRaises(Invalid): self.check()
                setattr(self, name, raw)
        self.expected['evidence_kind'] = 'durable-authority'
        with self.assertRaisesRegex(Invalid, 'expected evidence kind'): self.check()

    def test_real_source_prefix_replay_matches_all_committed_projection(self):
        journal = storage_literal('native-activity-java-none')
        row = dict(pid=42, epoch=2, next_sequence=1, time=100, activity=1,
                   retries=[dict(first_sequence=2147483646, last_sequence=0, base_offset=0,
                                 last_offset=2, max_timestamp=1010)])
        raw = checkpoint(3, 1, len(journal), [(7, 0)], [row], 100)
        self.assertEqual(verify_source(raw, journal, references())['c'], 3)
        # A later sealed epoch group cannot change the snapshot prefix.
        later = group(journal, [(2, epoch_command(9, 3))], previous_c=3, next_c=3,
                      epoch=9, sequence=2, first=4, previous_end=len(journal))
        self.assertEqual(verify_source(raw, later, references())['sequence'], 1)
        for key, data in [(3, struct.pack('<QQQ', 2, 1, len(journal))),
                          (7, struct.pack('<q', 101)), (5, struct.pack('<I', 0)),
                          (4, struct.pack('<Iiq', 1, 8, 0))]:
            with self.subTest(key=key), self.assertRaises(Invalid):
                verify_source(changed_field(raw, key, data), journal, references())
        damaged = bytearray(journal); damaged[-20] ^= 1
        with self.assertRaises(Invalid): verify_source(raw, damaged, references())

    def test_expiry_projection_from_real_sealed_command_preserves_watermark(self):
        journal = storage_literal('native-activity-java-none')
        expire = struct.pack('<HHqhHqQq', 2, 1, 42, 2, 0, 2, 1, 200)
        expired = group(journal, [(2, expire)], previous_c=3, next_c=3,
                        epoch=7, sequence=2, first=4, previous_end=len(journal))
        raw = checkpoint(3, 2, len(expired), [(7, 0)], [], 200)
        self.assertEqual(verify_source(raw, expired, references())['sequence'], 2)
        # Removing the row alone cannot forget the broker clock watermark.
        with self.assertRaisesRegex(Invalid, 'complete replay projection'):
            verify_source(changed_scalar(raw, 7, 'q', 100), expired, references())
        invalid_expire = struct.pack('<HHqhHqQq', 2, 1, 42, 2, 0, 2, 2, 200)
        damaged = group(journal, [(2, invalid_expire)], previous_c=3, next_c=3,
                        epoch=7, sequence=2, first=4, previous_end=len(journal))
        with self.assertRaisesRegex(Invalid, 'expiry expected'):
            verify_source(raw, damaged, references())

    def test_actual_epoch_only_source_has_empty_log_and_real_epoch_projection(self):
        journal = storage_literal('epoch-sealed-segment')
        raw = checkpoint(0, 1, len(journal), [(7, 0)], [], 0)
        self.assertEqual(verify_source(raw, journal, references())['c'], 0)
        empty = changed_field(raw, 4, struct.pack('<I', 0))
        with self.assertRaisesRegex(Invalid, 'complete replay projection'):
            verify_source(empty, journal, references())

    def test_cli_reopens_all_stage_files_and_reports_exact_references(self):
        with tempfile.TemporaryDirectory(prefix='kascada-checkpoint-oracle-') as path:
            path = Path(path)
            arguments = []
            for flag, raw in [('old-state', self.old), ('burn-state', self.burn),
                              ('old-checkpoint', self.old_cp), ('checkpoint', self.cp),
                              ('state', self.final)]:
                target = path/flag; target.write_bytes(raw)
                arguments += ['--'+flag, str(target)]
            target = path/'expected'; target.write_text(json.dumps(self.expected))
            result = subprocess.run([sys.executable, str(FIXTURES.parents[2]/'tools/checkpoint_oracle.py'),
                                     *arguments, '--expected', str(target)], check=True,
                                    capture_output=True, text=True, timeout=10)
            self.assertEqual(json.loads(result.stdout)['checkpoint_sha256'],
                             hashlib.sha256(self.cp).hexdigest())

    def test_checkpoint_request_cannot_replace_catalog_lifecycle_operation(self):
        self.burn = changed_field(self.burn, 6, bytes([6])*16)
        self.final = changed_field(self.final, 6, bytes([6])*16)
        self.expected['lifecycle_operation'] = '06'*16
        with self.assertRaisesRegex(Invalid, 'catalog lifecycle operation'):
            self.check()


if __name__ == '__main__': unittest.main()
