"""Independent literal-oracle tests; no engine/durability qualification claim."""
import json
from pathlib import Path
import struct
import unittest
from publication_oracle import prepared, state_snapshot, creation_intent
from storage_oracle import Invalid, crc32c, number

FIXTURES = Path(__file__).resolve().parents[1]/'tests/fixtures/storage-v1'

def literal(name):
    return bytes.fromhex((FIXTURES/(name+'.hex')).read_text())

class PreparationTests(unittest.TestCase):
    def setUp(self):
        self.segment = literal('segment-header')
        self.checkpoint = literal('empty-checkpoint')
        self.state = literal('fresh-partition-state')
        self.expected = json.loads((FIXTURES/'preparing-intent.json').read_text())
    def check(self):
        return prepared(self.segment, self.checkpoint, self.state, self.expected)
    def test_exact_literals(self):
        self.assertEqual(self.check()['c'], 0)
    def test_exact_canonical_empty_widths(self):
        self.assertEqual((len(self.segment), len(self.checkpoint), len(self.state)),
                         (160, 224, 340))
        for key in ('segment', 'checkpoint', 'state'):
            with self.subTest(key=key):
                original = getattr(self, key)
                setattr(self, key, original + b'x')
                with self.assertRaisesRegex(Invalid, 'canonical empty file lengths'):
                    self.check()
                setattr(self, key, original)
    def test_expected_json_cannot_claim_to_be_durable_authority(self):
        self.expected['evidence_kind'] = 'durable-authority'
        with self.assertRaisesRegex(Invalid, 'expected evidence kind'):
            self.check()
    def test_independent_expected_identity(self):
        self.expected['identities'][0] = '05'*16
        with self.assertRaisesRegex(Invalid, 'identity'): self.check()
    def test_expected_operation_and_config(self):
        for key, value in [('operation', '06'*16), ('config_revision', 2)]:
            with self.subTest(key=key):
                old = self.expected[key]; self.expected[key] = value
                with self.assertRaisesRegex(Invalid, 'operation/config'): self.check()
                self.expected[key] = old
    def test_revision_and_epoch(self):
        for key in ['state_revision', 'checkpoint_revision', 'epoch']:
            with self.subTest(key=key):
                old = self.expected[key]; self.expected[key] += 1
                with self.assertRaises(Invalid): self.check()
                self.expected[key] = old
    def test_exact_initial_reservation_required(self):
        self.expected['generation_high_water'] = 1
        with self.assertRaisesRegex(Invalid, 'reserved generations'): self.check()
    def test_crc_valid_foreign_state_identity(self):
        raw = bytearray(self.state); raw[16:32] = bytes([5])*16
        struct.pack_into('<I', raw, 108, crc32c(raw[:108])); self.state = bytes(raw)
        with self.assertRaisesRegex(Invalid, 'identity'): self.check()
    def test_payload_damage_is_not_an_empty_default(self):
        raw = bytearray(self.state); raw[-1] ^= 1; self.state = bytes(raw)
        with self.assertRaisesRegex(Invalid, 'payload CRC'): self.check()
    def test_crc_valid_wrong_checkpoint_hash(self):
        raw = bytearray(self.state)
        ref = self.state.find(bytes.fromhex(self.check()['checkpoint_sha256']), 112)
        self.assertGreater(ref, 112); raw[ref] ^= 1
        struct.pack_into('<I', raw, 104, crc32c(raw[112:]))
        struct.pack_into('<I', raw, 108, crc32c(raw[:108])); self.state = bytes(raw)
        with self.assertRaisesRegex(Invalid, 'checkpoint reference'): self.check()
    def test_active_missing_file_is_not_empty(self):
        self.segment = b''
        with self.assertRaises(Invalid): self.check()
    def test_trailing_bytes_rejected(self):
        with self.assertRaises(Invalid): state_snapshot(self.state+b'x')

class CreationIntentTests(unittest.TestCase):
    def setUp(self):
        self.intent = literal('qualification-creation-intent')
        self.expected = json.loads((FIXTURES/'preparing-intent.json').read_text())
    def check(self, raw=None):
        return creation_intent(self.intent if raw is None else raw, self.expected)
    def changed(self, at, code, value):
        raw = bytearray(self.intent)
        struct.pack_into('<'+code, raw, at, value)
        struct.pack_into('<I', raw, 268, crc32c(raw[:268]))
        return bytes(raw)
    def test_complete_independent_literal_and_frozen_values(self):
        view = self.check()
        for key in ('root_device', 'root_inode', 'identities', 'partition', 'epoch',
                    'operation', 'catalog_revision', 'config_revision',
                    'state_revision', 'checkpoint_revision', 'segment_generation',
                    'checkpoint_generation', 'generation_high_water', 'broker_time',
                    'creation_broker_incarnation'):
            self.assertEqual(view[key], self.expected[key])
        self.assertEqual(number(self.intent, 268, 'I'), 0x5c57b712)
        self.assertEqual(view['intent_sha256'],
                         '07665d45ba7fa7fe4820f0efe50fdd2aea506d30ed2a82ed4198f3bc4d3bcc2b')
        self.assertIn('no issuance/sync proof', view['evidence'])
    def test_all_truncations_and_trailing_bytes_refused(self):
        for cut in range(272):
            with self.subTest(cut=cut), self.assertRaisesRegex(Invalid, 'intent width'):
                self.check(self.intent[:cut])
        with self.assertRaisesRegex(Invalid, 'intent width'):
            self.check(self.intent+b'x')
    def test_unknown_magic_version_length_and_reserved(self):
        raw = bytearray(self.intent); raw[0] ^= 1
        with self.assertRaisesRegex(Invalid, 'intent magic'): self.check(raw)
        for at, code, value in ((8, 'H', 2), (10, 'H', 271), (12, 'I', 1),
                                (256, 'I', 1), (264, 'I', 1)):
            with self.subTest(at=at), self.assertRaises(Invalid):
                self.check(self.changed(at, code, value))
    def test_crc_damage_is_refused(self):
        raw = bytearray(self.intent); raw[32] ^= 1
        with self.assertRaisesRegex(Invalid, 'intent CRC'): self.check(raw)
        raw = bytearray(self.intent); raw[268] ^= 1
        with self.assertRaisesRegex(Invalid, 'intent CRC'): self.check(raw)
    def test_each_identity_operation_and_root_is_bound_to_expectations(self):
        for at in (32, 48, 64, 80, 104):
            raw = bytearray(self.intent); raw[at:at+16] = bytes([9])*16
            struct.pack_into('<I', raw, 268, crc32c(raw[:268]))
            with self.subTest(at=at), self.assertRaisesRegex(Invalid, 'intent expected'):
                self.check(raw)
        for at in (16, 24):
            with self.subTest(at=at), self.assertRaisesRegex(Invalid, 'intent expected root'):
                self.check(self.changed(at, 'Q', 33))
    def test_zero_identity_or_operation_refused_even_with_repaired_crc(self):
        for at in (32, 48, 64, 80, 104):
            raw = bytearray(self.intent); raw[at:at+16] = bytes(16)
            struct.pack_into('<I', raw, 268, crc32c(raw[:268]))
            with self.subTest(at=at), self.assertRaisesRegex(Invalid, 'zero identity/operation'):
                self.check(raw)
    def test_scalar_expectations_are_not_inferred_from_candidate(self):
        for at, code in ((96, 'i'), (100, 'i'), (120, 'Q'), (128, 'Q'),
                         (136, 'Q'), (144, 'Q'), (176, 'q'), (184, 'Q')):
            value = number(self.intent, at, code)+1
            with self.subTest(at=at), self.assertRaisesRegex(Invalid, 'intent expected'):
                self.check(self.changed(at, code, value))
    def test_invalid_epoch_revisions_and_creation_incarnation_refused(self):
        for at, code, value in ((96, 'i', -1), (100, 'i', -1),
                                (120, 'Q', 0), (128, 'Q', 0), (136, 'Q', 0),
                                (144, 'Q', 0), (184, 'Q', 0)):
            with self.subTest(at=at), self.assertRaises(Invalid):
                self.check(self.changed(at, code, value))
    def test_negative_creation_broker_time_is_invalid_even_when_expected_matches(self):
        self.expected['broker_time'] = -1
        with self.assertRaisesRegex(Invalid, 'intent broker time'):
            self.check(self.changed(176, 'q', -1))
    def test_initial_burned_generations_and_exact_empty_anchors(self):
        for at in (152, 160, 168, 192, 200, 208, 216, 224, 232, 240, 248):
            value = number(self.intent, at, 'Q')+1
            with self.subTest(at=at), self.assertRaises(Invalid):
                self.check(self.changed(at, 'Q', value))
    def test_fresh_runtime_does_not_rewrite_original_creation_values(self):
        self.expected.update(current_broker_incarnation=2, assignment_generation=3,
                             current_owner_shard=1, current_epoch=8)
        view = self.check()
        self.assertEqual(view['creation_broker_incarnation'], 1)
        self.assertEqual(view['epoch'], 7)
    def test_qualification_bytes_do_not_accept_a_production_expectation_scope(self):
        self.expected['scope'] = 'production-catalog'
        with self.assertRaisesRegex(Invalid, 'intent expectation scope'):
            self.check()
    def test_prepared_bytes_check_intent_separately_from_json_expectations(self):
        result = prepared(literal('segment-header'), literal('empty-checkpoint'),
                          literal('fresh-partition-state'), self.expected, self.intent)
        self.assertEqual(result['intent_sha256'], self.check()['intent_sha256'])
        self.assertEqual(result['authority_evidence'], 'qualification intent bytes only')
        self.expected['root_inode'] += 1
        with self.assertRaisesRegex(Invalid, 'intent expected root_inode'):
            prepared(literal('segment-header'), literal('empty-checkpoint'),
                     literal('fresh-partition-state'), self.expected, self.intent)

if __name__ == '__main__': unittest.main()
