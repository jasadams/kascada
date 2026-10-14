"""Finite observer bookkeeping evidence only; synthetic captures prove no Kafka behavior."""
import importlib.util
import json
from pathlib import Path
import struct
import tempfile
import threading
import unittest

spec = importlib.util.spec_from_file_location("produce_observer", Path(__file__).with_name("run.py"))
observer = importlib.util.module_from_spec(spec)
spec.loader.exec_module(observer)


def capture(partition, error=0, magic=2, attributes=0):
    native = bytearray(61)
    native[16] = magic
    struct.pack_into(">h", native, 21, attributes)
    struct.pack_into(">i", native, 23, 2)
    native.extend(b"synthetic observer-only bytes")
    return dict(topic="produce-events", partition=partition, native=bytes(native), error=error, base=partition * 3)


def callbacks(partition):
    return [dict(partition=partition, offset=partition * 3 + record, record=record) for record in range(3)]


class ObserverBookkeeping(unittest.TestCase):
    def collect(self, captures, observed, codec="none"):
        self.qualification_errors = []
        with tempfile.TemporaryDirectory() as temporary:
            output = Path(temporary)
            ledger, sources = [], {}
            self.qualification_errors = observer.record_observations(output, "case", "fixture", codec, "all", captures, observed, ledger, sources)
            def rows(name):
                path = output / name
                return [json.loads(line) for line in path.read_text().splitlines()] if path.exists() else []
            persisted = rows("receipts.jsonl")
            self.assertEqual(ledger, persisted)
            return persisted, rows("unknown.jsonl")

    def test_explicit_finite_frame_caps_refuse_without_consuming_another_slot(self):
        for cap in (256, 512):
            proxy=object.__new__(observer.Proxy)
            proxy.lock=threading.Lock();proxy.frames=0;proxy.max_frames=cap
            for _ in range(cap):proxy.count_frame()
            with self.assertRaisesRegex(ValueError,"capture request bound"):proxy.count_frame()
            self.assertEqual(proxy.frames,cap)

    def test_multiple_batches_bind_callbacks_to_each_exact_wire_range(self):
        first, second = capture(0), capture(0)
        second["base"] = 3
        observed = callbacks(0) + [dict(partition=0, offset=3+i, record=i) for i in range(3)]
        receipts, unknown = self.collect([first, second, capture(1)], observed + callbacks(1))
        self.assertEqual([(r["partition"], r["base"], r["last"]) for r in receipts], [(0, 0, 2), (0, 3, 5), (1, 3, 5)])
        self.assertEqual(len({r["operation"] for r in receipts}), 3)
        self.assertEqual(self.qualification_errors, [])
        self.assertEqual(unknown, [])

    def test_multiple_batches_preserve_success_beside_missing_callbacks(self):
        first, second = capture(0), capture(0)
        second["base"] = 3
        receipts, unknown = self.collect([first, second, capture(1)], callbacks(0) + callbacks(1))
        self.assertEqual([(r["partition"], r["base"]) for r in receipts], [(0, 0), (1, 3)])
        self.assertEqual(len(unknown), 1)
        self.assertEqual(len(self.qualification_errors), 1)

    def test_complete_successes_persist_assigned_ranges_and_payload_hashes(self):
        receipts, unknown = self.collect([capture(0), capture(1)], callbacks(0) + callbacks(1))
        self.assertEqual([(r["partition"], r["base"], r["last"]) for r in receipts], [(0, 0, 2), (1, 3, 5)])
        self.assertTrue(all(r["content_sha256"] == observer.sha(capture(0)["native"][61:]) for r in receipts))
        self.assertEqual(unknown, [])
        self.assertEqual(self.qualification_errors, [])

    def test_success_survives_other_missing_capture_and_failed_client_exit(self):
        receipts, unknown = self.collect([capture(0)], callbacks(0))
        self.assertEqual([r["partition"] for r in receipts], [0])
        self.assertEqual([r["partition"] for r in unknown], [1])
        # Whole-client/cardinality failure is checked after the helper; it cannot
        # delete the already flushed/fsynced success on partition0.

    def test_callback_without_capture_is_unknown(self):
        receipts, unknown = self.collect([], callbacks(0))
        self.assertEqual(receipts, [])
        self.assertEqual(unknown[0]["observed_callback_offsets"], [0, 1, 2])
        self.assertIsNone(unknown[0]["source_sha256"])

    def test_lost_reply_or_missing_callbacks_never_upgrades_wire_success(self):
        receipts, unknown = self.collect([capture(0), capture(1)], [])
        self.assertEqual(receipts, [])
        self.assertEqual(len(unknown), 2)

    def test_partial_callbacks_do_not_claim_entire_batch_or_hide_other_success(self):
        receipts, unknown = self.collect([capture(0), capture(1)], callbacks(0)[:2] + callbacks(1))
        self.assertEqual([r["partition"] for r in receipts], [1])
        self.assertEqual(unknown[0]["observed_callback_offsets"], [0, 1])

    def test_failed_wire_response_cannot_become_success_from_callbacks(self):
        receipts, unknown = self.collect([capture(0, error=89), capture(1)], callbacks(0) + callbacks(1))
        self.assertEqual([r["partition"] for r in receipts], [1])
        self.assertEqual(unknown[0]["wire_error"], 89)

    def test_duplicate_callbacks_do_not_hide_independent_partition_success(self):
        receipts, unknown = self.collect([capture(0), capture(1)], callbacks(0) + callbacks(0)[:1] + callbacks(1))
        self.assertEqual([r["partition"] for r in receipts], [1])
        self.assertEqual(unknown[0]["partition"], 0)

    def test_requested_lz4_captured_none_preserves_ack_and_fails_qualification(self):
        receipts, unknown = self.collect([capture(0), capture(1, attributes=3)], callbacks(0) + callbacks(1), codec="lz4")
        self.assertEqual([r["codec"] for r in receipts], ["none", "lz4"])
        self.assertEqual([r["requested_codec"] for r in receipts], ["lz4", "lz4"])
        self.assertEqual(len(self.qualification_errors), 1)
        self.assertEqual(unknown, [])

    def test_unsupported_magic_keeps_wire_ack_but_never_native_qualification(self):
        receipts, unknown = self.collect([capture(0, magic=1)], callbacks(0))
        self.assertEqual(receipts[0]["magic"], 1)
        self.assertEqual(receipts[0]["codec"], "unknown")
        self.assertEqual(receipts[0]["content_hash_scope"], "complete-wire-source")
        self.assertEqual(receipts[0]["content_sha256"], observer.sha(capture(0, magic=1)["native"]))
        self.assertTrue(self.qualification_errors)
        self.assertEqual([row["partition"] for row in unknown], [1])

    def test_unsupported_magic2_compression_records_actual_codec_and_fails(self):
        receipts, unknown = self.collect([capture(0, attributes=1)], callbacks(0))
        self.assertEqual(receipts[0]["codec"], "gzip")
        self.assertEqual(receipts[0]["magic"], 2)
        self.assertTrue(self.qualification_errors)
        self.assertEqual([row["partition"] for row in unknown], [1])

    def test_valid_cardinality_wrong_wire_ranges_cannot_pass_qualification(self):
        for bad_partitions in ((0,), (0, 1)):
            with self.subTest(bad_partitions=bad_partitions):
                captures = [capture(0), capture(1)]
                for partition in bad_partitions:
                    captures[partition]["base"] = 100 + partition * 3
                observed = callbacks(0) + callbacks(1)
                # Existing whole-case cardinalities and successful exit can all
                # hold while the successful wire offsets disagree with callbacks.
                self.assertEqual(len(captures), 2)
                self.assertEqual(len(observed), 6)
                receipts, unknown = self.collect(captures, observed)
                self.assertEqual([row["partition"] for row in receipts],
                                 [partition for partition in (0, 1) if partition not in bad_partitions])
                self.assertEqual([row["partition"] for row in unknown], list(bad_partitions))
                self.assertEqual(len(self.qualification_errors), len(bad_partitions))
                with self.assertRaises(AssertionError):
                    # Same fail-closed qualification gate as main, after the
                    # independent proven receipts are durably persisted.
                    assert not self.qualification_errors, self.qualification_errors


if __name__ == "__main__":
    unittest.main()
