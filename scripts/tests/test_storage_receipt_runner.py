"""Negative checks for the independent receipt comparison, without broker mocks."""
import importlib.util
from pathlib import Path
import unittest

SPEC = importlib.util.spec_from_file_location("receipt_runner", Path(__file__).parents[1] / "storage-receipt-runner.py")
RUNNER = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(RUNNER)


class ReceiptComparison(unittest.TestCase):
    def setUp(self):
        self.receipt = dict(operation="append-0", base=0, last=2, content_sha256="abc", image_sha256=[1] * 32, source_generation=1, group_sequence=2)
        self.retained = {(0, 2): "abc"}
        self.images = {(1,2): "01" * 32}

    def test_missing_observation_is_unknown(self):
        RUNNER.compare_observations([], self.retained, self.retained, self.images)

    def test_missing_retained_receipt_fails(self):
        with self.assertRaisesRegex(AssertionError, "observed receipt content"):
            RUNNER.compare_observations([self.receipt], {}, {}, self.images)

    def test_corrupt_content_fails(self):
        bad = {(0, 2): "wrong"}
        with self.assertRaisesRegex(AssertionError, "observed receipt content"):
            RUNNER.compare_observations([self.receipt], bad, bad, self.images)

    def test_missing_canonical_readback_fails(self):
        with self.assertRaisesRegex(AssertionError, "canonical readback"):
            RUNNER.compare_observations([self.receipt], self.retained, {}, self.images)

    def test_corrupt_commit_image_fails(self):
        with self.assertRaisesRegex(AssertionError, "image hash"):
            RUNNER.compare_observations([self.receipt], self.retained, self.retained, {(1,2): "wrong"})

    def test_duplicate_operation_fails(self):
        with self.assertRaisesRegex(AssertionError, "duplicate ledger"):
            RUNNER.compare_observations([self.receipt] * 2, self.retained, self.retained, self.images)

    def test_corrupt_range_fails(self):
        receipt = dict(self.receipt, last=3)
        with self.assertRaisesRegex(AssertionError, "observed receipt content"):
            RUNNER.compare_observations([receipt], self.retained, self.retained, self.images)

    def test_missing_receipt_hash_fails(self):
        del self.receipt["content_sha256"]
        with self.assertRaises(KeyError):
            RUNNER.compare_observations([self.receipt], self.retained, self.retained, self.images)


class ConcurrentObservation(unittest.TestCase):
    def setUp(self):
        self.events = [dict(kind='owner', shard=0), dict(kind='owner', shard=1),
                       dict(kind='hot_pressure', shard=0, accepted=2, preaccept_refusals=39, attempts=41),
                       dict(kind='receipt', shard=1),
                       dict(kind='cold_progress', shard=1, hot_pending=True, committed=3, deadline_ms=5000),
                       dict(kind='timings', shard=1, queue_write_hold_sync_ns=[1, 2, 0, 3], group='unavailable-no-collector-hook'),
                       dict(kind='closing_stall', a=3, c=0, native_bytes=1, file_jobs=1),
                       dict(kind='receipt', shard=0), dict(kind='receipt', shard=0),
                       dict(kind='timings', shard=0, queue_write_hold_sync_ns=[1, 2, 10, 3], group='unavailable-no-collector-hook'),
                       dict(kind='joined', owners=2, volatile_count_bytes_zero=True), dict(kind='done')]

    def test_observed_boundaries_pass(self):
        RUNNER.validate_concurrent(self.events)

    def test_missing_owner_fails(self):
        with self.assertRaisesRegex(AssertionError, 'owner'):
            RUNNER.validate_concurrent(self.events[1:])

    def test_sequential_progress_fails(self):
        self.events[4]['hot_pending'] = False
        with self.assertRaisesRegex(AssertionError, 'cold'):
            RUNNER.validate_concurrent(self.events)

    def test_receipt_during_stall_fails(self):
        self.events.insert(4, self.events.pop(7))
        with self.assertRaisesRegex(AssertionError, 'acknowledged'):
            RUNNER.validate_concurrent(self.events)

    def test_missing_join_reconciliation_fails(self):
        self.events[-2]['volatile_count_bytes_zero'] = False
        with self.assertRaisesRegex(AssertionError, 'join'):
            RUNNER.validate_concurrent(self.events)

    def test_lost_hot_terminal_fails(self):
        del self.events[7]
        with self.assertRaisesRegex(AssertionError, 'terminal'):
            RUNNER.validate_concurrent(self.events)

    def test_fabricated_latency_fails(self):
        self.events[5]['queue_write_hold_sync_ns'] = [1, -1, 0, 3]
        with self.assertRaises(AssertionError):
            RUNNER.validate_concurrent(self.events)


class ReserveObservation(unittest.TestCase):
    def test_missing_exhaustion_fails(self):
        with self.assertRaisesRegex(AssertionError, 'exhaustion'):
            RUNNER.validate_reserve([], 'emergency')

    def test_missing_refund_fails(self):
        pressure = dict(kind='reserve_exhaustion', bytes=1, objects=1,
                        funded_mutation='unavailable-no-storage-consumer')
        with self.assertRaisesRegex(AssertionError, 'refund'):
            RUNNER.validate_reserve([pressure], 'emergency')

    def test_fictional_emergency_mutation_fails(self):
        pressure = dict(kind='reserve_exhaustion', bytes=1, objects=1,
                        funded_mutation='pretend-success')
        with self.assertRaises(AssertionError):
            RUNNER.validate_reserve([pressure], 'emergency')
