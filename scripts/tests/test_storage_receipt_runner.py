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
