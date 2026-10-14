#!/usr/bin/env python3
"""Artifact bootstrap bookkeeping only; mocks are not client acceptance evidence."""
import hashlib
import io
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
import prepare_java


class PreparationTests(unittest.TestCase):
    def fixture(self, data=b"independent bootstrap input"):
        return (("org/example/client/1/client-1.jar", hashlib.sha256(data).hexdigest()),)

    def test_verified_cached_artifact_reused_without_network(self):
        data = b"independent bootstrap input"
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory)
            (output / "client-1.jar").write_bytes(data)
            with patch.object(prepare_java, "ARTIFACTS", self.fixture(data)), patch.object(prepare_java.urllib.request, "urlopen") as network:
                self.assertEqual(prepare_java.prepare(output), str(output / "client-1.jar"))
                network.assert_not_called()

    def test_corrupt_cached_artifact_refuses_without_network_or_replacement(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory)
            path = output / "client-1.jar"
            path.write_bytes(b"corrupt")
            with patch.object(prepare_java, "ARTIFACTS", self.fixture()), patch.object(prepare_java.urllib.request, "urlopen") as network:
                with self.assertRaisesRegex(ValueError, "hash mismatch"):
                    prepare_java.prepare(output)
                network.assert_not_called()
                self.assertEqual(path.read_bytes(), b"corrupt")

    def test_download_hash_refuses_before_publishing_cache_file(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory)
            with patch.object(prepare_java, "ARTIFACTS", self.fixture()), patch.object(prepare_java.urllib.request, "urlopen", return_value=io.BytesIO(b"wrong downloaded bytes")):
                with self.assertRaisesRegex(ValueError, "hash mismatch"):
                    prepare_java.prepare(output)
                self.assertFalse((output / "client-1.jar").exists())

    def test_oversized_cached_artifact_refuses_before_read(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory)
            path = output / "client-1.jar"
            with path.open("wb") as artifact:
                artifact.truncate(prepare_java.MAX_ARTIFACT_BYTES + 1)
            with patch.object(prepare_java, "ARTIFACTS", self.fixture()), patch.object(prepare_java.urllib.request, "urlopen") as network:
                with self.assertRaisesRegex(ValueError, "oversized"):
                    prepare_java.prepare(output)
                network.assert_not_called()


if __name__ == "__main__":
    unittest.main()
