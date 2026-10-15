"""Focused stream/lifecycle checks; these are not Kafka durability evidence."""
import importlib.util
import json
from types import SimpleNamespace
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

spec = importlib.util.spec_from_file_location('faults', Path(__file__).with_name('qualify_faults.py'))
faults = importlib.util.module_from_spec(spec)
spec.loader.exec_module(faults)


class ChildEvents(unittest.TestCase):
    def test_source_tampering_rejects_matching_artifact(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            artifact = root / 'artifact'; artifact.write_bytes(b'executable')
            source = root / 'source.rs'; source.write_bytes(b'original')
            receipt = root / 'receipt.json'
            receipt.write_text(json.dumps(dict(base='base', artifacts={str(artifact):faults.observer.sha(artifact.read_bytes())}, source_sha256={'source.rs':faults.observer.sha(source.read_bytes())})))
            args = SimpleNamespace(test_binary=str(artifact), artifact_receipt=receipt, artifact_source_root=root, output=root)
            faults.validate_receipt(args)
            source.write_bytes(b'changed')
            with self.assertRaisesRegex(AssertionError, 'source receipt mismatch'):
                faults.validate_receipt(args)

    def test_coalesced_events_survive_next_marker(self):
        with tempfile.TemporaryDirectory() as directory:
            process = subprocess.Popen(
                [sys.executable, '-c', "import sys;print('PRIMARY_LIMITS {}\\nKafka discovery ready\\nCHILD_EXIT 0',flush=True);sys.stdin.read()"],
                stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
            try:
                for expected in ('PRIMARY_LIMITS', 'Kafka discovery ready', 'CHILD_EXIT 0'):
                    self.assertIn(expected, faults.marker(process, expected, Path(directory)))
            finally:
                process.communicate(timeout=5)
            self.assertEqual(process.returncode, 0)

    def test_primary_restarts_child_and_clears_fault(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / 'cpu.max').write_text('100000 100000')
            (root / 'memory.max').write_text('805306368')
            (root / 'membership').write_text('0::/')
            (root / 'enospc').mkdir()
            child = root / 'child'
            child.write_text('#!' + sys.executable + "\nimport os,sys\nprint('FAULT ' + os.environ.get('KASCADA_READBACK_CHILD_FAULT','none'),flush=True)\nassert sys.stdin.readline() == 'stop\\n'\n")
            child.chmod(0o700)
            source = faults.SUPERVISOR.replace("'/sys/fs/cgroup'", repr(str(root))).replace("'/proc/self/cgroup'", repr(str(root / 'membership'))).replace("'/enospc/broker'", repr(str(root / 'enospc/broker'))).replace("'/testlib'", repr(str(child)))
            source = source.replace("['ldd', " + repr(str(child)) + "]", "['ldd', sys.executable]")
            process = subprocess.Popen([sys.executable, '-u', '-c', source],
                                       stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
            try:
                faults.marker(process, 'PRIMARY_LIMITS', root)
                faults.marker(process, 'FAULT none', root)
                for command, expected in ((b'restart enospc:0\n', 'FAULT enospc:0'), (b'restart\n', 'FAULT none')):
                    process.stdin.write(b'stop\n'); process.stdin.flush()
                    faults.marker(process, 'CHILD_EXIT 0', root)
                    process.stdin.write(command); process.stdin.flush()
                    faults.marker(process, expected, root)
                process.stdin.write(b'stop\n'); process.stdin.flush()
                faults.marker(process, 'CHILD_EXIT 0', root)
            finally:
                stdout, stderr = process.communicate(timeout=5)
            self.assertEqual(process.returncode, 0, stderr.decode())

    def test_nonzero_exit_never_becomes_success(self):
        with tempfile.TemporaryDirectory() as directory:
            process = subprocess.Popen([sys.executable, '-c', "print('CHILD_EXIT 7',flush=True);raise SystemExit(7)"],
                                       stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
            try:
                with self.assertRaises(AssertionError):
                    faults.marker(process, 'CHILD_EXIT 0', Path(directory), timeout=5)
            finally:
                process.communicate(timeout=5)

    def test_partial_marker_needs_complete_line(self):
        with tempfile.TemporaryDirectory() as directory:
            process = subprocess.Popen([sys.executable, '-c', "import sys,time;sys.stdout.write('WRITE_');sys.stdout.flush();time.sleep(.05);print('ERRNO Some(28)',flush=True);sys.stdin.read()"],
                                       stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
            try:
                self.assertEqual(faults.marker(process, 'WRITE_ERRNO', Path(directory)), 'WRITE_ERRNO Some(28)\n')
            finally:
                process.communicate(timeout=5)


if __name__ == '__main__':
    unittest.main()
