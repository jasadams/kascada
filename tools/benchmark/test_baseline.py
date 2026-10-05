import subprocess
import sys
import unittest
from pathlib import Path

from run_baseline import clean


class ContractTests(unittest.TestCase):
    def test_empty_output_and_false_verification_do_not_pass(self):
        self.assertFalse(clean({'exit_code': 0}, 1))
        self.assertFalse(clean({'exit_code': 0, 'result': {'pass': True}}, 1))
        self.assertFalse(clean({'exit_code': 124, 'timed_out': True}, 1))

    def test_expected_counts_and_verify_only_are_required(self):
        verification = {'pass': True, 'scope_stable': True, 'missing': 0,
                        'counts': {'valid_unique': 2, 'duplicate': 0, 'unexpected': 0, 'corrupt': 0}}
        item = {'exit_code': 0, 'result': {'pass': True, 'verification': verification,
                'production': {'accepted': 2, 'delivered': 2, 'errors': 0}}}
        self.assertTrue(clean(item, 2))
        self.assertFalse(clean(item, 3))
        self.assertFalse(clean(item, 2, True))
        item['result']['production'] = None
        self.assertTrue(clean(item, 2, True))
        self.assertFalse(clean(item, 2))

    def test_nonfinite_sampler_parameters_are_rejected_before_inspect(self):
        for seconds in ('nan', 'inf', '-inf'):
            result = subprocess.run([sys.executable, str(Path(__file__).with_name('sample_resources.py')),
                '--container', 'kascada-kas2-nonexistent', '--output', '/dev/null', '--seconds='+seconds],
                capture_output=True, timeout=5)
            self.assertEqual(result.returncode, 2)


if __name__ == '__main__':
    unittest.main()
