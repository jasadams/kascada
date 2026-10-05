"""Evidence summaries must not turn failed executions into accepted measurements."""
import json
from pathlib import Path
import tempfile
import unittest

from summarize_baseline import resource_window, summarize


class SummaryEvidenceTests(unittest.TestCase):
    def test_failed_execution_is_not_performance_evidence(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory)
            (path/'resources.jsonl').write_text('')
            (path/'results.json').write_text(json.dumps([{
                'label':'serial-0', 'exit_code':124,
                'result':{'pass':True, 'production':{'delivered':1000},
                          'throughput':{'verified_records_per_second':99999}}
            }, {'label':'restart-verify-0','exit_code':0,
                'result':{'pass':True,'production':None}}]))
            result = summarize(path)
            self.assertNotIn('serial_repeated_summary', result)
            self.assertEqual(len(result['trials']), 2)

    def test_counter_reset_cannot_be_negative_cpu_success(self):
        rows = [dict(time_unix_ns=0, monotonic_ns=0, **{'cpu.stat':{'usage_usec':100}, 'memory.current':'1024'}),
                dict(time_unix_ns=1000000000, monotonic_ns=1000000000, **{'cpu.stat':{'usage_usec':1}, 'memory.current':'1024'})]
        self.assertFalse(resource_window(rows, 0, 1000000000)['available'])

    def test_cpu_uses_monotonic_time_with_wall_clock_drift(self):
        rows = [dict(time_unix_ns=0, monotonic_ns=0, **{'cpu.stat':{'usage_usec':0}, 'memory.current':'1024'}),
                dict(time_unix_ns=2000000000, monotonic_ns=1000000000, **{'cpu.stat':{'usage_usec':500000}, 'memory.current':'1024'})]
        result = resource_window(rows, 0, 2000000000)
        self.assertEqual(result['cpu_percent_of_one_core'], 50)
        self.assertEqual(result['boundary_padding_seconds'], 0)


if __name__ == '__main__':
    unittest.main()
