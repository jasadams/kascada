"""Recovery evidence must name all jobs and include every task."""
import copy
import unittest

from pipeline_baseline import jobs_fully_running


class RecoveryEvidenceTests(unittest.TestCase):
    def setUp(self):
        self.overview = {'jobs': [{'name': name, 'state': 'RUNNING',
            'tasks': {'total': 2, 'running': 2}} for name in
            ['Identity Resolution', 'Profile Updater', 'Sessionization']]}

    def test_job_state_without_running_tasks_is_insufficient(self):
        self.assertTrue(jobs_fully_running(self.overview))
        for tasks in [{'total': 2, 'running': 1}, {'total': 2, 'running': 0},
                      {'total': 0, 'running': 0}, {}, {'total': 2}]:
            observed = copy.deepcopy(self.overview)
            observed['jobs'][0]['tasks'] = tasks
            self.assertFalse(jobs_fully_running(observed))

    def test_missing_duplicate_unknown_and_restarting_jobs_fail_closed(self):
        self.assertFalse(jobs_fully_running({}))
        self.assertFalse(jobs_fully_running({'jobs': self.overview['jobs'][:2]}))
        for field, value in [('name', 'Other Job'), ('name', 'Profile Updater'),
                             ('state', 'RESTARTING')]:
            observed = copy.deepcopy(self.overview)
            observed['jobs'][0][field] = value
            self.assertFalse(jobs_fully_running(observed))

class SessionLineageTests(unittest.TestCase):
    def setUp(self):
        self.raw = [('', {'event_id': 'a', 'tenant_id': 'tenant', 'session_id': 'session'}, 1),
                    ('', {'event_id': 'b', 'tenant_id': 'tenant', 'session_id': 'session'}, 1)]
        self.unified = [('', dict(row, canonical_id='canonical'), size) for _, row, size in self.raw]
        self.output = [('', {'tenant_id': 'tenant', 'session_id': 'session',
                            'canonical_id': 'canonical', 'event_count': 2}, 1)]
        self.database = [['tenant', 'session', 'canonical', 2]]

    def check(self, output=None, database=None):
        from pipeline_baseline import session_lineage
        return session_lineage(self.raw, self.unified,
            self.output if output is None else output,
            self.database if database is None else database, {'a', 'b'})

    def test_complete_lineage_and_disclosed_sink_duplicates(self):
        self.assertTrue(self.check()['passed'])
        result = self.check(self.output * 2, self.database * 2)
        self.assertTrue(result['passed'])
        self.assertEqual(result['kafka']['duplicate_records'], 1)
        self.assertEqual(result['database']['duplicate_records'], 1)

    def test_missing_or_wrong_tenant_canonical_and_count_fail_independently(self):
        self.assertFalse(self.check(output=[])['passed'])
        self.assertFalse(self.check(database=[])['passed'])
        for field, value in [('tenant_id', 'wrong'), ('session_id', 'wrong'),
                             ('canonical_id', 'wrong'), ('event_count', 1)]:
            rows = copy.deepcopy(self.output)
            rows[0][1][field] = value
            self.assertFalse(self.check(output=rows)['passed'])
        for index, value in [(0, 'wrong'), (1, 'wrong'), (2, 'wrong'), (3, 1)]:
            rows = copy.deepcopy(self.database)
            rows[0][index] = value
            self.assertFalse(self.check(database=rows)['passed'])

    def test_missing_unified_event_fails_even_when_outputs_exist(self):
        self.unified.pop()
        self.assertFalse(self.check()['passed'])


if __name__ == '__main__':
    unittest.main()
