"""GET /lg/manage/usage: storage totals, host/process figures, and per-adapter claim/completion series."""
import sys
import unittest

from lgserver import ServerCase


class Test_Usage(ServerCase):
    def make(self, adapter):
        body = {'config': {'enabled': True}, 'adapters': {adapter: {'query': 'n()'}}, 'nodes': [{'type': 'a', 'value': '0'}]}
        return self.make_job(body)

    def usage(self, **params):
        code, _, data = self.client.get('/lg/manage/usage', params=params or None)
        self.assertEqual(code, 200)
        return data

    def work(self, adapter):
        code, headers, _ = self.client.post('/lg/adapter/%s' % adapter)
        if code == 204:
            return False
        self.assertEqual(code, 200)
        self.assertIn(self.client.post(headers['location'], json_body={})[0], (200, 204))
        return True

    def test_shape_and_storage(self):
        before = self.usage()
        job = self.make('USAGE_SHAPE')
        after = self.usage()
        self.assertEqual(after['storage']['jobs'], before['storage']['jobs'] + 1)
        self.assertGreater(after['storage']['bytes'], before['storage']['bytes'])
        self.assertLessEqual(after['storage']['enabled'], after['storage']['jobs'])
        self.assertGreater(after['storage']['free_bytes'], 0)
        self.assertEqual(after['series']['window'], 'minute')
        self.assertEqual(after['series']['step_seconds'], 60)
        self.assertEqual(self.client.delete('/lg/manage/job/%s' % job)[0], 204)
        self.assertEqual(self.usage()['storage']['jobs'], before['storage']['jobs'])

    def test_disabling_changes_enabled_only(self):
        job = self.make('USAGE_ENABLED')
        before = self.usage()['storage']
        self.assertEqual(self.client.post('/lg/manage/job/%s/config' % job, json_body={'enabled': False})[0], 200)
        after = self.usage()['storage']
        self.assertEqual(after['jobs'], before['jobs'])
        self.assertEqual(after['enabled'], before['enabled'] - 1)

    def test_host_and_process(self):
        data = self.usage()
        self.assertIn('load', data['host'])
        proc = data['process']
        if sys.platform.startswith(('linux', 'darwin', 'freebsd', 'openbsd', 'netbsd')):
            self.assertIsNotNone(proc['rss_bytes'])
        if proc['rss_bytes'] is not None:
            self.assertGreater(proc['rss_bytes'], 0)
            self.assertGreaterEqual(proc['processes'], 1)
            self.assertIsNotNone(data['host']['mem_total'])

    def test_counters_follow_claims_and_completions(self):
        self.make('USAGE_A')
        self.make('USAGE_B')
        self.assertTrue(self.work('USAGE_A'))
        self.assertTrue(self.work('USAGE_B'))
        data = self.usage()
        for name in ('USAGE_A', 'USAGE_B'):
            self.assertGreaterEqual(data['adapters'][name]['claims'], 1)
            self.assertGreaterEqual(data['adapters'][name]['completions'], 1)
        series = data['series']
        self.assertEqual(series['buckets'], 60)
        a = series['adapters']['USAGE_A']
        self.assertEqual(len(a['claims']), 60)
        self.assertEqual(len(a['completions']), 60)
        self.assertEqual(sum(a['claims']), data['adapters']['USAGE_A']['claims'])
        self.assertGreaterEqual(a['claims'][-1] + a['claims'][-2], 1)

    def test_adapter_filter(self):
        self.make('USAGE_ONLY')
        self.assertTrue(self.work('USAGE_ONLY'))
        data = self.usage(adapter='USAGE_ONLY')
        self.assertEqual(list(data['series']['adapters']), ['USAGE_ONLY'])
        self.assertEqual(list(data['adapters']), ['USAGE_ONLY'])
        self.assertEqual(self.usage(adapter='USAGE_NEVER_SEEN')['series']['adapters'], {})

    def test_window_and_after(self):
        self.make('USAGE_WIN')
        self.assertTrue(self.work('USAGE_WIN'))
        hour = self.usage(window='hour')['series']
        self.assertEqual((hour['window'], hour['step_seconds'], hour['buckets']), ('hour', 3600, 24))
        self.assertGreaterEqual(sum(hour['adapters']['USAGE_WIN']['claims']), 1)
        # buckets that ended before `after` are dropped, but the newest one always stays
        future = self.usage(after='2100-01-01T00:00:00Z')['series']
        self.assertEqual(future['buckets'], 1)
        self.assertEqual(len(future['adapters']['USAGE_WIN']['claims']), 1)
        self.assertEqual(self.usage(after='1970-01-02T00:00:00Z')['series']['buckets'], 60)

    def test_many_adapters_are_all_tracked(self):
        n = 150  # well past the 64 the series used to cap at
        names = ['USAGE_MANY_%03d' % i for i in range(n)]
        for name in names:
            self.make(name)
            self.assertTrue(self.work(name))
        data = self.usage()
        for name in names:
            self.assertEqual(data['adapters'][name]['claims'], 1)
            self.assertEqual(sum(data['series']['adapters'][name]['claims']), 1)
        self.assertGreaterEqual(len(data['series']['adapters']), n)
        self.assertEqual(set(data['adapters']), set(data['series']['adapters']))
        self.assertNotIn('dropped', data['series'])

    def test_bad_window_is_400(self):
        code, _, data = self.client.get('/lg/manage/usage', params={'window': 'week'})
        self.assertEqual(code, 400)
        self.assertIn('error', data)


if __name__ == '__main__':
    unittest.main()
