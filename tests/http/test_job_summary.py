"""GET /lg/job?summary=true: one request that carries what a dashboard needs per job (new surface)."""
import unittest

from lgclient import head, rows
from lgserver import ServerCase

FIELDS = {'job', 'created', 'modified', 'size', 'nodes', 'edges', 'boundary', 'pos', 'enabled', 'paused', 'priority'}


class Test_JobSummary(ServerCase):
    def make(self, nodes=1, **config):
        body = {'config': config, 'nodes': [{'type': 'a', 'value': str(i)} for i in range(nodes)]}
        return self.make_job(body)

    def summaries(self, **params):
        params['summary'] = 'true'
        code, headers, data = self.client.get('/lg/job', params=params)
        self.assertEqual(code, 200)
        h = head(data)
        self.assertEqual(h['total'], int(headers['x-lg-total']))
        self.assertEqual(h.get('more'), True if 'x-lg-more' in headers else None)
        self.assertEqual(h.get('cursor'), headers.get('x-lg-cursor'))
        self.assertEqual('cursor' in h, 'more' in h)
        return headers, rows(data)

    def test_matches_status_and_config(self):
        a = self.make(2, priority=7)
        b = self.make(3, enabled=False)
        headers, data = self.summaries()
        by_id = {s['job']: s for s in data}
        self.assertEqual(set(by_id), {a, b})
        self.assertEqual(headers['x-lg-total'], '2')
        self.assertNotIn('x-lg-more', headers)
        for job in (a, b):
            s = by_id[job]
            self.assertEqual(set(s), FIELDS)
            code, _, st = self.client.get('/lg/job/%s/status' % job)
            self.assertEqual(code, 200)
            del st['keys']
            self.assertEqual(s, st)  # a summary is the status without its key schema
            code, _, cfg = self.client.get('/lg/manage/job/%s/config' % job)
            self.assertEqual((s['enabled'], s['priority']), (cfg['enabled'], cfg['priority']))
        self.assertEqual((by_id[a]['enabled'], by_id[a]['priority'], by_id[a]['nodes']), (True, 7, 2))
        self.assertEqual((by_id[b]['enabled'], by_id[b]['priority'], by_id[b]['nodes']), (False, 100, 3))

    def test_same_order_as_the_plain_list_and_limit_keeps_the_last(self):
        for _ in range(5):
            self.make()
        code, _, ids = self.client.get('/lg/job')
        self.assertEqual(code, 200)
        self.assertEqual(len(ids), 5)
        headers, data = self.summaries()
        self.assertEqual([s['job'] for s in data], ids)
        headers, data = self.summaries(limit=2)
        self.assertEqual([s['job'] for s in data], ids[-2:])
        self.assertEqual(headers['x-lg-total'], '5')
        self.assertEqual(headers['x-lg-more'], 'true')
        headers, data = self.summaries(limit=5)
        self.assertEqual(len(data), 5)
        self.assertNotIn('x-lg-more', headers)
        headers, data = self.summaries(limit=0)
        self.assertEqual(len(data), 5)

    def test_cursor_pages_back_to_the_oldest(self):
        jobs = [self.make() for _ in range(5)]
        headers, data = self.summaries(limit=2)
        self.assertEqual([s['job'] for s in data], jobs[3:])
        self.assertEqual(headers['x-lg-cursor'], jobs[3])
        headers, data = self.summaries(limit=2, cursor=headers['x-lg-cursor'])
        self.assertEqual([s['job'] for s in data], jobs[1:3])
        self.assertEqual((headers['x-lg-cursor'], headers['x-lg-total']), (jobs[1], '5'))
        headers, data = self.summaries(limit=2, cursor=headers['x-lg-cursor'])
        self.assertEqual([s['job'] for s in data], jobs[:1])
        self.assertNotIn('x-lg-more', headers)
        headers, data = self.summaries(cursor=jobs[0])  # nothing before the oldest
        self.assertEqual((data, headers['x-lg-total']), ([], '5'))

    def test_meta_keys(self):
        a = self.make_job({'meta': {'name': 'a', 'owner': 'ann', 'big': list(range(50))}})
        b = self.make_job({})
        _, data = self.summaries(meta=['name', 'owner', 'nope'])
        by_id = {s['job']: s for s in data}
        self.assertEqual(by_id[a]['meta'], {'name': 'a', 'owner': 'ann'})
        self.assertEqual(by_id[b]['meta'], {})
        _, data = self.summaries()
        self.assertNotIn('meta', data[0])

    def test_enabled_filter_and_empty(self):
        headers, data = self.summaries()
        self.assertEqual((data, headers['x-lg-total']), ([], '0'))
        on = self.make()
        self.make(enabled=False)
        headers, data = self.summaries(enabled='true')
        self.assertEqual([s['job'] for s in data], [on])
        self.assertEqual(headers['x-lg-total'], '1')

    def test_scoped_like_the_plain_list(self):
        mine = self.make(roles={'alice': 'reader'})
        self.make(roles={'bob': 'reader'})
        self.make()
        headers, data = self.summaries(user='alice')
        self.assertEqual([s['job'] for s in data], [mine])
        self.assertEqual(headers['x-lg-total'], '1')
        headers, data = self.summaries(user='carol')
        self.assertEqual((data, headers['x-lg-total']), ([], '0'))
        headers, data = self.summaries(user='alice', role='nope')
        self.assertEqual(data, [])

    def test_a_plain_list_is_unchanged(self):
        job = self.make()
        code, headers, data = self.client.get('/lg/job')
        self.assertEqual((code, data), (200, [job]))
        self.assertNotIn('x-lg-total', headers)
        code, headers, data = self.client.get('/lg/job', params={'limit': 1})
        self.assertEqual((code, data), (200, [job]))

    def test_bad_values_are_rejected(self):
        self.assertEqual(self.client.get('/lg/job', params={'summary': 'maybe'})[0], 400)
        self.assertEqual(self.client.get('/lg/job', params={'summary': 'true', 'limit': '-1'})[0], 400)
        self.assertEqual(self.client.get('/lg/job', params={'summary': 'true', 'cursor': 'nope'})[0], 400)
        job = self.make()
        for params in ({'cursor': job}, {'meta': 'name'}):  # paging and meta keys are the summary's
            self.assertEqual(self.client.get('/lg/job', params=params)[0], 400, params)


if __name__ == '__main__':
    unittest.main()
