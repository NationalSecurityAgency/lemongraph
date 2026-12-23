"""The claim log: one row per claim that handed out a task, with the adapter's optional instance string (GET /lg/job/{id}/claims)."""
import time
import uuid

from lgclient import rows
from lgserver import ServerCase

FUTURE = 4102444800   # 2100-01-01
PAST = 946684800      # 2000-01-01


class Test_Claims(ServerCase):
    def make(self, adapters, nodes=3):
        body = {'adapters': adapters, 'nodes': [{'type': 'a', 'value': str(i)} for i in range(nodes)]}
        return self.make_job(body)

    def claim(self, adapter, timeout=60, **params):
        code, _, data = self.client.post('/lg/adapter/' + adapter, params=dict(params, timeout=timeout))
        self.assertEqual(code, 200)
        return data[0]

    def claims(self, job, **params):
        code, _, data = self.client.get('/lg/job/%s/claims' % job, params=params)
        self.assertEqual(code, 200)
        return rows(data)

    def three_claims(self):
        """FOO twice (hosts a and b), BAR once with no instance."""
        job = self.make({'FOO': {'query': 'n()', 'limit': 1}, 'BAR': {'query': 'n()', 'limit': 1}}, nodes=3)
        self.t0 = time.time()
        self.a = self.claim('FOO', instance='host-a:1')
        self.bar = self.claim('BAR', timeout=0)
        self.b = self.claim('FOO', instance='host-b:2', timeout=30.5)
        return job

    def test_every_claim_has_a_row(self):
        job = self.three_claims()
        got = self.claims(job)
        self.assertEqual([r['seq'] for r in got], [1, 2, 3])
        self.assertEqual([(r['task'], r['adapter']) for r in got], [(self.a['task'], 'FOO'), (self.bar['task'], 'BAR'), (self.b['task'], 'FOO')])
        self.assertEqual([r.get('instance') for r in got], ['host-a:1', None, 'host-b:2'])
        self.assertEqual([r['timeout'] for r in got], [60, 0, 30.5])
        for r in got:
            self.assertTrue(self.t0 - 1 <= r['timestamp'] <= time.time() + 1, r)
            self.assertEqual(r['retries'], 0)
        self.assertEqual([r['timestamp'] for r in got], sorted(r['timestamp'] for r in got))
        self.assertEqual(got[0]['timestamp'], self.a['claimed'])

    def test_a_claim_that_finds_nothing_leaves_no_row(self):
        job = self.make({'FOO': {'query': 'n()', 'limit': 1}}, nodes=1)
        self.claim('FOO', instance='x')
        code, _, _ = self.client.post('/lg/adapter/FOO', params={'timeout': 60, 'instance': 'y'})
        self.assertEqual(code, 204)
        self.assertEqual([r.get('instance') for r in self.claims(job)], ['x'])

    def test_rows_outlive_the_task(self):
        job = self.three_claims()
        code, _, _ = self.client.delete('/lg/manage/job/%s/tasks/%s' % (job, self.a['task']))
        self.assertEqual(code, 204)
        self.assertEqual(len(self.claims(job)), 3)

    def test_each_attempt_is_a_row(self):
        job = self.make({'FOO': {'query': 'n()', 'limit': 1}}, nodes=1)
        first = self.claim('FOO', instance='host-a')
        code, _, _ = self.client.post(self.client.task_url(job, first['task']), json_body={'state': {'active': 'retry'}})
        self.assertEqual(code, 200)
        again = self.claim('FOO', instance='host-b')
        self.assertEqual((again['task'], again['retries']), (first['task'], 1))
        got = self.claims(job)
        self.assertEqual([(r['task'], r['instance'], r['retries']) for r in got], [(first['task'], 'host-a', 0), (first['task'], 'host-b', 1)])

    def test_filters(self):
        job = self.three_claims()
        self.assertEqual([r['seq'] for r in self.claims(job, adapter='BAR')], [2])
        self.assertEqual([r['seq'] for r in self.claims(job, adapter=['BAR', 'FOO'])], [1, 2, 3])
        self.assertEqual(self.claims(job, adapter='NOPE'), [])
        self.assertEqual([r['seq'] for r in self.claims(job, task=self.b['task'])], [3])
        self.assertEqual([r['seq'] for r in self.claims(job, instance='host-a:1')], [1])
        self.assertEqual(self.claims(job, instance='host-c'), [])
        self.assertEqual([r['seq'] for r in self.claims(job, adapter='FOO', instance='host-b:2')], [3])
        self.assertEqual(self.claims(job, adapter='BAR', instance='host-b:2'), [])
        self.assertEqual(len(self.claims(job, after=self.t0 - 60, before=FUTURE)), 3)
        self.assertEqual(self.claims(job, after=FUTURE), [])
        self.assertEqual(self.claims(job, before=PAST), [])
        mid = self.claims(job)[1]['timestamp']
        self.assertEqual([r['seq'] for r in self.claims(job, after=mid)], [r['seq'] for r in self.claims(job) if r['timestamp'] >= mid])

    def test_paging(self):
        job = self.three_claims()
        code, headers, data = self.client.get('/lg/job/%s/claims' % job, params={'limit': 2})
        self.assertEqual(code, 200)
        self.assertEqual([r['seq'] for r in rows(data)], [1, 2])
        self.assertEqual((data[0], headers['x-lg-more'], headers['x-lg-cursor']), ({'more': True, 'cursor': '2'}, 'true', '2'))
        code, headers, data = self.client.get('/lg/job/%s/claims' % job, params={'limit': 2, 'cursor': '2'})
        self.assertEqual((code, data[0], [r['seq'] for r in rows(data)]), (200, {}, [3]))
        self.assertNotIn('x-lg-more', headers)
        self.assertEqual(self.claims(job, cursor='3'), [])

    def test_instance_length_and_text(self):
        job = self.make({'FOO': {'query': 'n()', 'limit': 1}}, nodes=8)
        longest = 'h' * 255
        self.claim('FOO', instance=longest)
        self.claim('FOO', instance='héllo ☃')
        self.assertEqual([r['instance'] for r in self.claims(job)], [longest, 'héllo ☃'])
        self.assertEqual(len(self.claims(job, instance=longest)), 1)
        for bad in ('h' * 256, 'a\nb', 'a\x7fb', 'a\tb'):
            code, _, err = self.client.post('/lg/adapter/FOO', params={'timeout': 60, 'instance': bad})
            self.assertEqual(code, 400, repr(bad))
            self.assertIn('message', err)
        self.assertEqual(len(self.claims(job)), 2)           # a refused claim took nothing

    def test_every_distinct_instance_is_kept_once(self):
        job = self.make({'FOO': {'query': 'n()', 'limit': 1}}, nodes=5)
        for inst in ('x', 'y', 'x', 'y', 'x'):
            self.claim('FOO', instance=inst)
        self.assertEqual([r['instance'] for r in self.claims(job)], ['x', 'y', 'x', 'y', 'x'])
        self.assertEqual([r['seq'] for r in self.claims(job, instance='y')], [2, 4])

    def test_longest_adapter_name(self):
        name = 'a' * 255
        job = self.make({name: {'query': 'n()', 'limit': 1}}, nodes=1)
        task = self.claim(name, instance='i')['task']
        self.assertEqual([r['adapter'] for r in self.claims(job)], [name])
        code, _, _ = self.client.post(self.client.task_url(job, task), json_body={'state': 'done'})
        self.assertEqual(code, 200)
        code, _, data = self.client.get('/lg/job/%s/audit' % job)
        self.assertEqual([r['adapter'] for r in rows(data)], [name])
        code, _, _ = self.client.post('/lg/adapter/' + 'a' * 256, params={'timeout': 60})     # one byte more is no adapter: nothing to claim
        self.assertEqual(code, 204)
        self.assertEqual(len(self.claims(job)), 1)

    def test_a_claims_limit_and_timeout(self):
        self.make({'FOO': {'query': 'n()', 'limit': 1}}, nodes=3)
        # a task holds at most 100000 records, whoever sets its limit
        for limit in (100001, 2 ** 32):
            code, _, err = self.client.post('/lg/adapter/FOO', params={'limit': limit})
            self.assertEqual(code, 400, limit)
            self.assertIn('at most 100000', err['message'])
        task = self.claim('FOO', limit=100000)
        self.assertEqual(task['length'], 3)    # the buffer and the stream alike
        self.client.post('/lg/adapter/FOO/%s/%s' % (task['job'], task['task']), json_body={'state': ['done']})
        # a positive timeout too small to count is the shortest lease, not the flow's 3600 s
        self.client.post(self.manage_url(task['job']), json_body={'nodes': [{'type': 'a', 'value': 'x'}]})
        self.assertLess(self.claim('FOO', timeout=1e-7)['timeout'], 1)

    def test_bad_requests(self):
        job = self.three_claims()
        for params in ({'cursor': 'x'}, {'cursor': '-1'}, {'cursor': '1x'}, {'after': 'yesterday'}, {'bogus': 1}):
            code, _, err = self.client.get('/lg/job/%s/claims' % job, params=params)
            self.assertEqual(code, 400, params)
            self.assertIn('message', err)
        code, _, _ = self.client.get('/lg/job/%s/claims' % uuid.uuid4())
        self.assertEqual(code, 404)
