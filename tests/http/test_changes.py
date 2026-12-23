"""Settings changes: one row per transaction that changed a job setting, with the actor and reason the write gave
(GET /lg/manage/job/{id}/changes; `actor` and `reason` on the writes)."""
import json
import time

from lgclient import rows
from lgserver import ServerCase


class Test_Changes(ServerCase):
    def changes(self, job, **params):
        code, _, data = self.client.get('/lg/manage/job/%s/changes' % job, params=params)
        self.assertEqual(code, 200, data)
        return rows(data)

    def create(self, **params):
        body = {'config': {'roles': {'ann': ['owner']}, 'priority': 10}, 'adapters': {'A': {'query': 'n()'}}}
        code, _, data = self.client.post('/lg/manage/job', json_body=body, params=params)
        self.assertEqual(code, 201, data)
        return data['job']

    def test_each_settings_route_leaves_a_row(self):
        t0 = time.time()
        job = self.create(actor='ops', reason='set up')
        cases = [
            ('/lg/manage/job/%s/config', {'priority': 20}, {'actor': 'bob', 'reason': 'busier'}, 'priority'),
            ('/lg/manage/job/%s/adapters', {'A': {'limit': 5}}, {'actor': 'bob'}, 'adapters'),
            ('/lg/manage/job/%s/adapters/A', {'timeout': 30}, {'reason': 'slow'}, 'adapters'),
            ('/lg/manage/job/%s', {'config': {'team': 'x'}}, {'actor': 'carl'}, 'config'),
            ('/lg/job/%s/paused', {'paused': True}, {'user': 'ann', 'actor': 'mallory'}, 'paused'),  # the user wins
        ]
        for path, body, params, key in cases:
            code, _, data = self.client.post(path % job, json_body=body, params=params)
            self.assertEqual(code, 200, (path, data))
        got = self.changes(job)
        self.assertEqual([r['txn'] for r in got], list(range(1, 7)))
        self.assertEqual([(r.get('actor'), r.get('reason')) for r in got],
                         [('ops', 'set up'), ('bob', 'busier'), ('bob', None), (None, 'slow'), ('carl', None), ('ann', None)])
        self.assertEqual(list(got[0]['changes']), ['roles', 'enabled', 'priority', 'adapters'])
        self.assertEqual([list(r['changes']) for r in got[1:]], [[c[3]] for c in cases])
        self.assertEqual(got[1]['changes']['priority'], {'old': 10, 'new': 20})
        self.assertEqual(got[2]['changes']['adapters'], {'A': {'flows': {'n()': {'limit': {'old': 200, 'new': 5}}}}})
        self.assertEqual(got[4]['changes']['config'], {'team': {'new': 'x'}})
        for r in got:
            self.assertTrue(t0 - 1 <= r['timestamp'] <= time.time() + 1, r)

    def test_a_write_that_changes_nothing_has_no_row(self):
        job = self.create()
        for _ in range(2):
            code, _, _ = self.client.post('/lg/manage/job/%s/config' % job, json_body={'priority': 10}, params={'actor': 'x'})
            self.assertEqual(code, 200)
        code, _, _ = self.client.post('/lg/manage/job/%s/data' % job, json_body={'nodes': [{'type': 'a', 'value': '1'}]})
        self.assertEqual(code, 200)
        self.assertEqual([r['txn'] for r in self.changes(job)], [1])

    def test_actor_and_reason_are_checked(self):
        job = self.create()
        for params in ({'actor': 'a\tb'}, {'reason': 'x' * 257}, {'actor': 'y' * 1025}, {'reason': 'a\nb'}, {'user': 'u' * 1025}, {'user': 'a\tb'}, {'user': 'ann', 'role': 'r' * 1025}):
            code, _, err = self.client.post('/lg/manage/job/%s/config' % job, json_body={'priority': 1}, params=params)
            self.assertEqual((code, err['error']), (400, 'BAD_ARG'), params)
        code, _, _ = self.client.post('/lg/manage/job', json_body={}, params={'actor': 'a\x01'})
        self.assertEqual(code, 400)
        code, _, _ = self.client.post('/lg/manage/job/%s/config' % job, json_body={'priority': 2}, params={'actor': 'y' * 1024})
        self.assertEqual(code, 200)
        # an empty value unsets a parameter, as everywhere
        code, _, _ = self.client.post('/lg/manage/job/%s/config' % job, json_body={'priority': 1}, params={'actor': ''})
        self.assertEqual(code, 200)
        self.assertEqual([r.get('actor') for r in self.changes(job)], [None, 'y' * 1024, None])
        # data and meta writes change no setting and take neither
        for path in ('data', 'meta'):
            code, _, _ = self.client.post('/lg/manage/job/%s/%s' % (job, path), json_body={}, params={'actor': 'x'})
            self.assertEqual(code, 400, path)

    def test_filters_and_paging(self):
        job = self.create(actor='ops')
        for i, actor in enumerate(('bob', 'carl', 'bob')):
            self.client.post('/lg/manage/job/%s/config' % job, json_body={'priority': 30 + i}, params={'actor': actor})
        self.client.post('/lg/job/%s/paused' % job, json_body={'paused': True})
        self.assertEqual([r['txn'] for r in self.changes(job, actor='bob')], [2, 4])
        self.assertEqual([r['txn'] for r in self.changes(job, actor=['bob', 'ops'])], [1, 2, 4])
        self.assertEqual([r['txn'] for r in self.changes(job, actor='nobody')], [])
        self.assertEqual([r['txn'] for r in self.changes(job, key='paused')], [5])
        self.assertEqual([r['txn'] for r in self.changes(job, key=['roles', 'paused'])], [1, 5])
        self.assertEqual(self.changes(job, after=4102444800), [])
        self.assertEqual(len(self.changes(job, before=4102444800)), 5)
        code, headers, data = self.client.get('/lg/manage/job/%s/changes' % job, params={'limit': 2})
        self.assertEqual((code, data[0], headers.get('x-lg-cursor')), (200, {'more': True, 'cursor': '2'}, '2'))
        self.assertEqual([r['txn'] for r in self.changes(job, cursor='2')], [3, 4, 5])
        for params in ({'key': 'nope'}, {'cursor': 'x'}):
            code, _, err = self.client.get('/lg/manage/job/%s/changes' % job, params=params)
            self.assertEqual((code, err['error']), (400, 'BAD_ARG'), params)

    def test_a_scoped_write_records_the_roles_it_holds(self):
        job = self.create()
        code, _, data = self.client.post('/lg/manage/job/%s/config' % job, json_body={'roles': {'ann': ['owner', 'editor']}})
        self.assertEqual(code, 200, data)
        # named roles the user holds, in request order, once each; one it lacks is left out, an unscoped write records none
        code, _, data = self.client.post('/lg/job/%s/paused' % job, json_body={'paused': True},
                                         params={'user': 'ann', 'role': ['viewer', 'editor', 'owner', 'editor']})
        self.assertEqual(code, 200, data)
        self.client.post('/lg/job/%s/paused' % job, json_body={'paused': False}, params={'user': 'ann'})
        got = self.changes(job)
        self.assertEqual([(r.get('actor'), r.get('roles')) for r in got],
                         [(None, None), (None, None), ('ann', ['editor', 'owner']), ('ann', None)])
        self.assertEqual([r['txn'] for r in self.changes(job, actor_role='owner')], [3])
        self.assertEqual([r['txn'] for r in self.changes(job, actor_role=['viewer', 'editor'])], [3])
        self.assertEqual(self.changes(job, actor_role='viewer'), [])
        code, _, err = self.client.post('/lg/job/%s/paused' % job, json_body={'paused': True},
                                        params={'user': 'ann', 'role': ['r%d' % i for i in range(65)]})
        self.assertEqual((code, err['error']), (400, 'BAD_ARG'))

    def test_scoped_like_a_job_read(self):
        job = self.create()
        self.assertEqual(self.client.get('/lg/manage/job/%s/changes' % job, params={'user': 'ann'})[0], 200)
        self.assertEqual(self.client.get('/lg/manage/job/%s/changes' % job, params={'user': 'dan'})[0], 404)

    def test_dump_restore_and_clone_carry_the_rows(self):
        job = self.create(actor='ops', reason='set up')
        self.client.post('/lg/manage/job/%s/config' % job, json_body={'priority': 3}, params={'actor': 'bob'})
        want = self.changes(job)
        code, _, raw = self.client.get('/lg/manage/job/%s/dump' % job, raw=True)
        self.assertEqual(code, 200)
        doc = json.loads(raw)
        self.assertEqual([e[1] for e in doc[1:] if e[0] == 'g'],
                         [{'txn': 1, 'flags': 39, 'actor': 'ops', 'reason': 'set up'}, {'txn': 2, 'flags': 4, 'actor': 'bob'}])
        self.assertEqual(doc[-1][1]['changes'], 2)
        new = '01a2571a-0000-7000-8000-00000000c0de'
        code, _, _ = self.client.request('PUT', '/lg/manage/job/%s/restore' % new, body=raw)
        self.assertEqual(code, 201)
        self.assertEqual(self.changes(new), want)
        # the rows must be the replayed log's
        g = next(e for e in doc[1:] if e[0] == 'g')
        g[1]['flags'] = 1
        code, _, err = self.client.request('PUT', '/lg/manage/job/01a2571a-0000-7000-8000-00000000c0df/restore', body=json.dumps(doc).encode())
        self.assertEqual((code, err['error']), (422, 'DIVERGED'))
        # an initial clone keeps the rows of what it copies and adds one for the settings it takes
        code, _, data = self.client.post('/lg/manage/job/%s/clone' % job, params={'actor': 'cloner', 'reason': 'copy'})
        self.assertEqual(code, 201, data)
        got = self.changes(data['job'])
        self.assertEqual([(r['txn'], r.get('actor'), r.get('reason')) for r in got], [(1, 'ops', 'set up'), (2, 'cloner', 'copy')])
