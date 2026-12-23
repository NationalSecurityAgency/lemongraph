"""The audit trail: one row per result a task was given, which task and adapter wrote what, when (GET /lg/job/{id}/audit)."""
import json
import time
import uuid

from lgclient import rows, task_path
from lgserver import ServerCase

FUTURE = 4102444800   # 2100-01-01
PAST = 946684800      # 2000-01-01


class Test_Audit(ServerCase):
    def make(self, adapters, nodes=3):
        body = {'adapters': adapters, 'nodes': [{'type': 'a', 'value': str(i)} for i in range(nodes)]}
        return self.make_job(body)

    def claim(self, adapter, instance=None):
        params = {'timeout': 60}
        if instance:
            params['instance'] = instance
        code, _, data = self.client.post('/lg/adapter/' + adapter, params=params)
        self.assertEqual(code, 200)
        return data[0]

    def report(self, job, task, body):
        code, _, _ = self.client.post(self.client.task_url(job, task), json_body=body)
        self.assertEqual(code, 200)

    def audit(self, job, **params):
        code, _, data = self.client.get('/lg/job/%s/audit' % job, params=params)
        self.assertEqual(code, 200)
        return rows(data)

    def node(self, job, value):
        code, _, data = self.client.post('/lg/job/%s/query' % job, json_body={'query': "n(value='%s')" % value})
        self.assertEqual(code, 200)
        return data[1][0]

    def three_results(self):
        """FOO (instance host-1:4242) writes a node, BAR (no instance) re-posts a node that exists, FOO errors: a data row, an
        empty merge and a state-only row."""
        job = self.make({'FOO': {'query': 'n()', 'limit': 1, 'autotask': False}, 'BAR': {'query': 'n()', 'limit': 1, 'autotask': False}}, nodes=3)
        for name in ('FOO', 'BAR'):
            code, _, _ = self.client.post('/lg/manage/job/%s/adapters/%s/inject' % (job, name), json_body={'query': 'n()'})
            self.assertIn(code, (200, 201, 202))
        foo, bar = self.claim('FOO', 'host-1:4242'), self.claim('BAR')
        self.t0 = time.time()
        self.report(job, foo['task'], {'nodes': [{'type': 'a', 'value': 'new'}]})
        self.report(job, bar['task'], {'nodes': [{'type': 'a', 'value': '0'}]})
        self.report(job, foo['task'], {'state': {'done': 'error'}, 'details': 'boom'})
        self.foo, self.bar = foo, bar
        return job

    def test_every_result_has_a_row(self):
        job = self.three_results()
        got = self.audit(job)
        self.assertEqual([r['seq'] for r in got], [1, 2, 3])
        self.assertEqual([(r['task'], r['adapter']) for r in got], [(self.foo['task'], 'FOO'), (self.bar['task'], 'BAR'), (self.foo['task'], 'FOO')])
        self.assertEqual([r['state'] for r in got], ['done', 'done', 'error'])
        # the instance the claim gave, on every result that answers it; a claim that gave none, none
        self.assertEqual([r.get('instance') for r in got], ['host-1:4242', None, 'host-1:4242'])
        for r in got:
            self.assertTrue(self.t0 - 1 <= r['timestamp'] <= time.time() + 1, r)
            self.assertTrue(r['claimed'] <= r['timestamp'], r)
            self.assertEqual(r['retries'], 0)
        # the data row logged one txn; a merge that found nothing and a state-only result logged none
        self.assertEqual(got[0]['pos_after'] - got[0]['pos_before'], 1)
        self.assertEqual(got[1]['pos_after'], got[1]['pos_before'])
        self.assertEqual(got[2]['pos_after'], got[2]['pos_before'])
        self.assertEqual(got[1]['pos_before'], got[0]['pos_after'])
        # the reason a result gave stays with its row; a result that gave none has none
        self.assertEqual([r.get('details') for r in got], [None, None, 'boom'])

    def test_reason_is_the_results_own_and_whole(self):
        job = self.make({'FOO': {'query': 'n()', 'limit': 1}}, nodes=1)
        task = self.claim('FOO')['task']
        self.report(job, task, {'state': ['active'], 'details': 'first'})
        self.report(job, task, {'state': ['active']})                       # a keepalive: no result, no row
        trace = {'error': 'x' * 255 + '\u00e9' * 3, 'trace': ['frame %d' % i for i in range(3000)]}   # about 30 KB
        self.report(job, task, {'state': {'active': 'retry'}, 'details': trace})
        code, _, _ = self.client.post(self.client.task_url(job, task), json_body={'state': {'retry': 'active'}, 'details': None})
        self.assertEqual(code, 200)
        got = self.audit(job)
        self.assertEqual([r.get('details') for r in got], ['first', trace, None])
        code, _, tasks = self.client.get('/lg/job/%s/tasks' % job)
        self.assertEqual(rows(tasks)[0]['details'], None)

    def test_rows_outlive_the_task(self):
        job = self.three_results()
        code, _, _ = self.client.delete('/lg/manage/job/%s/tasks/%s' % (job, self.foo['task']))
        self.assertEqual(code, 204)
        code, _, _ = self.client.get('/lg/job/%s/tasks/%s' % (job, self.foo['task']))
        self.assertEqual(code, 404)
        self.assertEqual(len(self.audit(job)), 3)

    def test_filters(self):
        job = self.three_results()
        self.assertEqual([r['seq'] for r in self.audit(job, adapter='BAR')], [2])
        self.assertEqual([r['seq'] for r in self.audit(job, adapter=['BAR', 'FOO'])], [1, 2, 3])
        self.assertEqual(self.audit(job, adapter='NOPE'), [])
        self.assertEqual([r['seq'] for r in self.audit(job, task=self.foo['task'])], [1, 3])
        self.assertEqual([r['seq'] for r in self.audit(job, state='error')], [3])
        self.assertEqual([r['seq'] for r in self.audit(job, state=['error', 'done'])], [1, 2, 3])
        self.assertEqual([r['seq'] for r in self.audit(job, task=self.foo['task'], state='done')], [1])
        self.assertEqual(len(self.audit(job, after=self.t0 - 60, before=FUTURE)), 3)
        self.assertEqual(self.audit(job, after=FUTURE), [])
        self.assertEqual(self.audit(job, before=PAST), [])
        self.assertEqual(self.audit(job, before=self.t0 - 60), [])
        mid = self.audit(job)[1]['timestamp']
        self.assertEqual([r['seq'] for r in self.audit(job, after=mid)], [r['seq'] for r in self.audit(job) if r['timestamp'] >= mid])

    def test_which_result_wrote_this(self):
        job = self.three_results()
        new = self.node(job, 'new')
        first = self.audit(job)[0]
        self.assertEqual([r['seq'] for r in self.audit(job, txn=new['$updateID'])], [1])
        self.assertEqual([r['seq'] for r in self.audit(job, record=new['$ID'])], [1])
        self.assertEqual([r['seq'] for r in self.audit(job, record=new['$ID'], adapter='FOO')], [1])
        self.assertEqual(self.audit(job, record=new['$ID'], adapter='BAR'), [])
        self.assertEqual(self.audit(job, record=new['$ID'], txn=new['$updateID'] + 1), [])
        self.assertEqual(first['pos_before'], new['$updateID'])
        # the seed nodes came from the job's creation, a txn no result wrote; an id that was never logged is no one's
        self.assertEqual(self.audit(job, record=self.node(job, '0')['$ID']), [])
        self.assertEqual(self.audit(job, txn=1), [])
        self.assertEqual(self.audit(job, record=10 ** 9), [])

    def test_paging(self):
        job = self.three_results()
        code, headers, data = self.client.get('/lg/job/%s/audit' % job, params={'limit': 2})
        self.assertEqual(code, 200)
        self.assertEqual([r['seq'] for r in rows(data)], [1, 2])
        self.assertEqual((data[0], headers['x-lg-more'], headers['x-lg-cursor']), ({'more': True, 'cursor': '2'}, 'true', '2'))
        code, headers, data = self.client.get('/lg/job/%s/audit' % job, params={'limit': 2, 'cursor': '2'})
        self.assertEqual((code, data[0], [r['seq'] for r in rows(data)]), (200, {}, [3]))
        self.assertNotIn('x-lg-more', headers)
        # a filtered page continues past the rows it skipped
        code, _, data = self.client.get('/lg/job/%s/audit' % job, params={'limit': 1, 'task': self.foo['task']})
        self.assertEqual((data[0], [r['seq'] for r in rows(data)]), ({'more': True, 'cursor': '1'}, [1]))
        self.assertEqual([r['seq'] for r in self.audit(job, limit=1, task=self.foo['task'], cursor='1')], [3])
        self.assertEqual(self.audit(job, cursor='3'), [])

    def test_attempts(self):
        job = self.make({'FOO': {'query': 'n()', 'limit': 1}}, nodes=1)
        first = self.claim('FOO')
        url = task_path(first)
        # a keepalive (no data, no details, the state kept) is no result and has no row; a past touch lets the timeout lapse
        self.report(job, first['task'], {'state': ['active'], 'touch': PAST, 'timeout': 5})
        again = self.claim('FOO')
        self.assertEqual((again['task'], again['retries']), (first['task'], 1))
        code, _, _ = self.client.post(url, json_body={'state': {'active': 'retry'}})
        self.assertEqual(code, 200)
        self.report(job, first['task'], {'state': ['retry', 'active']})
        third = self.claim('FOO')
        self.assertEqual(third['retries'], 2)
        self.report(job, first['task'], {})
        got = self.audit(job)
        self.assertEqual([(r['from'], r['state'], r['retries']) for r in got],
                         [('active', 'retry', 1), ('active', 'done', 2)])
        self.assertEqual(got[0]['claimed'], again['claimed'])
        self.assertEqual(got[1]['claimed'], third['claimed'])

    def test_bad_requests(self):
        job = self.three_results()
        for params in ({'state': 'bogus'}, {'state': 'error,done'}, {'cursor': 'x'}, {'cursor': '-1'}, {'cursor': '1x'}, {'after': 'yesterday'}, {'txn': 'x'}, {'record': '-1'}, {'bogus': 1}):
            code, _, err = self.client.get('/lg/job/%s/audit' % job, params=params)
            self.assertEqual(code, 400, params)
            self.assertIn('message', err)
        code, _, _ = self.client.get('/lg/job/%s/audit' % uuid.uuid4())
        self.assertEqual(code, 404)


class Test_AuditSwitch(ServerCase):
    """config.audit false, given when a job is created, keeps no audit or claim rows; it never changes afterwards, and
    a dump, a restore and both kinds of clone keep it. Settings changes are recorded either way."""

    def make(self, audit):
        body = {'adapters': {'A': {'query': 'n()', 'limit': 1}}, 'nodes': [{'type': 'a', 'value': '1'}],
                'config': {'enabled': True, 'audit': audit}}
        return self.make_job(body)

    def config(self, job):
        code, _, cfg = self.client.get('/lg/manage/job/%s/config' % job)
        self.assertEqual(code, 200)
        return cfg

    def listed(self, job, what):
        code, _, data = self.client.get('/lg/job/%s/%s' % (job, what))
        self.assertEqual(code, 200)
        return rows(data)

    def work(self, job):
        code, _, data = self.client.post('/lg/adapter/A', params={'timeout': 60, 'instance': 'host-1'})
        self.assertEqual(code, 200)
        task = data[0]
        self.assertEqual(task['job'], job)
        code, _, _ = self.client.post(self.client.task_url(job, task['task']),
                                      json_body={'nodes': [{'type': 'a', 'value': '2'}], 'details': 'why'})
        self.assertEqual(code, 200)

    def test_off_keeps_no_rows(self):
        job = self.make(False)
        self.assertIs(self.config(job)['audit'], False)
        self.work(job)
        self.assertEqual(self.listed(job, 'audit'), [])
        self.assertEqual(self.listed(job, 'claims'), [])
        code, _, changes = self.client.get('/lg/manage/job/%s/changes' % job)
        self.assertEqual(code, 200)
        self.assertTrue(rows(changes), 'settings changes are recorded whatever the switch says')
        # provenance says so, since no transaction can name the result that wrote it
        code, _, prov = self.client.get('/lg/job/%s/provenance' % job, params={'record': 0})
        self.assertEqual(code, 200)
        self.assertIs(prov['audit'], False)
        on = self.make(True)
        code, _, prov = self.client.get('/lg/job/%s/provenance' % on, params={'record': 0})
        self.assertNotIn('audit', prov)

    def test_on_by_default(self):
        job = self.make_job({'nodes': [{'type': 'a', 'value': '1'}]})
        self.assertIs(self.config(job)['audit'], True)

    def test_fixed_after_creation(self):
        for audit in (True, False):
            job = self.make(audit)
            url = '/lg/manage/job/%s/config' % job
            code, _, _ = self.client.post(url, json_body={'audit': audit})  # saying it again is fine
            self.assertEqual(code, 200)
            for body in ({'audit': not audit}, {'audit': 'no'}, {'audit': None}, {'$delete': ['audit']}):
                code, _, err = self.client.post(url, json_body=body)
                self.assertEqual(code, 400, body)
                self.assertIn('audit', err['message'])
            self.assertIs(self.config(job)['audit'], audit)
            self.assertNotIn('audit', self.client.get('/lg/job/%s/meta' % job)[2])

    def test_bad_value_makes_no_job(self):
        code, _, listed = self.client.get('/lg/job')
        before = len(listed)
        code, _, err = self.client.post('/lg/manage/job', json_body={'config': {'audit': 'off'}})
        self.assertEqual(code, 400)
        self.assertIn('audit', err['message'])
        code, _, listed = self.client.get('/lg/job')
        self.assertEqual(len(listed), before)

    def test_travels(self):
        job = self.make(False)
        self.work(job)
        code, _, raw = self.client.get('/lg/manage/job/%s/dump' % job, raw=True)
        self.assertEqual(code, 200)
        doc = json.loads(raw)
        self.assertEqual([e[0] for e in doc[1:] if e[0] in ('r', 'c')], [])
        new = str(uuid.uuid4())
        code, _, _ = self.client.request('PUT', '/lg/manage/job/%s/restore' % new, body=raw, headers={'Content-Type': 'application/json'})
        self.assertEqual(code, 201)
        copies = [new]
        for body in ({}, {'mode': 'query', 'query': 'n()'}):
            code, _, copy = self.client.post('/lg/manage/job/%s/clone' % job, json_body=body)
            self.assertEqual(code, 201, body)
            copies.append(copy['job'])
        for copy in copies:
            self.assertIs(self.config(copy)['audit'], False, copy)

    def test_restore_refuses_rows_the_flag_rules_out(self):
        job = self.make(True)
        self.work(job)
        code, _, raw = self.client.get('/lg/manage/job/%s/dump' % job, raw=True)
        doc = json.loads(raw)
        self.assertTrue([e for e in doc[1:] if e[0] in ('r', 'c')])
        doc[0]['flags'] |= 2  # the job says it keeps no audit, yet the document has rows
        code, _, err = self.client.request('PUT', '/lg/manage/job/%s/restore' % uuid.uuid4(), body=json.dumps(doc).encode(),
                                           headers={'Content-Type': 'application/json'})
        self.assertEqual(code, 400, err)
