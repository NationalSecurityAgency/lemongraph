"""What each transaction wrote into a job, entry by entry (GET /lg/job/{id}/writes): adds, property sets and deletions, tied to an audit row's txn range."""
import uuid

from lgclient import rows
from lgserver import ServerCase


class Test_Writes(ServerCase):
    def make(self, nodes=('x', 'y')):
        body = {'adapters': {'FOO': {'query': 'n()', 'limit': 1, 'autotask': False}},
                'nodes': [{'type': 'a', 'value': v} for v in nodes],
                'edges': [{'type': 'e', '$src': {'type': 'a', 'value': 'x'}, '$tgt': {'type': 'a', 'value': 'y'}}]}
        return self.make_job(body)

    def result(self, job, body):
        """One claim and result for FOO; returns the audit row of the result."""
        code, _, _ = self.client.post('/lg/manage/job/%s/adapters/FOO/inject' % job, json_body={'query': 'n()'})
        self.assertIn(code, (200, 201, 202))
        code, _, data = self.client.post('/lg/adapter/FOO', params={'timeout': 60})
        self.assertEqual(code, 200)
        code, _, _ = self.client.post(self.client.task_url(job, data[0]['task']), json_body=body)
        self.assertEqual(code, 200)
        code, _, aud = self.client.get('/lg/job/%s/audit' % job, params={'task': data[0]['task']})
        self.assertEqual(code, 200)
        return rows(aud)[-1]

    def writes(self, job, **params):
        code, headers, data = self.client.get('/lg/job/%s/writes' % job, params=params)
        self.assertEqual(code, 200)
        return data[0], rows(data)

    def test_what_a_result_wrote(self):
        job = self.make()
        row = self.result(job, {'nodes': [{'type': 'a', 'value': 'x', 'p': {'q': 1}}, {'type': 'a', 'value': 'n3', 'z': 5}]})
        head, recs = self.writes(job, pos=row['pos_before'], end=row['pos_after'])
        self.assertEqual(head, {'pos': row['pos_after']})
        self.assertEqual({r['$txn'] for r in recs}, {row['pos_before']})
        self.assertEqual([(r['$op'], r['$kind']) for r in recs], [('set', 'prop'), ('add', 'node'), ('set', 'prop')])
        self.assertEqual((recs[0]['$path'], recs[0]['$value'], recs[0]['$on']), (['p'], {'q': 1}, 'node'))
        self.assertEqual((recs[1]['type'], recs[1]['value']), ('a', 'n3'))
        self.assertEqual((recs[2]['$path'], recs[2]['$value'], recs[2]['$ID']), (['z'], 5, recs[1]['$ID']))

    def test_deletions_are_tied_to_the_result(self):
        job = self.make()
        before = self.writes(job)[1]
        ids = {r['value']: r['$ID'] for r in before if r['$kind'] == 'node'}
        edge = [r for r in before if r['$kind'] == 'edge'][0]
        row = self.result(job, {'nodes': [{'type': 'a', 'value': 'y', '$delete': True}]})
        _, recs = self.writes(job, pos=row['pos_before'], end=row['pos_after'])
        self.assertEqual([(r['$op'], r['$kind'], r['$ID']) for r in recs],
                         [('delete', 'node', ids['y']), ('delete', 'edge', edge['$ID'])])
        self.assertEqual(recs[1]['$cascade'], ids['y'])
        self.assertEqual((recs[1]['$srcID'], recs[1]['$tgtID']), (ids['x'], ids['y']))
        self.assertEqual(self.audit_owner(job, edge['$ID']), None)    # the deletion is the result's; the creation was the job's

    def audit_owner(self, job, record):
        code, _, data = self.client.get('/lg/job/%s/audit' % job, params={'record': record})
        self.assertEqual(code, 200)
        got = rows(data)
        return got[0]['seq'] if got else None

    def test_deleted_property_gives_up_its_value(self):
        job = self.make()
        self.result(job, {'nodes': [{'type': 'a', 'value': 'x', 'p': {'q': 1}}]})
        row = self.result(job, {'nodes': [{'type': 'a', 'value': 'x', '$delete': ['p']}]})
        _, recs = self.writes(job, pos=row['pos_before'], end=row['pos_after'])
        self.assertEqual(len(recs), 1)
        self.assertEqual((recs[0]['$op'], recs[0]['$kind'], recs[0]['$path'], recs[0]['$value']), ('delete', 'prop', ['p'], {'q': 1}))

    def test_history_not_state(self):
        job = self.make()
        self.result(job, {'nodes': [{'type': 'a', 'value': 'x', 'k': 1}]})
        self.result(job, {'nodes': [{'type': 'a', 'value': 'x', 'k': 2}]})
        sets = [r for r in self.writes(job)[1] if r['$kind'] == 'prop']
        self.assertEqual([r['$value'] for r in sets], [1, 2])
        self.assertLess(sets[0]['$txn'], sets[1]['$txn'])

    def test_paging(self):
        job = self.make()
        for i in range(3):
            self.result(job, {'nodes': [{'type': 'a', 'value': 'n%d' % i}]})
        whole = self.writes(job)[1]
        got, pos, pages = [], 0, 0
        while True:
            head, recs = self.writes(job, pos=pos, limit=1)
            got += recs
            pages += 1
            pos = head['pos']
            if not head.get('more'):
                break
            self.assertLess(pages, 20)
        self.assertEqual(got, whole)
        self.assertEqual(pages, 4)          # the job's own txn and one per result
        head, recs = self.writes(job, pos=2, end=3)
        self.assertEqual((head, {r['$txn'] for r in recs}), ({'pos': 3}, {2}))
        head, recs = self.writes(job, pos=10 ** 6)
        self.assertEqual((head['pos'], recs), (5, []))
        self.assertEqual(self.writes(job, end=2)[1], [r for r in whole if r['$txn'] < 2])

    def test_graph_properties_are_not_listed(self):
        job = self.make()
        code, _, _ = self.client.post('/lg/manage/job/%s/meta' % job, json_body={'title': 't'})
        self.assertEqual(code, 200)
        code, _, _ = self.client.post('/lg/manage/job/%s/config' % job, json_body={'priority': 7})
        self.assertEqual(code, 200)
        head, recs = self.writes(job)
        self.assertEqual({r['$txn'] for r in recs}, {1})

    def test_bad_requests(self):
        job = self.make()
        for params in ({'pos': 'x'}, {'end': '-1'}, {'limit': 'many'}, {'bogus': 1}):
            code, _, err = self.client.get('/lg/job/%s/writes' % job, params=params)
            self.assertEqual(code, 400, params)
            self.assertIn('message', err)
        code, _, _ = self.client.get('/lg/job/%s/writes' % uuid.uuid4())
        self.assertEqual(code, 404)
