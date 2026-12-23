"""Transaction positions over HTTP: the boundary of a staged job's input through import, enable and clone, and the
rules for writing a flow's pos (what it must be, when the buffer survives)."""

from lgclient import chains
from lgserver import ServerCase

JSON = {'Content-Type': 'application/json'}


class Test_Positions(ServerCase):
    def next_txn(self, job):
        return self.client.get('/lg/job/%s/delta' % job, params={'pos': 0})[2][0]['pos']

    def boundary(self, job):
        return self.client.get('/lg/job/%s/status' % job)[2]['boundary']

    def flow(self, job):
        code, _, cfg = self.client.get('/lg/job/%s/adapters' % job)
        self.assertEqual(code, 200)
        flow = dict(cfg['FOO']['flows']['n()'])
        flow.update(flow.pop('status'))
        return flow

    def values(self, job):
        code, _, data = self.query(job, 'n()')
        self.assertEqual(code, 200)
        return sorted(rec[0]['value'] for rec in chains(data))

    def input_doc(self):
        """An import body of three nodes, exported from a throwaway job."""
        src = self.make_job(nodes=[{'type': 'a', 'value': v} for v in 'xyz'])
        code, _, raw = self.client.get(self.job_url(src, 'export'), params={'query': 'n()'}, raw=True)
        self.assertEqual(code, 200)
        return raw

    def staged(self, limit=100):
        return self.make_job({'config': {'enabled': False},
                              'adapters': {'FOO': {'query': 'n()', 'limit': limit}}})

    def enable(self, job):
        self.assertEqual(self.client.post('/lg/manage/job/%s/config' % job, json_body={'enabled': True})[0], 200)

    def write(self, job, value):
        self.assertEqual(self.client.post('/lg/manage/job/%s' % job, json_body={'nodes': [{'type': 'a', 'value': value}]})[0], 200)

    def test_import_into_a_staged_job_is_input_and_served_on_enable(self):
        c = self.client
        job = self.staged()
        # the flow caught up past the creating txn, which holds nothing it matches
        self.assertEqual((self.boundary(job), self.next_txn(job), self.flow(job)['pos']), (0, 2, 2))
        code = c.request('POST', '/lg/manage/job/%s/import' % job, body=self.input_doc(), headers=JSON)[0]
        self.assertEqual(code, 200)
        self.assertEqual((self.boundary(job), self.next_txn(job)), (0, 3))    # the import is a transaction, not yet input's end
        self.assertEqual(c.post('/lg/adapter/FOO')[0], 204)                   # staged: nothing to claim
        self.enable(job)
        self.assertEqual((self.boundary(job), self.next_txn(job)), (4, 4))    # the enabling txn (3) plus one
        self.write(job, 'late')
        self.assertEqual((self.boundary(job), self.next_txn(job)), (4, 5))    # later writes leave the boundary alone
        code, _, task = c.post('/lg/adapter/FOO')
        self.assertEqual((code, task[0]['length']), (200, 4))                 # the flow reads the input and the late write

    def test_import_into_an_enabled_job_keeps_the_boundary(self):
        c = self.client
        job = self.staged()
        self.enable(job)
        boundary, before = self.boundary(job), self.next_txn(job)
        self.assertEqual(c.request('POST', '/lg/manage/job/%s/import' % job, body=self.input_doc(), headers=JSON)[0], 200)
        self.assertEqual((self.boundary(job), self.next_txn(job)), (boundary, before + 1))

    def test_clone_carries_the_boundary_and_enabling_keeps_it(self):
        c = self.client
        job = self.staged()
        c.request('POST', '/lg/manage/job/%s/import' % job, body=self.input_doc(), headers=JSON)
        self.enable(job)
        self.write(job, 'late')
        self.assertEqual(c.post('/lg/adapter/FOO')[0], 200)
        code, _, copy = c.post('/lg/manage/job/%s/clone' % job)
        self.assertEqual(code, 201)
        clone = copy['job']
        self.assertEqual(self.values(clone), ['x', 'y', 'z'])                 # the input, without the write after it
        self.assertEqual(self.boundary(clone), self.boundary(job))
        flow = self.flow(clone)
        self.assertEqual((flow['pos'], flow['qlen'], flow['tasks']), (1, 0, 0))  # the source's progress is not copied: the flow starts at the copied data
        self.assertEqual(c.post('/lg/adapter/FOO')[0], 204)                   # the clone is staged; the source has nothing left
        before = self.next_txn(clone)
        self.enable(clone)
        self.assertEqual((self.boundary(clone), self.next_txn(clone)), (self.boundary(job), before + 1))
        code, _, data = c.post('/lg/adapter/FOO')                             # the copied input gets worked
        self.assertEqual((code, data[0]['length']), (200, 3))

    def test_pos_must_be_an_integer(self):
        job = self.staged()
        self.enable(job)
        pos = self.flow(job)['pos']
        for bad in ('x', '3', 1.5, True, None):
            code, _, _ = self.client.post('/lg/manage/job/%s/adapters/FOO' % job, json_body={'pos': bad})
            self.assertEqual(code, 400, bad)
            self.assertEqual(self.flow(job)['pos'], pos, bad)

    def test_pos_change_drops_the_buffer_and_the_same_pos_keeps_it(self):
        c = self.client
        job = self.make_job({'adapters': {'FOO': {'query': 'n()', 'limit': 1}},
                             'nodes': [{'type': 'a', 'value': v} for v in '012']})
        url = '/lg/manage/job/%s/adapters/FOO' % job
        self.assertEqual(c.post('/lg/adapter/FOO')[0], 200)
        flow = self.flow(job)
        self.assertEqual((flow['pos'], flow['qlen']), (2, 2))                 # the claim took one of three and buffered two
        self.assertEqual(c.post(url, json_body={'pos': flow['pos']})[0], 200)  # the same position
        # the buffer stays; the write is a txn of its own that the flow, caught up, reads and finds nothing in
        self.assertEqual((self.flow(job)['pos'], self.flow(job)['qlen']), (3, 2))
        code, _, written = c.post(url, json_body={'pos': 1000})               # beyond now: clamps to now, the txn of this write
        # now is where the caught-up flow already is: no move, so the buffer stays; and the write's txn is passed over as above
        self.assertEqual((code, self.flow(job)['pos'], self.flow(job)['qlen']), (200, written['pos'], 2))
        self.assertEqual(c.post(url, json_body={'pos': 1})[0], 200)
        flow = self.flow(job)
        self.assertEqual((flow['pos'], flow['qlen']), (1, 0))                 # moved: the buffer is gone and the stream is read again
