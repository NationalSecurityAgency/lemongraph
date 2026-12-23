"""Delta endpoint. Shared tests run against both servers; header tests are new-surface only.

Delta body: a JSON array. Element 0 is the header ({id, pos, nodes, edges, ...}); each later element is
[flags, entity] for a node or edge changed in a transaction at or after the requested pos. A pos is a transaction
id: the first one not yet seen (0 and 1 both mean the beginning), so a caught-up cursor is the header's pos and one past
the end is clamped back to it.
"""
import unittest
import uuid

from lgserver import ServerCase, Surface, LIMITS


def delta(client, job_id, **params):
    code, headers, body = client.get('/lg/job/%s/delta' % job_id, params=params)
    assert code == 200, (code, body)
    return body[0], body[1:]


def values(items):
    return sorted(e['value'] for _, e in items if 'value' in e and not e.get('$srcID'))



def entities(answer):
    """The nodes and edges in a delta answer: the items after the header, less the meta change ([0, {...}])."""
    return sum(1 for it in answer[1:] if it[0])

class Test_Delta(ServerCase):
    def setUp(self):
        super().setUp()
        code, headers, data = self.client.post(Surface.create, json_body={
            'config': {'enabled': True}, 'nodes': [{'type': 'a', 'value': 'A'}]})
        self.assertEqual(code, 201)
        self.job = data['job']

    def write(self, body):
        code, headers, data = self.client.post(Surface.manage(self.job), json_body=body)
        self.assertIn(code, (200, 204))

    def test_full_dump(self):
        header, items = delta(self.client, self.job, pos=0)
        self.assertEqual(header['job'], self.job)
        self.assertEqual(header['nodes'], 1)
        self.assertEqual(header['edges'], 0)
        self.assertEqual(values(items), ['A'])

    def test_caught_up_returns_header_only(self):
        header, _ = delta(self.client, self.job, pos=0)
        header2, items = delta(self.client, self.job, pos=header['pos'])
        self.assertEqual(items, [])
        self.assertEqual(header2['pos'], header['pos'])

    def test_incremental(self):
        header, _ = delta(self.client, self.job, pos=0)
        self.write({'nodes': [{'type': 'a', 'value': 'B'}]})
        header2, items = delta(self.client, self.job, pos=header['pos'])
        self.assertGreater(header2['pos'], header['pos'])
        self.assertEqual(header2['nodes'], 2)
        self.assertEqual(values(items), ['B'])

    def test_edge_flagged_as_edge(self):
        header, _ = delta(self.client, self.job, pos=0)
        self.write({'edges': [{'type': 'e', '$src': {'type': 'a', 'value': 'A'}, '$tgt': {'type': 'a', 'value': 'C'}}]})
        _, items = delta(self.client, self.job, pos=header['pos'])
        edges = [e for flags, e in items if '$srcID' in e]
        self.assertEqual(len(edges), 1)
        self.assertEqual(edges[0]['type'], 'e')

    def test_property_change_reemits_entity(self):
        header, _ = delta(self.client, self.job, pos=0)
        self.write({'nodes': [{'type': 'a', 'value': 'A', 'color': 'red'}]})
        _, items = delta(self.client, self.job, pos=header['pos'])
        self.assertEqual([e.get('color') for _, e in items if e.get('value') == 'A'], ['red'])


class Test_DeltaTxnPos(ServerCase):
    """Positions are transaction ids: dense from 1, one per logged commit however many records it wrote."""

    def setUp(self):
        super().setUp()
        code, _, data = self.client.post(Surface.create, json_body={
            'config': {'enabled': True}, 'adapters': {'FOO': {'query': 'n()'}},
            'nodes': [{'type': 'a', 'value': 'A%d' % i} for i in range(3)],
            'edges': [{'type': 'e', '$src': {'type': 'a', 'value': 'A0'}, '$tgt': {'type': 'a', 'value': 'A1'}}]})
        self.assertEqual(code, 201)
        self.job = data['job']

    def pos(self):
        return delta(self.client, self.job, pos=0)[0]['pos']

    def write(self, *values, **props):
        code, _, _ = self.client.post(Surface.manage(self.job), json_body={'nodes': [dict(type='a', value=v, **props) for v in values]})
        self.assertEqual(code, 200)

    def test_a_request_is_one_txn_whatever_it_writes(self):
        self.assertEqual(self.pos(), 2)       # five records, one txn: the next unseen is 2
        self.write('B0', 'B1', 'B2', 'B3', 'B4')
        self.assertEqual(self.pos(), 3)
        self.write('C0')
        self.assertEqual(self.pos(), 4)

    def test_commits_that_log_nothing_do_not_advance(self):
        before = self.pos()
        self.write('A0')                      # the node is already there as it is
        self.assertEqual(self.pos(), before)
        code, _, claimed = self.client.post('/lg/adapter/FOO', params={'timeout': 60})   # task state is not in the log
        self.assertEqual(code, 200)
        self.assertEqual(claimed[0]['length'], 3)
        self.assertEqual(self.pos(), before)
        self.write('A0', color='red')         # a changed property is logged
        self.assertEqual(self.pos(), before + 1)

    def test_resume_from_a_txn(self):
        self.write('X0', 'X1')                # txn 2
        self.write('Y0', 'Y1', 'Y2')          # txn 3
        self.write('Z0')                      # txn 4
        self.assertEqual(self.pos(), 5)
        everything = ['A0', 'A1', 'A2', 'X0', 'X1', 'Y0', 'Y1', 'Y2', 'Z0']
        for pos, want in ((0, everything), (1, everything), (2, everything[3:]), (3, everything[5:]), (4, ['Z0'])):
            header, items = delta(self.client, self.job, pos=pos)
            self.assertEqual(values(items), sorted(want), pos)
            self.assertEqual(header['pos'], 5)

    def test_a_page_is_whole_txns(self):
        self.write('X0', 'X1')
        self.write('Y0', 'Y1', 'Y2')
        header, items = delta(self.client, self.job, pos=2, limit=1)    # one object asked for, txn 2 is two
        self.assertEqual((values(items), header['pos'], header['more']), (['X0', 'X1'], 3, True))
        header, items = delta(self.client, self.job, pos=header['pos'], limit=1)
        self.assertEqual((values(items), header['pos'], header.get('more', False)), (['Y0', 'Y1', 'Y2'], 4, False))

    def test_caught_up_is_one_past_the_last_txn_and_beyond_is_clamped(self):
        self.write('B0')
        last = self.pos()
        for pos in (last, last + 1, last + 1000):
            header, items = delta(self.client, self.job, pos=pos)
            self.assertEqual((items, header['pos'], header.get('more', False)), ([], last, False), pos)
        header, items = delta(self.client, self.job, pos=last - 1)
        self.assertEqual(values(items), ['B0'])

    def test_update_id_is_the_txn_and_ties_within_it(self):
        self.write('B0', 'B1', 'B2')                    # txn 2
        self.write('B1', mark=1)                        # txn 3 touches one node
        _, items = delta(self.client, self.job, pos=0)
        ids = {e['value']: e['$updateID'] for _, e in items if 'value' in e and not e.get('$srcID')}
        self.assertEqual(ids, {'A0': 1, 'A1': 1, 'A2': 1, 'B0': 2, 'B2': 2, 'B1': 3})
        edge = [e for _, e in items if '$srcID' in e]
        self.assertEqual([e['$updateID'] for e in edge], [1])


class Test_DeltaHeader(ServerCase):
    def setUp(self):
        super().setUp()
        code, headers, data = self.client.post(Surface.create, json_body={
            'config': {'enabled': True}, 'nodes': [{'type': 'a', 'value': 'A'}]})
        self.job = data['job']

    def test_header_has_no_epoch_or_reset(self):
        header, _ = delta(self.client, self.job, pos=0)
        self.assertNotIn('epoch', header)
        self.assertNotIn('reset', header)

    def test_epoch_parameter_is_gone(self):
        code, _, err = self.client.get(Surface.job(self.job) + '/delta', params={'pos': 0, 'epoch': 1})
        self.assertEqual(code, 400)


class Test_DeltaPaging(ServerCase):
    """`limit` (max objects per response) is an assumed parameter name; the server may exceed it to
    finish a txn, because pages end on txn boundaries."""

    def setUp(self):
        super().setUp()
        code, headers, data = self.client.post(Surface.create, json_body={'config': {'enabled': True}})
        self.job = data['job']

    def test_pages_follow_pos_and_union_is_complete(self):
        c = self.client
        for i in range(10):    # ten txns of ten nodes
            c.post(Surface.manage(self.job), json_body={'nodes': [{'type': 'a', 'value': 'n%d_%d' % (i, j)} for j in range(10)]})
        seen, pos, pages = [], 0, 0
        while True:
            header, items = delta(c, self.job, pos=pos, limit=15)
            pages += 1
            self.assertLess(pages, 50)
            self.assertGreaterEqual(header['pos'], pos)
            seen += values(items)
            pos = header['pos']
            if not header.get('more'):
                break
        self.assertGreater(pages, 1)
        self.assertEqual(sorted(seen), sorted('n%d_%d' % (i, j) for i in range(10) for j in range(10)))

    def test_page_ends_on_txn_boundary(self):
        c = self.client
        for i in range(5):
            c.post(Surface.manage(self.job), json_body={'nodes': [{'type': 'a', 'value': 't%d_%d' % (i, j)} for j in range(4)]})
        header, items = delta(c, self.job, pos=0, limit=5)
        self.assertTrue(header.get('more'))
        got = values(items)
        for i in range(5):    # a txn is either wholly present or wholly absent
            n = len([v for v in got if v.startswith('t%d_' % i)])
            self.assertIn(n, (0, 4))

    def test_no_more_when_caught_up(self):
        header, _ = delta(self.client, self.job, pos=0)
        self.assertFalse(header.get('more', False))


class Test_DeltaPost(ServerCase):
    def setUp(self):
        super().setUp()
        code, _, data = self.client.post(Surface.create, json_body={
            'config': {'enabled': True, 'roles': {'alice': 'reader'}}, 'meta': {'m': 1}, 'nodes': [{'type': 'a', 'value': '0'}]})
        self.assertEqual(code, 201)
        self.job = data['job']
        for i in range(1, 5):    # one node per transaction, so a small limit pages
            self.assertIn(self.client.post(Surface.manage(self.job), json_body={'nodes': [{'type': 'a', 'value': str(i)}]})[0], (200, 204))
        self.url = '/lg/job/%s/delta' % self.job

    def test_body_equals_query(self):
        for params in ({'pos': 0}, {'pos': 0, 'limit': 2}, {'pos': 0, 'stop': 2}):
            code, _, via_get = self.client.get(self.url, params={k: int(v) for k, v in params.items()})
            self.assertEqual(code, 200)
            code, _, via_post = self.client.post(self.url, json_body=params)
            self.assertEqual(code, 200)
            self.assertEqual(via_post, via_get)
        code, _, page = self.client.post(self.url, json_body={'pos': 0, 'limit': 2})
        self.assertTrue(page[0]['more'])
        code, _, rest = self.client.post(self.url, json_body={'pos': page[0]['pos']})
        self.assertEqual(entities(page) + entities(rest), 5)

    def test_empty_body_and_query_precedence(self):
        code, _, full = self.client.post(self.url)
        self.assertEqual(code, 200)
        self.assertEqual(entities(full), 5)
        code, _, q = self.client.post(self.url, params={'limit': 1}, json_body={'limit': 3})
        self.assertEqual(entities(q), 1)
        code, _, q = self.client.post(self.url, params={'limit': ''}, json_body={'limit': 3})
        self.assertEqual(entities(q), 5)

    def test_bad_input_is_400(self):
        for body in ({'pos': 'x'}, {'limit': -1}, {'meta': 'maybe'}, {'nope': 1}, {'user': 'alice'}, [1]):
            code, _, err = self.client.post(self.url, json_body=body)
            self.assertEqual((code, err['error']), (400, 'BAD_ARG'), body)
        code, _, _ = self.client.post(self.url, params={'pos': ['0', '1']})
        self.assertEqual(code, 400)
        code, _, _ = self.client.post(self.url, params={'nope': 1})
        self.assertEqual(code, 400)

    def test_role_scope_applies(self):
        self.assertEqual(self.client.post(self.url, params={'user': 'alice', 'role': 'reader'}, json_body={'pos': 0})[0], 200)
        self.assertEqual(self.client.post(self.url, params={'user': 'bob'}, json_body={'pos': 0})[0], 404)
        self.assertEqual(self.client.post(self.url, params={'user': 'alice', 'role': 'writer'}, json_body={'pos': 0})[0], 404)
        self.assertEqual(self.client.post('/lg/job/%s/delta' % uuid.uuid4(), json_body={})[0], 404)


class Test_DeltaPostLimits(ServerCase):
    flags = LIMITS

    def test_body_over_max_body_is_413(self):
        code, _, data = self.client.post(Surface.create, json_body={'config': {'enabled': True}})
        job = data['job']
        n = self.client.get('/lg/status')[2]['limits']['max_body']
        code, _, err = self.client.post('/lg/job/%s/delta' % job, json_body={'pos': 0, 'meta': 'x' * (n + 1)})
        self.assertEqual(code, 413)
        self.assertEqual(self.client.post('/lg/job/%s/delta' % job, json_body={'pos': 0})[0], 200)


def key(v):
    return {'type': 'a', 'value': v}


def edge(src, tgt, **props):
    return dict({'type': 'e', '$src': key(src), '$tgt': key(tgt)}, **props)


def gone(rec):
    return dict(rec, **{'$delete': True})


def apply(state, items):
    """Applies delta items to a dict of entities by $ID: what a client holding the graph does."""
    for flags, e in items:
        if flags & 4:
            state.pop(e['$ID'], None)
        elif flags & 3:
            state[e['$ID']] = e
    return state


class Test_DeltaStop(ServerCase):
    """`stop` reads the graph as of a txn: forward it ends the delta there, below `pos` it rewinds, undoing txns newest first."""

    SCRIPT = [
        {'nodes': [dict(key('a'), n=1), key('b'), key('c')], 'edges': [edge('a', 'b', w=1)]},
        {'nodes': [dict(key('a'), k=1), key('d')], 'edges': [edge('b', 'c')]},
        {'nodes': [gone(key('b'))]},                                  # takes both of b's edges with it
        {'nodes': [dict(key('c'), k=2)], 'edges': [edge('a', 'd')]},
        {'nodes': [dict(key('b'), again=True)], 'edges': [edge('a', 'b', w=2)]},   # b is born again, under a new id
        {'edges': [gone(edge('a', 'd'))], 'nodes': [dict(key('d'), tags=['x'])]},
        {'nodes': [gone(key('d'))]},
    ]

    def setUp(self):
        super().setUp()
        code, _, data = self.client.post(Surface.create, json_body={'config': {'enabled': True}})
        self.assertEqual(code, 201)
        self.job = data['job']
        self.url = Surface.job(self.job) + '/delta'
        self.marks = []          # the job's next txn after each step of the script
        for body in self.SCRIPT:
            code, _, _ = self.client.post(Surface.manage(self.job), json_body=body)
            self.assertEqual(code, 200)
            self.marks.append(delta(self.client, self.job, pos=10 ** 6)[0]['pos'])

    def read(self, state, pos, stop, limit=None):
        """Follows the cursor to `stop` (0 = the end), applying every page to `state`; returns the last header."""
        for _ in range(100):
            params = {'pos': pos, 'stop': stop}
            if limit:
                params['limit'] = limit
            header, items = delta(self.client, self.job, **params)
            apply(state, items)
            pos = header['pos']
            if not header.get('more'):
                return header
        self.fail('the cursor never reached the bound')

    def test_forward_to_a_txn_is_the_graph_as_it_was(self):
        want = [['a', 'b', 'c'], ['a', 'b', 'c', 'd'], ['a', 'c', 'd'], ['a', 'c', 'd'], ['a', 'b', 'c', 'd'], ['a', 'b', 'c', 'd'],
                ['a', 'b', 'c']]
        for n, mark in enumerate(self.marks):
            state = {}
            header = self.read(state, 0, mark - 1)
            self.assertEqual(header['pos'], mark)
            self.assertEqual(sorted(e['value'] for e in state.values() if e['type'] == 'a'), want[n], n)
        self.assertEqual(self.read({}, 0, 0)['pos'], self.marks[-1])
        self.assertEqual(self.read({}, 0, 10 ** 6)['pos'], self.marks[-1])      # a bound past the end is none

    def test_going_back_reaches_the_same_graph_as_reading_up_to_it(self):
        for limit in (None, 1):
            for hi in self.marks:
                at_hi = {}
                self.read(at_hi, 0, hi - 1)
                for lo in (m for m in [self.marks[0] - 1] + self.marks if m < hi):
                    if lo < 2:
                        continue
                    want = {}
                    want_header = self.read(want, 0, lo - 1)
                    state = dict(at_hi)
                    header = self.read(state, hi, lo - 1, limit)
                    self.assertEqual(state, want, (hi, lo, limit))
                    self.assertEqual((header['pos'], header.get('stamp')), (lo, want_header.get('stamp')), (hi, lo))

    def test_a_deleted_node_and_its_edges_come_back(self):
        before = self.marks[1]           # after the script's second step: b has two edges
        after = self.marks[2]            # b deleted
        state = {}
        self.read(state, 0, after - 1)
        self.assertEqual(sorted(e['value'] for e in state.values() if 'value' in e and e['type'] == 'a'), ['a', 'c', 'd'])
        self.assertEqual(len([e for e in state.values() if e['type'] == 'e']), 0)
        header, items = delta(self.client, self.job, pos=after, stop=before - 1)
        self.assertEqual(header['pos'], before)
        self.assertEqual(sorted(flags for flags, _ in items), [1, 2, 2])
        apply(state, items)
        self.assertEqual(sorted(e['value'] for e in state.values() if e['type'] == 'a'), ['a', 'b', 'c', 'd'])

    def test_what_went_back_is_not_held_so_it_is_dropped(self):
        header, items = delta(self.client, self.job, pos=self.marks[0], stop=self.marks[0] - 1)
        self.assertEqual((header['pos'], items), (self.marks[0], []))
        state = {}
        self.read(state, 0, self.marks[-1] - 1)
        self.read(state, self.marks[-1], self.marks[0] - 1)
        self.assertEqual(sorted(e['value'] for e in state.values() if e['type'] == 'a'), ['a', 'b', 'c'])

    def test_a_small_limit_goes_back_a_txn_at_a_time(self):
        header, _ = delta(self.client, self.job, pos=self.marks[-1], stop=self.marks[0], limit=1)
        self.assertTrue(header['more'])
        self.assertLess(header['pos'], self.marks[-1])
        self.assertGreater(header['pos'], self.marks[0] + 1)

    def test_the_header_names_when_the_state_it_ends_at_was_committed(self):
        stamps = []
        for mark in self.marks:
            header, _ = delta(self.client, self.job, pos=0, stop=mark - 1)
            stamps.append(header['stamp'])
        self.assertEqual(stamps, sorted(stamps))
        self.assertTrue(all(s.endswith('Z') for s in stamps))
        self.assertEqual(delta(self.client, self.job, pos=0)[0]['stamp'], stamps[-1])
        self.assertEqual(delta(self.client, self.job, pos=10 ** 6)[0]['stamp'], stamps[-1])

    def test_wait_has_no_place_with_stop(self):
        for wait in ('true', '1', 'false'):
            code, _, err = self.client.get(self.url, params={'pos': 0, 'stop': 2, 'wait': wait})
            self.assertEqual(code, 400, wait)
            self.assertIn('wait', err['message'])
        code, _, _ = self.client.get(self.url, params={'pos': 0, 'stop': 'x'})
        self.assertEqual(code, 400)
        code, _, body = self.client.post(self.url, json_body={'pos': self.marks[-1], 'stop': self.marks[0] - 1})
        self.assertEqual(code, 200)
        self.assertEqual(body[0]['pos'], self.marks[0])


if __name__ == '__main__':
    unittest.main()
