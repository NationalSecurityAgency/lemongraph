"""How a write's node and edge records name what they write: an edge named by $ID must agree with any endpoints given, a
deleted $ID drops its record only when nothing makes it an error, whatever the order of the items, and a refused record
says why."""
from lgclient import written
from lgserver import ServerCase


def key(value, **more):
    return dict({'type': 't', 'value': value}, **more)


class Test_Records(ServerCase):
    def setUp(self):
        super().setUp()
        self.job = self.make_job({'chains': [[key('a'), {'type': 'e'}, key('b'), {'type': 'e'}, key('c')]],
                                  'nodes': [key('dead'), key('dead2')]})
        nodes, edges = self.graph()
        self.ab = next(e['$ID'] for e in edges if (e['$srcID'], e['$tgtID']) == (nodes['a']['$ID'], nodes['b']['$ID']))
        self.dead, self.dead2 = nodes['dead']['$ID'], nodes['dead2']['$ID']
        self.assertEqual(self.post({'nodes': [key('dead', **{'$delete': True}), key('dead2', **{'$delete': True})]})[0], 200)

    def post(self, body, path=''):
        return self.client.post(self.manage_url(self.job) + path, json_body=body)

    def graph(self):
        g = self.client.get(self.job_url(self.job))[2]
        return {n['value']: n for n in g['nodes']}, g['edges']

    def edge(self, eid):
        return next(e for e in self.graph()[1] if e['$ID'] == eid)

    def refused(self, body, code, what, path=''):
        before = self.graph()
        got, _, err = self.post(body, path)
        self.assertEqual(got, code, (body, err))
        self.assertIn(what, err['message'], body)
        self.assertEqual(self.graph(), before, body)    # nothing of a refused body is written

    def test_an_edge_by_id_must_agree_with_the_endpoints_given(self):
        ab = self.ab
        # the edge's own endpoints, by key or by $ID, in an edge record or as a chain's neighbors: written
        self.assertEqual(self.post({'edges': [{'$ID': ab, '$src': key('a'), '$tgt': key('b'), 'w': 1}]})[0], 200)
        a = self.graph()[0]['a']['$ID']
        self.assertEqual(self.post({'edges': [{'$ID': ab, '$src': {'$ID': a}, 'w': 2}]})[0], 200)
        self.assertEqual(self.post({'chains': [[key('a'), {'$ID': ab, 'w': 3}, key('b')]]})[0], 200)
        self.assertEqual(self.edge(ab)['w'], 3)
        # other endpoints: refused, and an endpoint the record would have created is not
        self.refused({'edges': [{'$ID': ab, '$src': key('zz', color='red'), '$tgt': key('b'), 'w': 9}]}, 400, 'source is not the one given')
        self.refused({'edges': [{'$ID': ab, '$tgt': key('c'), 'w': 9}]}, 400, 'target is not the one given')
        self.refused({'edges': [{'$ID': ab, '$src': {'$ID': self.dead}, 'w': 9}]}, 400, 'source is not the one given')
        self.refused({'chains': [[key('b1'), {'$ID': ab, 'w': 9}, key('b2')]]}, 400, 'source is not the one given')
        self.refused({'chains': [[key('b'), {'$ID': ab, 'w': 9}, key('a')]]}, 400, 'is not the one given')    # reversed
        # an endpoint's own $updateID is checked
        self.refused({'edges': [{'$ID': ab, '$src': {'$ID': a, '$updateID': 999}, 'w': 9}]}, 409, 'has changed')
        # a deletion by $ID with the wrong endpoints is refused too
        self.refused({'edges': [{'$ID': ab, '$src': key('c'), '$delete': True}]}, 400, 'source is not the one given')

    def test_a_deleted_endpoint_under_the_edges_own_update_id_is_a_conflict(self):
        edge = {'type': 'x', '$updateID': 0, '$src': {'$ID': self.dead}, '$tgt': key('b')}
        self.refused({'edges': [edge]}, 409, "edge's $src names a deleted node")
        self.refused({'edges': [dict(edge, **{'$src': key('b'), '$tgt': {'$ID': self.dead}})]}, 409, "edge's $tgt")
        self.refused({'chains': [[{'$ID': self.dead}, {'type': 'x', '$updateID': 0}, key('b')]]}, 409, 'deleted node')
        self.refused({'chains': [[key('b'), {'type': 'x', '$updateID': 0}, {'$ID': self.dead}]]}, 409, 'deleted node')
        # without one it is dropped and counted, as before
        del edge['$updateID']
        code, _, answer = self.post({'edges': [edge]})
        self.assertEqual((code, written(answer)), (200, {'skipped': 1}))

    def test_an_error_wins_over_a_drop_in_any_order(self):
        dead, cond = {'$ID': self.dead}, {'$ID': self.dead2, '$updateID': 4}
        for items in ([dead, {'type': 'x'}, cond], [cond, {'type': 'x'}, dead]):
            self.refused({'chains': [items]}, 409, 'no such live node')
        for items in ([dead, {'type': 'x'}, 5], [5, {'type': 'x'}, dead]):
            self.refused({'chains': [items]}, 400, 'must be an object')
        for src, tgt in ((dead, cond), (cond, dead)):
            self.refused({'edges': [{'type': 'x', '$src': src, '$tgt': tgt}]}, 409, 'no such live node')
        for src, tgt in ((dead, 5), (5, dead)):
            self.refused({'edges': [{'type': 'x', '$src': src, '$tgt': tgt}]}, 400, 'must be an object')

    def test_refusals_say_why(self):
        for body, what in (
                ({'nodes': [{'type': 't'}]}, 'needs its key field "value"'),
                ({'nodes': [key(5)]}, 'key field "value" must be a string'),
                ({'edges': [{'type': 'x', '$src': key('a')}]}, 'needs $src and $tgt'),
                ({'nodes': {}}, 'nodes must be an array'),
                ({'edges': [5]}, 'an edge record must be an object'),
                ({'chains': [[key('a'), {'type': 'x'}]]}, 'a chain is an array'),
                ({'chains': [key('a')]}, 'a chain is an array'),
                ({'meta': []}, 'meta must be an object'),
                ({'config': {'priority': 300}}, 'priority must be an integer'),
                ({'config': {'enabled': 'yes'}}, 'enabled must be true or false'),
                ({'config': {'paused': 1}}, 'paused must be true or false')):
            self.refused(body, 400, what)
        self.refused({'nodes': [key(5)]}, 400, 'must be a string', path='/data')    # the data route says the same

    def test_a_key_the_field_cannot_hold_is_refused_on_every_path(self):
        for body in ({'nodes': [key(5)]},
                     {'nodes': [key(5, **{'$updateID': 1})]},
                     {'nodes': [key(5, **{'$delete': True})]},
                     {'edges': [{'type': 'e', '$src': key(5), '$tgt': key('b'), '$delete': True}]},
                     {'edges': [{'type': 'e', 'value': True, '$src': key('a'), '$tgt': key('b')}]}):
            self.refused(body, 400, 'must be a string', )

    def test_a_long_spelling_of_a_depth_is_a_number(self):
        code, _, err = self.client.post(self.manage_url(self.job), body=b'{"nodes":[{"type":"t","value":"a","$depth":0.' + b'0' * 70 + b'}]}',
                                        headers={'Content-Type': 'application/json'})
        self.assertEqual(code, 200, err)
        self.assertEqual(self.graph()[0]['a']['$depth'], 0)

    def test_an_equal_value_in_another_spelling_changes_nothing(self):
        self.assertEqual(self.post({'meta': {'t': [0, 1]}})[0], 200)
        pos = self.client.get(self.job_url(self.job, 'delta'))[2][0]['pos']
        code, _, raw = self.client.post(self.manage_url(self.job), body=b'{"meta":{"t":[-0,0.1e1]}}', headers={'Content-Type': 'application/json'})
        self.assertEqual(code, 200, raw)
        head = self.client.get(self.job_url(self.job, 'delta'))[2][0]
        self.assertEqual((head['pos'], self.client.get(self.job_url(self.job, 'meta'))[2]['t']), (pos, [0, 1]))
