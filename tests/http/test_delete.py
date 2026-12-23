"""Deleting through the write path: "$delete": true on a node or edge record, and "$delete": [...] for properties, paths and set entries.
Task results take the same records, so an adapter can delete too."""
from lgclient import task_path, written
from lgserver import ServerCase


def key(value):
    return {'type': 't', 'value': value}


class Test_Delete(ServerCase):
    def setUp(self):
        super().setUp()
        job = self.make_job({
            'config': {'enabled': True}, 'adapters': {'FOO': {'query': 'n()', 'limit': 1}},
            'chains': [[dict(key('a'), p=1, q=2), {'type': 'e', 'w': 3}, key('b'), {'type': 'e'}, key('c')]]})
        self.url = self.job_url(job)

    def post(self, body, url=None):
        return self.client.post(url or self.manage_url(self.url.rsplit('/', 1)[1]), json_body=body)

    def graph(self):
        g = self.client.get(self.url)[2]
        return {n['value']: n for n in g['nodes']}, g['edges']

    def delta(self, pos):
        code, _, body = self.client.get(self.url + '/delta', params={'pos': pos})
        self.assertEqual(code, 200)
        return body[0], body[1:]

    def refused(self, body, what):
        code, _, err = self.post(body)
        self.assertEqual((code, err['error']), (400, 'BAD_ARG'), body)
        self.assertIn(what, err['message'])

    def test_delete_a_node_takes_its_edges(self):
        self.assertEqual(self.post({'nodes': [dict(key('b'), **{'$delete': True})]})[0], 200)
        nodes, edges = self.graph()
        self.assertEqual((sorted(nodes), edges), (['a', 'c'], []))

    def test_delete_an_edge_by_key_or_id(self):
        _, edges = self.graph()
        by_id = {'$ID': edges[0]['$ID'], '$delete': True}
        by_key = {'type': 'e', '$src': key('b'), '$tgt': key('c'), '$delete': True}
        self.assertEqual(self.post({'edges': [by_id, by_key]})[0], 200)
        nodes, edges = self.graph()
        self.assertEqual((sorted(nodes), edges), (['a', 'b', 'c'], []))

    def test_one_request_deletes_a_node_and_its_edge_in_any_order(self):
        _, edges = self.graph()
        self.assertEqual(self.post({'nodes': [dict(key('a'), **{'$delete': True})],
                                    'edges': [{'$ID': edges[0]['$ID'], '$delete': True}]})[0], 200)
        nodes, edges = self.graph()
        self.assertEqual((sorted(nodes), len(edges)), (['b', 'c'], 1))

    def test_missing_targets_are_a_no_op_and_false_is_a_write(self):
        before = self.graph()
        self.assertEqual(self.post({'nodes': [dict(key('nope'), **{'$delete': True})],
                                    'edges': [{'type': 'e', '$src': key('nope'), '$tgt': key('b'), '$delete': True}]})[0], 200)
        self.assertEqual(self.graph(), before)
        self.assertEqual(self.post({'nodes': [dict(key('d'), **{'$delete': False}, k=1)]})[0], 200)
        self.assertEqual(self.graph()[0]['d']['k'], 1)

    def test_recreating_a_key_starts_over(self):
        self.post({'nodes': [dict(key('a'), **{'$delete': True})]})
        self.post({'nodes': [key('a')]})
        node = self.graph()[0]['a']
        self.assertNotIn('p', node)

    def test_refused_deletes_change_nothing(self):
        before = self.graph()
        gone = dict(key('a'), **{'$delete': True})
        self.refused({'nodes': [key('x'), dict(gone, p=9)]}, 'may name its target only')
        self.refused({'nodes': [dict(key('a'), **{'$delete': 'yes'})]}, 'true, false or a list')
        self.refused({'chains': [[gone]]}, 'not to a chain')
        self.refused({'edges': [{'type': 'e', '$src': gone, '$tgt': key('b')}]}, 'not to a chain or a $src/$tgt')
        self.refused({'edges': [{'type': 'e', '$src': gone, '$tgt': key('b'), '$delete': True}]}, 'not on its $src')
        self.refused({'nodes': [key('x'), {'$ID': 99999, '$delete': True}]}, 'no such node')
        self.assertEqual(self.graph(), before)

    def test_a_list_removes_properties(self):
        _, edges = self.graph()
        self.assertEqual(self.post({'nodes': [dict(key('a'), **{'$delete': ['p', 'never set']}, r=5)],
                                    'edges': [{'$ID': edges[0]['$ID'], '$delete': ['w']}]})[0], 200)
        nodes, edges = self.graph()
        self.assertEqual({k: v for k, v in nodes['a'].items() if k in 'pqr'}, {'q': 2, 'r': 5})
        self.assertNotIn('w', edges[0])

    def test_paths_reach_object_members_and_set_entries(self):
        a = key('a')
        self.post({'nodes': [dict(a, cfg={'x': {'y': 1, 'z': 2}, 'w': 3}, tags=['p', 'q', 3])]})
        self.assertEqual(self.post({'nodes': [dict(a, **{'$delete': [['cfg', 'x', 'y'], ['tags', 'q'], ['tags', 3.0]]})]})[0], 200)
        node = self.graph()[0]['a']
        self.assertEqual((node['cfg'], node['tags']), ({'x': {'z': 2}, 'w': 3}, ['p']))
        # absent members and entries are skipped, and an emptied container stays
        self.assertEqual(self.post({'nodes': [dict(a, **{'$delete': [['cfg', 'no', 'y'], ['tags', 'q'], ['tags', 'p', 'z'], ['cfg', 'x', 'z']]})]})[0], 200)
        node = self.graph()[0]['a']
        self.assertEqual((node['cfg'], node['tags']), ({'x': {}, 'w': 3}, ['p']))
        self.assertEqual(self.post({'nodes': [dict(a, **{'$delete': [['cfg', 'x'], ['tags']]})]})[0], 200)
        node = self.graph()[0]['a']
        self.assertEqual((node['cfg'], 'tags' in node), ({'w': 3}, False))

    def test_bad_paths(self):
        a = key('a')
        for bad in ([[]], [[1, 'x']], [['cfg', 1, 'x']], [['cfg', ['x']]], [['cfg', {}]], [True]):
            self.refused({'nodes': [dict(a, **{'$delete': bad})]}, '$delete')
        self.refused({'nodes': [dict(a, **{'$delete': [['type', 'x']]})]}, 'key field')
        self.refused({'nodes': [dict(a, cfg={'k': 1}, **{'$delete': [['cfg', 'k']]})]}, 'both set and named')

    def test_nothing_found_logs_nothing(self):
        pos = self.delta(0)[0]['pos']
        self.assertEqual(self.post({'nodes': [dict(key('a'), **{'$delete': ['nope', ['p', 'x'], ['p', 'x', 'y']]})]})[0], 200)
        self.assertEqual(self.delta(0)[0]['pos'], pos)

    def test_refused_lists(self):
        self.refused({'nodes': [dict(key('a'), **{'$delete': 'p'})]}, '$delete')
        self.refused({'nodes': [dict(key('a'), **{'$delete': [1]})]}, '$delete')
        self.refused({'nodes': [dict(key('a'), **{'$delete': ['type']})]}, 'key field')
        self.refused({'nodes': [dict(key('a'), p=2, **{'$delete': ['p']})]}, 'both set and named')
        code, _, err = self.post({'nodes': [dict(key('a'), **{'$delete': ['p', '$depth']})]})
        self.assertEqual((code, err['error']), (400, 'RESERVED_KEY'))
        self.assertEqual(self.graph()[0]['a']['p'], 1)

    def test_delta_reports_the_deletions(self):
        header, _ = self.delta(0)
        self.post({'nodes': [dict(key('b'), **{'$delete': True})]})
        _, items = self.delta(header['pos'])
        deleted = [e for flags, e in items if flags & 4]
        self.assertEqual(len(deleted), 3)   # the node and both of its edges

    def test_a_task_result_can_delete(self):
        code, _, claimed = self.client.post('/lg/adapter/FOO', params={'timeout': 60})
        self.assertEqual(code, 200)
        body = {'state': 'done', 'nodes': [dict(key('c'), **{'$delete': True}), dict(key('a'), **{'$delete': ['p']})]}
        self.assertEqual(self.post(body, task_path(claimed[0]))[0], 200)
        nodes, edges = self.graph()
        self.assertEqual((sorted(nodes), len(edges), 'p' in nodes['a']), (['a', 'b'], 1, False))

    def test_a_deleted_id_is_skipped_and_counted(self):
        nodes, edges = self.graph()
        b, e = nodes['b']['$ID'], edges[0]['$ID']
        code, _, answer = self.post({'nodes': [dict(key('b'), **{'$delete': True})]})
        self.assertEqual((code, written(answer)), (200, {}))
        # a write by $ID of something deleted, node or edge (the cascade took it), is dropped and counted
        code, _, answer = self.post({'nodes': [{'$ID': b, 'k': 1}, key('fresh')], 'edges': [{'$ID': e, 'w': 9}]})
        self.assertEqual((code, written(answer)), (200, {'skipped': 2}))
        nodes, _ = self.graph()
        self.assertEqual((sorted(nodes), 'k' in nodes.get('b', {})), (['a', 'c', 'fresh'], False))
        # repeating a delete by $ID is safe, a chain that names a deleted $ID is dropped whole
        self.assertEqual(written(self.post({'nodes': [{'$ID': b, '$delete': True}],
                                    'chains': [[key('x1'), {'type': 'e'}, {'$ID': b}]]})[2]), {'skipped': 2})
        self.assertNotIn('x1', self.graph()[0])
        # by key it is created again, and the old $ID stays dead
        self.assertEqual(written(self.post({'nodes': [key('b')]})[2]), {})
        code, _, answer = self.post({'nodes': [{'$ID': b, 'k': 1}]})
        self.assertEqual((code, written(answer)), (200, {'skipped': 1}))
        self.assertNotIn('k', self.graph()[0]['b'])
        self.assertNotEqual(self.graph()[0]['b']['$ID'], b)

    def test_a_task_result_skips_a_deleted_id_and_applies_the_rest(self):
        b = self.graph()[0]['b']['$ID']
        self.post({'nodes': [dict(key('b'), **{'$delete': True})]})
        code, _, claimed = self.client.post('/lg/adapter/FOO', params={'timeout': 60})
        self.assertEqual(code, 200)
        code, _, answer = self.post({'state': 'done', 'nodes': [{'$ID': b, 'k': 1}, dict(key('found'), k=2)]},
                                    task_path(claimed[0]))
        self.assertEqual((code, written(answer)), (200, {'skipped': 1}))
        self.assertEqual(self.graph()[0]['found']['k'], 2)
