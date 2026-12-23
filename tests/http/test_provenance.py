"""Property provenance: which transactions wrote what a value, a nested member or a set entry holds, and which task result,
adapter and adapter instance each came from (GET /lg/job/{id}/provenance)."""
import json

from lgclient import rows, task_path
from lgserver import ServerCase


class Test_Provenance(ServerCase):
    def setUp(self):
        super().setUp()
        body = {'adapters': {'FOO': {'query': 'n()', 'limit': 1, 'autotask': False}},
                'nodes': [{'type': 'a', 'value': 'w', 'o': {'a': 1, 'b': 2}, 'tags': ['x', 'y']}]}
        self.job = self.make_job(body)
        self.base = '/lg/job/' + self.job
        self.manage = '/lg/manage/job/' + self.job
        code, _, q = self.client.post(self.base + '/query', json_body={'query': "n(value='w')"})
        self.assertEqual(code, 200)
        self.node = q[1][0]['$ID']

    def prov(self, path, expect=200, **params):
        """The answer for one path, the target's fields merged into the top level's."""
        code, _, data = self.client.get(self.base + '/provenance', params=dict(params, record=self.node, path=json.dumps(path)))
        self.assertEqual(code, expect, data)
        if code != 200:
            return data
        self.assertEqual(len(data['targets']), 1)
        return dict(data, **data['targets'][0])

    def targets(self, *paths, record=None, **params):
        """The answer for several paths (each a property name, or an array sent as JSON); every property when there are none."""
        q = {'record': self.node if record is None else record, 'path': [p if isinstance(p, str) else json.dumps(p) for p in paths]}
        code, _, data = self.client.get(self.base + '/provenance', params=dict(params, **q))
        self.assertEqual(code, 200, data)
        return data

    def result(self, body, instance=None):
        """An adapter claims a task and reports `body`; returns the claimed task and the report row it left."""
        code, _, _ = self.client.post('/lg/manage/job/%s/adapters/FOO/inject' % self.job, json_body={'query': 'n()'})
        self.assertIn(code, (200, 201, 202))
        params = {'timeout': 60}
        if instance:
            params['instance'] = instance
        code, _, claimed = self.client.post('/lg/adapter/FOO', params=params)
        self.assertEqual(code, 200)
        task = claimed[0]['task']
        code, _, _ = self.client.post(task_path(claimed[0]), json_body=body)
        self.assertEqual(code, 200)
        code, _, audit = self.client.get(self.base + '/audit', params={'task': task})
        self.assertEqual(code, 200)
        return task, rows(audit)[-1]

    def test_names_the_txn_task_adapter_and_instance(self):
        created = self.prov(['o', 'a'])
        self.assertEqual((created['record'], created['owner'], created['path'], created['exists'], created['atoms']),
                         (self.node, 'node', ['o', 'a'], True, 1))
        self.assertEqual(len(created['txns']), 1)
        first = created['txns'][0]
        self.assertEqual(first['atoms'], 1)
        self.assertEqual(first['sample'], [{'path': [], 'value': 1}])
        self.assertNotIn('report', first)           # the job's creation was no task's result

        task, row = self.result({'nodes': [{'type': 'a', 'value': 'w', 'o': {'b': 3}}]}, instance='host-a:1')
        got = self.prov(['o', 'b'])
        self.assertEqual(got['atoms'], 1)
        self.assertEqual([t['txn'] for t in got['txns']], [row['pos_before']])
        rep = got['txns'][0]['report']
        self.assertEqual((rep['seq'], rep['task'], rep['adapter'], rep['instance']), (row['seq'], task, 'FOO', 'host-a:1'))
        self.assertEqual(rep['pos_before'], row['pos_before'])
        self.assertTrue(got['txns'][0]['stamp'].endswith('Z'))
        # the member nobody touched still comes from the creation
        self.assertEqual(self.prov(['o', 'a'])['txns'], created['txns'])

    def test_a_report_without_an_instance_has_none(self):
        task, row = self.result({'nodes': [{'type': 'a', 'value': 'w', 'o': {'c': 4}}]})
        rep = self.prov(['o', 'c'])['txns'][0]['report']
        self.assertEqual(rep['task'], task)
        self.assertNotIn('instance', rep)

    def test_the_whole_property_and_set_members(self):
        whole = self.prov(['o'])
        self.assertEqual((whole['atoms'], [t['atoms'] for t in whole['txns']]), (2, [2]))
        self.assertEqual(whole['txns'][0]['sample'], [{'path': ['a'], 'value': 1}, {'path': ['b'], 'value': 2}])
        self.result({'nodes': [{'type': 'a', 'value': 'w', 'tags': ['z']}]}, instance='host-b:2')
        tags = self.prov(['tags'])
        self.assertEqual(tags['atoms'], 3)
        self.assertEqual([t['atoms'] for t in tags['txns']], [2, 1])
        self.assertEqual(tags['txns'][1]['sample'], [{'path': [], 'member': 'z'}])
        self.assertEqual(tags['txns'][1]['report']['instance'], 'host-b:2')
        self.assertNotIn('report', tags['txns'][0])
        one = self.prov(['tags', 'z'])
        self.assertEqual([t['txn'] for t in one['txns']], [tags['txns'][1]['txn']])

    def test_sample_lists_more_atoms_per_txn(self):
        members = ['m%02d' % i for i in range(20)]
        self.result({'nodes': [{'type': 'a', 'value': 'w', 'tags': members}]})
        added = self.prov(['tags'])['txns'][-1]
        self.assertEqual(added['atoms'], 20)
        self.assertEqual(len(added['sample']), 8)                      # the default
        for n, want in ((3, 3), (20, 20), (50000, 20)):
            got = self.prov(['tags'], sample=n)['txns'][-1]
            self.assertEqual((got['atoms'], len(got['sample'])), (20, want))
        every = self.prov(['tags'], sample=50000)['txns'][-1]['sample']
        self.assertEqual(sorted(a['member'] for a in every), members)
        self.assertEqual(len(self.prov(['tags'], sample=0)['txns'][-1]['sample']), 8)
        self.prov(['tags'], expect=400, sample='x')

    def test_as_of_a_txn(self):
        before = self.prov(['o', 'b'])['txns'][0]['txn']
        _, row = self.result({'nodes': [{'type': 'a', 'value': 'w', 'o': {'b': 3}}]})
        now = self.prov(['o', 'b'])
        self.assertEqual([t['txn'] for t in now['txns']], [row['pos_before']])
        then = self.prov(['o', 'b'], stop=row['pos_before'] - 1)
        self.assertEqual([t['txn'] for t in then['txns']], [before])
        self.assertEqual(then['stop'], row['pos_before'] - 1)
        self.assertNotIn('stop', now)

    def test_a_target_that_is_not_there(self):
        gone = self.prov(['o', 'nope'])
        self.assertEqual((gone['exists'], gone['atoms'], gone['txns']), (False, 0, []))
        self.assertNotIn('ended', gone)
        created = self.prov(['o', 'a'])['txns'][0]['txn']
        code, _, _ = self.client.post(self.manage + '/data', json_body={'nodes': [{'type': 'a', 'value': 'w', '$delete': [['o', 'a']]}]})
        self.assertEqual(code, 200)
        out = self.prov(['o', 'a'])
        self.assertEqual((out['exists'], out['txns']), (False, []))
        self.assertGreater(out['ended'], created)
        then = self.prov(['o', 'a'], stop=created)
        self.assertEqual((then['exists'], [t['txn'] for t in then['txns']]), (True, [created]))

    def test_bad_requests(self):
        for path in ([], [1], ['o', 1, 'x'], ['o', ['x']], ['o', {'x': 1}]):
            code, _, err = self.client.get(self.base + '/provenance', params={'record': self.node, 'path': json.dumps(path)})
            self.assertEqual(code, 400, path)
            self.assertIn('path', err['message'])
        code, _, _ = self.client.get(self.base + '/provenance', params={'record': self.node, 'path': '['})
        self.assertEqual(code, 400)
        code, _, _ = self.client.get(self.base + '/provenance', params={'record': self.node, 'path': ['o', '[1]']})
        self.assertEqual(code, 400)   # one bad path refuses the request
        code, _, _ = self.client.get(self.base + '/provenance', params={})
        self.assertEqual(code, 400)
        code, _, _ = self.client.get(self.base + '/provenance', params={'record': 999999, 'path': '["o"]'})
        self.assertEqual(code, 404)
        code, _, _ = self.client.get(self.base + '/provenance', params={'record': 999999})
        self.assertEqual(code, 404)
        code, _, _ = self.client.get('/lg/job/00000000-0000-4000-8000-000000000000/provenance', params={'record': 1, 'path': '["o"]'})
        self.assertEqual(code, 404)

    def test_several_paths_in_the_order_given(self):
        got = self.targets('tags', ['o', 'b'], 'o')
        self.assertEqual((got['record'], got['owner']), (self.node, 'node'))
        self.assertEqual([t['path'] for t in got['targets']], [['tags'], ['o', 'b'], ['o']])
        self.assertEqual([t['atoms'] for t in got['targets']], [2, 1, 2])
        self.assertEqual(self.targets(['o', 'a'], 'tags')['targets'][0]['txns'], self.prov(['o', 'a'])['txns'])
        # the same path twice is two targets, and a name that is not a property is a target that is not there
        dup = self.targets('o', 'o', 'nope')['targets']
        self.assertEqual([t['exists'] for t in dup], [True, True, False])

    def test_no_path_is_every_property(self):
        got = self.targets()
        self.assertEqual([t['path'] for t in got['targets']], [['o'], ['tags']])
        self.assertEqual([t['atoms'] for t in got['targets']], [2, 2])
        self.assertTrue(all(t['exists'] for t in got['targets']))
        self.assertEqual(got['targets'][0], self.targets('o')['targets'][0])

    def test_no_path_as_of_a_txn_lists_what_was_there(self):
        before = self.targets()['targets'][0]['txns'][0]['txn']
        self.result({'nodes': [{'type': 'a', 'value': 'w', 'later': 1}]})
        self.assertEqual([t['path'] for t in self.targets()['targets']], [['o'], ['tags'], ['later']])   # first-seen order
        then = self.targets(stop=before)
        self.assertEqual([t['path'] for t in then['targets']], [['o'], ['tags']])
        self.assertEqual(then['stop'], before)

    def test_a_record_with_no_properties_has_no_targets(self):
        code, _, _ = self.client.post(self.manage + '/data', json_body={'nodes': [{'type': 'a', 'value': 'bare'}]})
        self.assertEqual(code, 200)
        code, _, q = self.client.post(self.base + '/query', json_body={'query': "n(value='bare')"})
        bare = q[1][0]['$ID']
        got = self.targets(record=bare)
        self.assertEqual((got['owner'], got['targets']), ('node', []))
        self.assertEqual(self.targets('p', record=bare)['targets'][0]['exists'], False)

    def test_too_many_targets(self):
        paths = ['p%d' % i for i in range(256)]
        self.assertEqual(len(self.targets(*paths)['targets']), 256)
        code, _, err = self.client.get(self.base + '/provenance', params={'record': self.node, 'path': paths + ['one more']})
        self.assertEqual(code, 413)
        self.assertIn('too large', err['message'])

    def test_an_edge(self):
        code, _, data = self.client.post(self.manage + '/data', json_body={'nodes': [{'type': 'a', 'value': 'v'}],
                                         'edges': [{'type': 'e', '$src': {'type': 'a', 'value': 'w'}, '$tgt': {'type': 'a', 'value': 'v'},
                                                    'p': {'k': 1}}]})
        self.assertEqual(code, 200)
        code, _, q = self.client.post(self.base + '/query', json_body={'query': 'e()'})
        eid = q[1][0]['$ID']
        code, _, got = self.client.get(self.base + '/provenance', params={'record': eid, 'path': '["p","k"]'})
        self.assertEqual(code, 200)
        self.assertEqual((got['owner'], got['targets'][0]['atoms']), ('edge', 1))
        code, _, got = self.client.get(self.base + '/provenance', params={'record': eid})
        self.assertEqual((code, got['owner'], [t['path'] for t in got['targets']]), (200, 'edge', [['p']]))

    def test_created_names_the_txn_that_made_the_record(self):
        first = self.targets()['created']
        self.assertEqual(set(first), {'txn', 'stamp'})       # the job's creation was no task's result
        self.assertTrue(first['stamp'].endswith('Z'))
        self.assertEqual(first['txn'], self.prov(['o', 'a'])['txns'][0]['txn'])
        # a later result that rewrites a property does not become the creator
        self.result({'nodes': [{'type': 'a', 'value': 'w', 'o': {'a': 9}}]})
        self.assertEqual(self.targets()['created'], first)
        # a node a result makes carries that result
        task, row = self.result({'nodes': [{'type': 'a', 'value': 'made', 'p': 1}]}, instance='host-c:3')
        code, _, q = self.client.post(self.base + '/query', json_body={'query': "n(value='made')"})
        made = self.targets(record=q[1][0]['$ID'])['created']
        self.assertEqual((made['txn'], made['report']['task'], made['report']['adapter'], made['report']['instance']),
                         (row['pos_before'], task, 'FOO', 'host-c:3'))
        # an edge too; as of its own txn, or once deleted, the record still names its maker, and before it there is no record
        code, _, _ = self.client.post(self.manage + '/data', json_body={'edges': [{'type': 'e', '$src': {'type': 'a', 'value': 'w'}, '$tgt': {'type': 'a', 'value': 'made'}}]})
        code, _, q = self.client.post(self.base + '/query', json_body={'query': 'e()'})
        eid = q[1][0]['$ID']
        got = self.targets(record=eid)
        self.assertEqual((got['owner'], 'report' in got['created']), ('edge', False))
        self.assertEqual(self.targets(record=eid, stop=got['created']['txn'])['created'], got['created'])
        code, _, err = self.client.get(self.base + '/provenance', params={'record': eid, 'stop': got['created']['txn'] - 1})
        self.assertEqual((code, err['error']), (404, 'NOT_FOUND'))
        code, _, _ = self.client.post(self.manage + '/data', json_body={'edges': [{'$ID': eid, '$delete': True}]})
        self.assertEqual(self.targets(record=eid)['created'], got['created'])

    def test_graph_meta(self):
        code, _, _ = self.client.post(self.base.replace('/lg/job/', '/lg/manage/job/') + '/meta', json_body={'owner': 'ann', 'o': {'a': 1}})
        self.assertEqual(code, 200)
        code, _, pos = self.client.get(self.base + '/delta', params={'pos': 10 ** 6})
        before = pos[0]['pos'] - 1
        code, _, _ = self.client.post(self.base.replace('/lg/job/', '/lg/manage/job/') + '/meta', json_body={'o': {'b': 2}})
        self.assertEqual(code, 200)
        got = self.targets('meta', record=0)
        self.assertEqual((got['record'], got['owner']), (0, 'graph'))
        self.assertNotIn('created', got)
        self.assertEqual([t['path'] for t in got['targets']], [['meta']])
        meta = got['targets'][0]
        self.assertEqual((meta['exists'], meta['atoms'], [t['atoms'] for t in meta['txns']]), (True, 3, [2, 1]))
        self.assertEqual(self.targets(record=0)['targets'], got['targets'])                 # no path: whatever the graph has
        deep = self.targets(['meta', 'o', 'b'], record=0)['targets'][0]
        self.assertEqual([t['txn'] for t in deep['txns']], [meta['txns'][1]['txn']])
        then = self.targets(['meta', 'o', 'b'], record=0, stop=before)['targets'][0]
        self.assertEqual((then['exists'], then['txns']), (False, []))
        self.assertEqual(self.targets(record=0, stop=before)['targets'][0]['atoms'], 2)
        for bad in ('$config', 'roles', ['meta2']):
            code, _, _ = self.client.get(self.base + '/provenance', params={'record': 0, 'path': json.dumps(bad) if isinstance(bad, list) else bad})
            self.assertEqual(code, 400, bad)

    def test_a_graph_without_meta_has_no_targets(self):
        job = self.make_job(nodes=[{'type': 'a', 'value': 'x'}])
        got = self.client.get('/lg/job/%s/provenance' % job, params={'record': 0})
        self.assertEqual((got[0], got[2]['owner'], got[2]['targets']), (200, 'graph', []))
        got = self.client.get('/lg/job/%s/provenance' % job, params={'record': 0, 'path': 'meta'})
        self.assertEqual(got[2]['targets'][0]['exists'], False)
