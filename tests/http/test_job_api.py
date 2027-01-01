"""The /lg/job API (new surface only) and the verb rules decided for the lg-lite routes."""
import unittest
import uuid

from lgclient import chains, head, rows
from lgserver import ServerCase

ROLES = {'alice': ['reader']}

DEFAULT_KEYS = {'nodes': [{'name': 'type', 'type': 'string', 'nullable': False}, {'name': 'value', 'type': 'string', 'nullable': False}],
                'edges': [{'name': 'type', 'type': 'string', 'nullable': False}, {'name': 'value', 'type': 'string', 'nullable': True}]}


def next_txn(client, job):
    """The next transaction id of the job, as the delta header reports it."""
    return client.get('/lg/job/%s/delta' % job, params={'pos': 0})[2][0]['pos']


class Test_JobLifecycle(ServerCase):
    def test_create_returns_location_and_id(self):
        code, headers, data = self.client.post('/lg/manage/job', json_body={})
        self.assertEqual(code, 201)
        job = data['job']
        uuid.UUID(job)
        self.assertEqual(headers['location'], '/lg/job/%s' % job)

    def test_keys_schema(self):
        c = self.client
        job = self.make_job({'config': {'enabled': True}, 'nodes': [{'type': 'a', 'value': '1'}]})
        self.assertEqual(c.get('/lg/job/%s/status' % job)[2]['keys'], DEFAULT_KEYS)
        self.assertEqual(c.get('/lg/job/%s' % job)[2]['keys'], DEFAULT_KEYS)
        self.assertEqual(c.get('/lg/job/%s/status' % self.make_job(keys={}))[2]['keys'], DEFAULT_KEYS)
        # clone inherits
        code, _, copy = c.post('/lg/manage/job/%s/clone' % job, json_body={})
        self.assertEqual(code, 201)
        self.assertEqual(c.get('/lg/job/%s/status' % copy['job'])[2]['keys'], DEFAULT_KEYS)
        # malformed schemas are refused at creation
        for bad in (7, [], {'nodes': []}, {'nodes': [{'name': 'a'}]}, {'nodes': [{'name': '$ID', 'type': 'string'}]},
                    {'edges': [{'name': 'a', 'type': 'string'}, {'name': 'a', 'type': 'string'}]}):
            code, _, err = c.post('/lg/manage/job', json_body={'keys': bad})
            self.assertEqual((code, err['error']), (400, 'BAD_ARG'), bad)
        # the schema is fixed at creation
        code, _, err = c.post('/lg/manage/job/%s' % job, json_body={'keys': {}})
        self.assertEqual((code, err['error']), (400, 'BAD_ARG'))

    def test_custom_keys(self):
        c = self.client
        keys = {'nodes': [{'name': 'name', 'type': 'string'}, {'name': 'ver', 'type': 'number', 'nullable': True},
                          {'name': 'ok', 'type': 'boolean', 'nullable': True}],
                'edges': [{'name': 'kind', 'type': 'string', 'nullable': False}, {'name': 'w', 'type': 'number'}]}
        body = {'keys': keys, 'config': {'enabled': True},
                'nodes': [{'name': 'a', 'ver': 1.0, 'ok': True, 'size': 5}, {'name': 'a', 'ver': 1, 'ok': True, 'color': 'red'}, {'name': 'b'}],
                'edges': [{'$src': {'name': 'a', 'ver': 1, 'ok': True}, '$tgt': {'name': 'b'}, 'kind': 'k', 'w': 2, 'rank': 3},
                          {'$src': {'name': 'a', 'ver': 1e0, 'ok': True}, '$tgt': {'name': 'b'}, 'kind': 'k', 'w': 2.0}]}
        job = self.make_job(body)
        code, _, got = c.get('/lg/job/%s' % job)
        self.assertEqual(code, 200)
        self.assertEqual(got['keys']['nodes'][1], {'name': 'ver', 'type': 'number', 'nullable': True})
        nodes = {n['name']: n for n in got['nodes']}
        self.assertEqual((len(got['nodes']), len(got['edges'])), (2, 1))
        self.assertEqual((nodes['a']['ver'], nodes['a']['ok'], nodes['a']['size'], nodes['a']['color']), (1, True, 5, 'red'))
        self.assertEqual((nodes['b']['ver'], nodes['b']['ok']), (None, None))
        edge = got['edges'][0]
        self.assertEqual((edge['kind'], edge['w'], edge['rank']), ('k', 2, 3))
        for n in got['nodes']:
            self.assertNotIn('type', n)
            self.assertNotIn('value', n)
        # the default schema's names are not fields here, and a wrong field kind refuses the whole body
        for bad in ({'nodes': [{'type': 't', 'value': 'v'}]}, {'nodes': [{'name': 7}]}, {'nodes': [{'name': 'q', 'ver': '1'}]},
                    {'nodes': [{'name': 'q', 'ok': 1}]}, {'nodes': [{'ver': 1}]},
                    {'edges': [{'$src': {'name': 'a'}, '$tgt': {'name': 'b'}, 'kind': None}]}):
            code, _, err = c.post('/lg/manage/job/%s' % job, json_body=bad)
            self.assertEqual((code, err['error']), (400, 'BAD_ARG'), bad)
        self.assertEqual(len(c.get('/lg/job/%s' % job)[2]['nodes']), 2)
        # the same identity again changes nothing; a different spelling of the number is the same node
        code, _, _ = c.post('/lg/manage/job/%s' % job, json_body={'nodes': [{'name': 'a', 'ver': 10e-1, 'ok': True}]})
        self.assertEqual(code, 200)
        self.assertEqual(len(c.get('/lg/job/%s' % job)[2]['nodes']), 2)
        # LGQL addresses the job's own key fields by name
        code, _, got_q = c.post('/lg/job/%s/query' % job, json_body={'query': "n(name='a', ver=1.0)->e(kind='k', w=2)->n(name='b', ver=null)"})
        self.assertEqual(code, 200)
        self.assertEqual([[x['$ID'] for x in ch] for ch in chains(got_q)], [[nodes['a']['$ID'], got['edges'][0]['$ID'], nodes['b']['$ID']]])
        code, _, err = c.post('/lg/job/%s/query' % job, json_body={'query': "n($type='a')"})
        self.assertEqual((code, err['error']), (400, 'PARSE'))
        # clone and dump/restore keep the schema and the data
        code, _, copy = c.post('/lg/manage/job/%s/clone' % job, json_body={})
        self.assertEqual(code, 201)
        got2 = c.get('/lg/job/%s' % copy['job'])[2]
        self.assertEqual(got2['keys'], got['keys'])
        self.assertEqual(sorted(n['name'] for n in got2['nodes']), ['a', 'b'])
        code, _, raw = c.get('/lg/manage/job/%s/dump' % job, raw=True)
        self.assertEqual(code, 200)
        other = str(uuid.uuid4())
        code, _, _ = c.request('PUT', '/lg/manage/job/%s/restore' % other, body=raw, headers={'Content-Type': 'application/json'})
        self.assertEqual(code, 201)
        got3 = c.get('/lg/job/%s' % other)[2]
        self.assertEqual(got3['keys'], got['keys'])
        self.assertEqual(sorted(n['name'] for n in got3['nodes']), ['a', 'b'])
        self.assertEqual(got3['edges'][0]['kind'], 'k')

    def test_put_with_chosen_id(self):
        job = str(uuid.uuid4())
        code, headers, data = self.client.request('PUT', '/lg/manage/job/%s' % job, json_body={})
        self.assertEqual(code, 201)
        code, _, _ = self.client.get('/lg/job/%s' % job)
        self.assertEqual(code, 200)

    def test_empty_job_content(self):
        job = self.make_job({})
        code, _, body = self.client.get('/lg/job/%s' % job)
        self.assertEqual(code, 200)
        self.assertEqual((body['nodes'], body['edges']), ([], []))

    def test_put_rejects_non_uuid_id(self):
        code, _, _ = self.client.request('PUT', '/lg/manage/job/not-a-uuid', json_body={})
        self.assertEqual(code, 400)

    def test_head_get_list_delete(self):
        c = self.client
        job = self.make_job({'nodes': [{'type': 'a', 'value': '1'}]})

        code, _, _ = c.request('HEAD', '/lg/job/%s' % job)
        self.assertEqual(code, 200)
        code, _, body = c.get('/lg/job/%s' % job)
        self.assertEqual(code, 200)
        self.assertEqual([n['value'] for n in body['nodes']], ['1'])

        code, _, listing = c.get('/lg/job')
        self.assertEqual(code, 200)
        self.assertIn(job, [j if isinstance(j, str) else j.get('job') for j in listing])

        code, _, _ = c.delete('/lg/manage/job/%s' % job)
        self.assertEqual(code, 204)
        code, _, _ = c.get('/lg/job/%s' % job)
        self.assertEqual(code, 404)
        code, _, _ = c.delete('/lg/manage/job/%s' % job)
        self.assertEqual(code, 404)

    def test_unknown_job_is_404(self):
        for path in ('/lg/job/%s', '/lg/job/%s/status', '/lg/job/%s/delta'):
            code, _, _ = self.client.get(path % uuid.uuid4())
            self.assertEqual(code, 404, path)

    def test_status_is_cheap_summary(self):
        c = self.client
        job = self.make_job({'meta': {'name': 'x', 'n': 1}, 'config': {'priority': 9}, 'nodes': [{'type': 'a', 'value': '1'}]})
        code, _, st = c.get('/lg/job/%s/status' % job)
        self.assertEqual(code, 200)
        self.assertEqual(set(st), {'job', 'created', 'modified', 'size', 'nodes', 'edges', 'boundary', 'pos', 'enabled',
                                   'paused', 'priority', 'keys'})
        self.assertEqual((st['nodes'], st['enabled'], st['paused'], st['priority']), (1, True, False, 9))
        self.assertEqual(st['pos'], head(c.get('/lg/job/%s/query' % job, params={'query': 'n()'})[2])['pos'])
        # the pos a read gives is the one a conditional write takes
        code, _, w = c.post('/lg/manage/job/%s' % job, params={'if_pos': st['pos']}, json_body={'nodes': [{'type': 'a', 'value': '2'}]})
        self.assertEqual(code, 200)
        self.assertEqual(c.get('/lg/job/%s/status' % job)[2]['pos'], w['pos'])
        self.assertEqual(c.post('/lg/job/%s/paused' % job, json_body={'paused': True})[0], 200)
        self.assertTrue(c.get('/lg/job/%s/status' % job)[2]['paused'])
        code, _, st = c.get('/lg/job/%s/status' % job, params={'meta': ['name', 'nope']})
        self.assertEqual((code, st['meta']), (200, {'name': 'x'}))

    def test_whole_job_has_pos_and_head_reads_no_graph(self):
        c = self.client
        job = self.make_job({'nodes': [{'type': 'a', 'value': '1'}]})
        code, _, body = c.get('/lg/job/%s' % job)
        self.assertEqual(code, 200)
        self.assertEqual(body['pos'], c.get('/lg/job/%s/status' % job)[2]['pos'])
        self.assertEqual(c.request('HEAD', '/lg/job/%s' % job)[0], 200)
        self.assertEqual(c.request('HEAD', '/lg/job/%s' % uuid.uuid4())[0], 404)
        self.assertEqual(c.request('HEAD', '/lg/job/%s' % job, params={'user': 'nobody'})[0], 404)

    def test_merge_in_nodes_edges_chains(self):
        c = self.client
        job = self.job_url(self.make_job())
        code, _, _ = c.post(job.replace('/lg/job/', '/lg/manage/job/'), json_body={
            'nodes': [{'type': 'a', 'value': '1'}],
            'edges': [{'type': 'e', '$src': {'type': 'a', 'value': '1'}, '$tgt': {'type': 'a', 'value': '2'}}],
            'chains': [[{'type': 'a', 'value': '2'}, {'type': 'f'}, {'type': 'a', 'value': '3'}]],
        })
        self.assertIn(code, (200, 204))
        code, _, body = c.get(job)
        self.assertEqual(sorted(n['value'] for n in body['nodes']), ['1', '2', '3'])
        self.assertEqual(sorted(e['type'] for e in body['edges']), ['e', 'f'])


class Test_Clone(ServerCase):
    def make(self, **config):
        c = self.client
        config['enabled'] = True
        job = self.make_job({
            'config': config, 'nodes': [{'type': 'a', 'value': 'seed', '$depth': 0}],
            'adapters': {'FOO': {'query': 'n()'}}})
        c.post('/lg/manage/job/%s' % job, json_body={'nodes': [{'type': 'a', 'value': 'extra'}]})
        return job

    def names(self, job):
        code, _, body = self.client.get('/lg/job/%s' % job)
        self.assertEqual(code, 200)
        return sorted(n['value'] for n in body['nodes'])

    def test_removed_routes(self):
        job = self.make()
        for verb, path in (('get', '/lg/job/%s/seeds'), ('post', '/lg/job/%s/reset')):
            code, _, _ = getattr(self.client, verb)(path % job)
            self.assertIn(code, (404, 405), path)

    def test_clone_mode_must_be_known_and_a_clone_can_be_enabled(self):
        job = self.make()
        code, _, err = self.client.post('/lg/manage/job/%s/clone' % job, json_body={'mode': 'bogus'})
        self.assertEqual(code, 400)
        self.assertIn('mode must be "initial" or "query"', err['message'])
        code, _, data = self.client.post('/lg/manage/job/%s/clone' % job, json_body={'enabled': True})
        self.assertEqual(code, 201)
        self.assertTrue(self.client.get('/lg/manage/job/%s/config' % data['job'])[2]['enabled'])

    def test_initial_clone_is_the_input_only_and_staged(self):
        job = self.make()
        code, headers, data = self.client.post('/lg/manage/job/%s/clone' % job, json_body={})
        self.assertEqual(code, 201)
        clone = data['job']
        self.assertNotEqual(clone, job)
        self.assertEqual(self.names(clone), ['seed'])
        self.assertEqual(self.names(job), ['extra', 'seed'])
        info = self.client.get('/lg/job/%s/status' % clone)[2]
        self.assertEqual(info['boundary'], 2)       # a transaction id: the creating request (1) enabled the source, so its input ends there
        self.assertEqual(info['boundary'], self.client.get('/lg/job/%s/status' % job)[2]['boundary'])
        self.assertEqual(next_txn(self.client, job), 3)       # the creating request, then the extra node
        self.assertEqual(next_txn(self.client, clone), 3)     # the input copied as txn 1, then the clone's own staging txn
        self.assertFalse(self.client.get('/lg/manage/job/%s/config' % clone)[2]['enabled'])
        code, _, cfg = self.client.get('/lg/job/%s/adapters' % clone)
        self.assertEqual(code, 200)
        self.assertIn('FOO', cfg)
        # staged: adapters get nothing from it until it is enabled
        for _ in range(10):
            code, headers, _ = self.client.post('/lg/adapter/FOO')
            if code == 204:
                break
            self.assertEqual(headers['location'].split('/')[4], job)
        self.assertEqual(code, 204)

    def test_initial_clone_of_input_larger_than_one_dump_chunk(self):
        c = self.client       # the client's 20 s timeout is the guard against a hang
        values = ['n%05d-%s' % (i, 'x' * 40) for i in range(3000)]
        job = self.make_job(config={'enabled': True}, nodes=[{'type': 'a', 'value': v} for v in values])
        code, _, copy = c.post('/lg/manage/job/%s/clone' % job, json_body={})
        self.assertEqual(code, 201)
        self.assertEqual(self.names(copy['job']), sorted(values))

    def test_clone_roles_by_default_and_option(self):
        job = self.make(roles=ROLES)
        c = self.client
        code, _, data = c.post('/lg/manage/job/%s/clone' % job)
        self.assertEqual(code, 201)
        self.assertEqual(c.get('/lg/manage/job/%s/config' % data['job'])[2]['roles'], ROLES)
        code, _, data = c.post('/lg/manage/job/%s/clone' % job, params={'roles': 'false'})
        self.assertEqual(code, 201)
        self.assertNotIn('roles', c.get('/lg/manage/job/%s/config' % data['job'])[2])

    def test_clone_before_enable_duplicates_the_log(self):
        c = self.client
        job = self.make_job(config={'enabled': False}, nodes=[{'type': 'a', 'value': '1'}])
        code, _, copy = c.post('/lg/manage/job/%s/clone' % job)
        self.assertEqual(code, 201)
        self.assertEqual(self.names(copy['job']), ['1'])
        self.assertEqual(c.get('/lg/job/%s/status' % copy['job'])[2]['boundary'], 0)
        self.assertEqual((next_txn(c, job), next_txn(c, copy['job'])), (2, 3))    # txn 1 copied over, then the clone's own staging txn

    def test_clone_replaces_roles(self):
        c = self.client
        new = {'bob': ['reader']}
        for params in ({}, {'mode': 'query', 'query': 'n()'}):
            job = self.make(roles=ROLES)
            body = dict(params, roles=new)
            code, _, data = c.post('/lg/manage/job/%s/clone' % job, json_body=body)
            self.assertEqual(code, 201)
            copy = data['job']
            self.assertEqual(c.get('/lg/manage/job/%s/config' % copy)[2]['roles'], new)
            self.assertEqual(c.get('/lg/manage/job/%s/config' % job)[2]['roles'], ROLES)
            self.assertEqual(c.get('/lg/job/%s/status' % copy, params={'user': 'bob', 'role': 'reader'})[0], 200)
            self.assertEqual(c.get('/lg/job/%s/status' % copy, params={'user': 'alice', 'role': 'reader'})[0], 404)

    def test_clone_roles_invalid_leaves_nothing(self):
        c = self.client
        job = self.make(roles=ROLES)
        before = len(c.get('/lg/job')[2])
        for roles in ({'bob': 1}, {'bob': [1]}, ['x'], 'x', 5):
            code, _, err = c.post('/lg/manage/job/%s/clone' % job, json_body={'roles': roles})
            self.assertEqual((code, err['error']), (400, 'BAD_ARG'), roles)
        code, _, err = c.post('/lg/manage/job/%s/clone' % job, json_body={'roles': {'bob': 1}, 'mode': 'query', 'query': 'n()'})
        self.assertEqual(code, 400)
        # the object form is not a query-string value (two colons here)
        code, _, err = c.post('/lg/manage/job/%s/clone' % job, params={'roles': '{"bob":{"r":1}}'})
        self.assertEqual(code, 400)
        self.assertEqual(len(c.get('/lg/job')[2]), before)

    def _clone(self, job, query):
        return self.client.post('/lg/manage/job/%s/clone?%s' % (job, query))

    def test_clone_roles_pairs_replace_and_accumulate(self):
        c = self.client
        for extra in ('', '&mode=query&query=n()'):
            job = self.make(roles=ROLES)
            code, _, data = self._clone(job, 'roles=bob:reader&roles=bob:writer&roles=carol:reader' + extra)
            self.assertEqual(code, 201)
            copy = data['job']
            self.assertEqual(c.get('/lg/manage/job/%s/config' % copy)[2]['roles'], {'bob': ['reader', 'writer'], 'carol': ['reader']})
            self.assertEqual(c.get('/lg/manage/job/%s/config' % job)[2]['roles'], ROLES)
            self.assertEqual(c.get('/lg/job/%s/status' % copy, params={'user': 'bob', 'role': 'writer'})[0], 200)
            self.assertEqual(c.get('/lg/job/%s/status' % copy, params={'user': 'carol', 'role': 'writer'})[0], 404)
            self.assertEqual(c.get('/lg/job/%s/status' % copy, params={'user': 'alice'})[0], 404)

    def test_clone_roles_bool_forms(self):
        c = self.client
        job = self.make(roles=ROLES)
        code, _, data = self._clone(job, 'roles=true')
        self.assertEqual(c.get('/lg/manage/job/%s/config' % data['job'])[2]['roles'], ROLES)
        code, _, data = self._clone(job, 'roles=false&roles=false')
        self.assertEqual(code, 201)
        self.assertNotIn('roles', c.get('/lg/manage/job/%s/config' % data['job'])[2])

    def test_clone_roles_bad_pairs_leave_nothing(self):
        c = self.client
        job = self.make(roles=ROLES)
        before = len(c.get('/lg/job')[2])
        for q in ('roles=bob:reader&roles=false', 'roles=false&roles=bob:reader', 'roles=true&roles=false',
                  'roles=a:b:c', 'roles=bob:reader&roles=a:b:c', 'roles=:reader', 'roles=bob:', 'roles=bob',
                  'roles=bob:reader&roles=bob'):
            code, _, err = self._clone(job, q)
            self.assertEqual(code, 400, q)
        code, _, err = c.post('/lg/manage/job/%s/clone?roles=bob:reader' % job, json_body={'roles': {'carol': ['x']}})
        self.assertEqual(code, 400)
        self.assertEqual(len(c.get('/lg/job')[2]), before)

    def test_colon_in_user_or_role_rejected(self):
        c = self.client
        job = self.make(roles=ROLES)
        before = len(c.get('/lg/job')[2])
        for roles in ({'a:b': ['r']}, {'a': ['r:x']}, {'a': 'r:x'}):
            code, _, _ = c.post('/lg/manage/job/%s/clone' % job, json_body={'roles': roles})
            self.assertEqual(code, 400, roles)
            code, _, _ = c.post('/lg/manage/job', json_body={'config': {'roles': roles}})
            self.assertEqual(code, 400, roles)
        self.assertEqual(len(c.get('/lg/job')[2]), before)

    def test_clone_by_query(self):
        job = self.make()
        code, _, data = self.client.post('/lg/manage/job/%s/clone' % job, params={'mode': 'query', 'query': 'n()'})
        self.assertEqual(code, 201)
        self.assertEqual(self.names(data['job']), ['extra', 'seed'])
        code, _, err = self.client.post('/lg/manage/job/%s/clone' % job, params={'mode': 'query'})
        self.assertEqual(code, 400)

    def test_clone_with_chosen_id(self):
        job = self.make()
        target = str(uuid.uuid4())
        code, _, data = self.client.post('/lg/manage/job/%s/clone' % job, json_body={'job': target})
        self.assertEqual(code, 201)
        self.assertEqual(data['job'], target)
        code, _, err = self.client.post('/lg/manage/job/%s/clone' % job, json_body={'job': target})
        self.assertEqual((code, err['error']), (409, 'EXISTS'))


class Test_Staging(ServerCase):
    def test_new_job_is_enabled_by_default(self):
        c = self.client
        job = self.make_job({'adapters': {'FOO': {'query': 'n()'}},
                             'nodes': [{'type': 'a', 'value': '1', '$depth': 0}]})
        self.assertTrue(c.get('/lg/manage/job/%s/config' % job)[2]['enabled'])
        self.assertEqual(c.get('/lg/job/%s/status' % job)[2]['boundary'], 2)    # enabled by txn 1, the creating request
        self.assertEqual(next_txn(c, job), 2)
        self.assertEqual(c.post('/lg/manage/job/%s' % job, json_body={'nodes': [{'type': 'a', 'value': '2'}, {'type': 'a', 'value': '3'}]})[0], 200)
        self.assertEqual((c.get('/lg/job/%s/status' % job)[2]['boundary'], next_txn(c, job)), (2, 3))
        self.assertEqual(c.post('/lg/adapter/FOO')[0], 200)
        # clone, restore and import are staged; a copy does not inherit the default
        code, _, copy = c.post('/lg/manage/job/%s/clone' % job)
        self.assertEqual(code, 201)
        self.assertFalse(c.get('/lg/manage/job/%s/config' % copy['job'])[2]['enabled'])

    def test_new_job_is_staged_until_enabled(self):
        c = self.client
        job = self.make_job({'config': {'enabled': False}, 'adapters': {'FOO': {'query': 'n()'}},
                             'nodes': [{'type': 'a', 'value': '1', '$depth': 0}]})
        self.assertFalse(c.get('/lg/manage/job/%s/config' % job)[2]['enabled'])
        self.assertEqual(c.get('/lg/job/%s/status' % job)[2]['boundary'], 0)
        self.assertEqual(c.post('/lg/adapter/FOO')[0], 204)
        self.assertEqual(c.post('/lg/manage/job/%s/config' % job, json_body={'enabled': True})[0], 200)
        boundary = c.get('/lg/job/%s/status' % job)[2]['boundary']
        self.assertEqual((boundary, next_txn(c, job)), (3, 3))   # the enabling txn (2) plus one: the first not part of the input
        self.assertEqual(c.post('/lg/adapter/FOO')[0], 200)
        c.post('/lg/manage/job/%s/config' % job, json_body={'enabled': False})
        c.post('/lg/manage/job/%s/config' % job, json_body={'enabled': True})
        self.assertEqual(c.get('/lg/job/%s/status' % job)[2]['boundary'], boundary)
        self.assertEqual(next_txn(c, job), 5)                    # each switch took a txn; the boundary stays put


class Test_Verbs(ServerCase):
    def test_old_routes_are_gone(self):
        for path in ('/graph', '/kv', '/d3', '/view', '/reset'):
            code, _, _ = self.client.get(path)
            self.assertEqual(code, 404, path)

    def test_claim_is_post_and_get_is_the_backlog(self):
        code, _, data = self.client.get('/lg/adapter/FOO')
        self.assertEqual((code, data), (200, {}))
        code, _, _ = self.client.request('PUT', '/lg/adapter/FOO')
        self.assertEqual(code, 405)

    def test_empty_claim_is_204(self):
        code, _, _ = self.client.post('/lg/adapter/FOO')
        self.assertEqual(code, 204)


class Test_TaskPagination(ServerCase):
    def test_limit_after_and_more_header(self):
        c = self.client
        job = self.make_job({
            'config': {'enabled': True},
            'adapters': {'FOO': {'query': 'n()', 'limit': 1}},
            'nodes': [{'type': 'a', 'value': str(i)} for i in range(5)]})
        for _ in range(5):
            code, _, _ = c.post('/lg/adapter/FOO', params={'timeout': 60})
            self.assertEqual(code, 200)

        code, _, everything = c.get('/lg/job/%s/tasks' % job)
        everything = rows(everything)
        self.assertEqual(code, 200)
        all_ids = [t['task'] for t in everything]
        self.assertGreaterEqual(len(all_ids), 5)

        seen, after = [], None
        while True:
            params = {'limit': 2}
            if after:
                params['cursor'] = after
            code, headers, page = c.get('/lg/job/%s/tasks' % job, params=params)
            h, page = head(page), rows(page)
            self.assertEqual(code, 200)
            self.assertLessEqual(len(page), 2)
            seen.extend(t['task'] for t in page)
            self.assertEqual(h.get('more'), True if 'x-lg-more' in headers else None)
            if not h.get('more'):
                self.assertNotIn('cursor', h)
                self.assertNotIn('x-lg-cursor', headers)
                break
            after = h['cursor']
            self.assertEqual(after, page[-1]['task'])
            self.assertEqual(headers['x-lg-cursor'], after)
        self.assertEqual(sorted(seen), sorted(all_ids))
        self.assertEqual(len(seen), len(set(seen)))


if __name__ == '__main__':
    unittest.main()
