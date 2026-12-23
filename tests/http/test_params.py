"""Unified parameters (new surface): fields come from the query string and, on the POST parameter routes (query,
claim), from a JSON object body too. The query wins; an empty query value unsets a field and ignores the body for it;
unknown names are 400; user and role are query-only."""

from lgclient import chains, trailer
from lgserver import ServerCase

ROLES = {'alice': ['reader']}


def plain(obj):
    """A task's meta or config less the $updateID it was read at."""
    return {k: v for k, v in obj.items() if k != '$updateID'}


class Test_QueryParams(ServerCase):
    def setUp(self):
        super().setUp()
        self.job = self.make_job({
            'config': {'roles': ROLES}, 'nodes': [{'type': 'h', 'value': v} for v in 'abc']})
        self.url = '/lg/job/%s/query' % self.job

    def get(self, **params):
        return self.client.get(self.url, params=params)

    def post(self, body, qs=''):
        return self.client.post(self.url + qs, json_body=body)

    def values(self, *answers):
        return sorted(c[0]['value'] for got in answers for c in chains(got))

    def test_an_error_message_echoing_invalid_utf8_is_still_json(self):
        for name in ('%ff', 'a' * 59 + '%c3%a9'):  # a stray byte; a character cut in half by the 60-byte echo
            code, _, err = self.client.get('/lg/status?%s=1' % name)
            self.assertEqual(code, 400, name)
            self.assertIn('\ufffd', err['message'], name)

    def test_a_repeated_body_field_is_its_last_occurrence(self):
        h = {'Content-Type': 'application/json'}
        for body, want in (('{"query":"n()","limit":1,"limit":2}', 2), ('{"query":"n()","limit":2,"limit":1}', 1)):
            code, _, got = self.client.request('POST', self.url, body=body, headers=h)
            self.assertEqual((code, len(chains(got))), (200, want), body)

    def test_each_field_from_query_and_body(self):
        cases = [
            ({'query': 'n()'}, 3),
            ({'query': 'n()', 'limit': 2}, 2),
            ({'query': 'n()', 'filter': "n(value='a')"}, None),
            ({'query': 'n()', 'start': 0}, 3),
            ({'query': 'n()', 'stop': 1000000}, 3),    # a stop past the end is the end
            ({'query': 'n()', 'stop': 1}, 3),           # the three nodes are one txn, the first
            ({'query': 'n()', 'start': 2}, 0),          # the txn after it: nothing yet
            ({'query': 'n()', 'start': 1000000}, 0),    # past the end is clamped to it
            ({'query': 'n()', 'start': 1, 'end': 2}, 3),
        ]
        for fields, want in cases:
            code, qh, via_query = self.get(**fields)
            if code != 200:     # not every combination is meaningful; both forms must still agree
                code2, _, _ = self.post(fields)
                self.assertEqual(code, code2, fields)
                continue
            code, bh, via_body = self.post(fields)
            self.assertEqual(code, 200, fields)
            self.assertEqual(self.values(via_query), self.values(via_body), fields)
            self.assertEqual(trailer(via_query), trailer(via_body), fields)
            if want is not None:
                self.assertEqual(len(chains(via_query)), want, fields)

    def test_removed_paging_fields_in_the_body(self):
        for body in ({'query': 'n()', 'start': 0, 'cursor': '1.0.0'}, {'query': 'n()', 'all': True}):
            code, _, err = self.post(body)
            self.assertEqual((code, err['error']), (400, 'BAD_ARG'), body)

    def test_query_wins_over_body(self):
        code, _, got = self.post({'query': "n(value='zzz')", 'limit': 1}, '?query=n()&limit=3')
        self.assertEqual(code, 200)
        self.assertEqual(self.values(got), ['a', 'b', 'c'])
        # a gateway pins a clamp; the body cannot raise it
        code, h, got = self.post({'query': 'n()', 'limit': 3}, '?limit=1')
        self.assertEqual((code, len(chains(got)), trailer(got)), (200, 1, {'chains': 1, 'more': True}))

    def test_empty_query_value_unsets_and_ignores_body(self):
        for qs in ('?limit=', '?limit'):
            code, h, got = self.post({'query': 'n()', 'limit': 1}, qs)
            self.assertEqual((code, len(chains(got)), trailer(got)), (200, 3, {'chains': 3}), qs)
        # unsetting the query itself leaves nothing to run, whatever the body says
        code, _, err = self.post({'query': 'n()'}, '?query=')
        self.assertEqual(code, 400)
        code, _, got = self.client.get(self.url + '?query=n()&limit')
        self.assertEqual((code, len(chains(got))), (200, 3))

    def test_unknown_and_malformed(self):
        code, _, err = self.get(query='n()', bogus=1)
        self.assertEqual(code, 400)
        self.assertIn('bogus', err['message'])
        code, _, err = self.post({'query': 'n()', 'bogus': 1})
        self.assertEqual(code, 400)
        self.assertIn('bogus', err['message'])
        for body in ([], 5, 'n()', None):
            code, _, err = self.post(body) if body is not None else self.client.post(self.url, body='null')
            self.assertEqual(code, 400, body)
        code, _, err = self.get(query='n()', limit='x')
        self.assertEqual(code, 400)
        self.assertIn('limit', err['message'])
        code, _, _ = self.client.get(self.url + '?query=n()&limit=1&limit=2')
        self.assertEqual(code, 400)

    def test_body_values_are_typed(self):
        for bad in ({'query': 'n()', 'limit': '2'}, {'query': 'n()', 'limit': 1.5}, {'query': 'n()', 'limit': -1},
                    {'query': 5}, {'query': 'n()', 'start': True}):
            code, _, err = self.post(bad)
            self.assertEqual(code, 400, bad)
        code, _, got = self.post({'query': 'n()', 'limit': None})
        self.assertEqual((code, len(chains(got))), (200, 3))

    def test_user_and_role_are_query_only(self):
        for body in ({'query': 'n()', 'user': 'alice'}, {'query': 'n()', 'role': ['reader']}):
            code, _, err = self.post(body)
            self.assertEqual(code, 400, body)
        # a body cannot stand in for the gateway's identity
        code, _, _ = self.post({'query': 'n()', 'user': 'alice'}, '?user=mallory')
        self.assertEqual(code, 400)
        code, _, _ = self.post({'query': 'n()'}, '?user=mallory')
        self.assertEqual(code, 404)
        code, _, got = self.post({'query': 'n()'}, '?user=alice&role=reader')
        self.assertEqual((code, len(chains(got))), (200, 3))

    def test_gzip_body(self):
        import gzip
        import json
        data = gzip.compress(json.dumps({'query': 'n()', 'limit': 2}).encode())
        code, _, got = self.client.post(self.url, body=data, headers={'Content-Encoding': 'gzip', 'Content-Type': 'application/json'})
        self.assertIn(code, (200, 415))
        if code == 200:
            self.assertEqual(len(chains(got)), 2)


class Test_ClaimParams(ServerCase):
    def make(self):
        return self.make_job({
            'nodes': [{'type': 'a', 'value': '1'}], 'adapters': {'FOO': {'query': 'n()'}},
            'meta': {'foo': {'a': 1}, 'other': 2}, 'config': {'enabled': True, 'FOO': {'token': 'x'}, 'note': 'n', 'roles': ROLES}})

    def claim(self, body=None, qs=''):
        self.make()
        return self.client.post('/lg/adapter/FOO' + qs, json_body=body)

    def test_meta_and_config_from_body(self):
        code, _, data = self.claim({'meta': ['foo', 'missing'], 'config': ['FOO', 'roles']})
        self.assertEqual(code, 200)
        self.assertEqual(plain(data[0]['meta']), {'foo': {'a': 1}})
        self.assertEqual(plain(data[0]['config']), {'FOO': {'token': 'x'}})

    def test_single_value_is_a_list(self):
        code, _, data = self.claim({'meta': 'other', 'config': 'note'})
        self.assertEqual(code, 200)
        self.assertEqual(plain(data[0]['meta']), {'other': 2})
        self.assertEqual(plain(data[0]['config']), {'note': 'n'})

    def test_query_replaces_body_list(self):
        code, _, data = self.claim({'meta': ['other'], 'config': ['note']}, '?meta=foo')
        self.assertEqual(code, 200)
        self.assertEqual(plain(data[0]['meta']), {'foo': {'a': 1}})
        self.assertEqual(plain(data[0]['config']), {'note': 'n'})   # untouched field still comes from the body

    def test_empty_query_pins_an_empty_list(self):
        for qs in ('?meta=', '?meta'):
            code, _, data = self.claim({'meta': ['foo']}, qs)
            self.assertEqual(code, 200, qs)
            self.assertEqual(plain(data[0]['meta']), {}, qs)

    def test_timeout(self):
        code, _, data = self.claim({'timeout': 5})
        self.assertEqual(code, 200)
        for body, qs in (({'timeout': 'x'}, ''), ({'timeout': -1}, ''), ({}, '?timeout=nan'), ({}, '?timeout=2000000')):
            code, _, err = self.client.post('/lg/adapter/FOO' + qs, json_body=body)
            self.assertEqual(code, 400, (body, qs))
        code, _, _ = self.client.post('/lg/adapter/FOO?timeout=', json_body={'timeout': 'junk'})
        self.assertIn(code, (200, 204))   # the query's empty value wins; the junk is never read

    def test_unknown_names_and_user_role(self):
        for body in ({'bogus': 1}, {'user': 'u'}, {'role': ['r']}, [], 'x'):
            code, _, err = self.client.post('/lg/adapter/FOO', json_body=body)
            self.assertEqual(code, 400, body)
        code, _, err = self.client.post('/lg/adapter/FOO?bogus=1')
        self.assertEqual(code, 400)
        self.assertIn('bogus', err['message'])


class Test_QueryStringRoutes(ServerCase):
    def setUp(self):
        super().setUp()
        self.job = self.make_job({'meta': {'t': 1}, 'nodes': [{'type': 'a', 'value': '1'}]})
        self.base = '/lg/job/%s' % self.job
        self.manage = '/lg/manage/job/%s' % self.job

    def test_unknown_names_are_400_everywhere(self):
        for url in ('/lg/job', self.base, self.base + '/delta', self.base + '/tasks', self.base + '/audit', self.base + '/claims', self.base + '/provenance', self.base + '/writes', self.base + '/status',
                    self.base + '/meta', self.base.replace('/lg/job/', '/lg/manage/job/') + '/config', '/lg/status', '/lg/adapter'):
            code, _, err = self.client.get(url + '?bogus=1')
            self.assertEqual(code, 400, url)
            self.assertIn('bogus', err['message'], url)
        code, _, _ = self.client.post(self.manage + '/data?bogus=1', json_body={'nodes': []})
        self.assertEqual(code, 400)
        code, _, _ = self.client.delete('/lg/manage/job?created_before=2000-01-01&bogus=1')
        self.assertEqual(code, 400)

    def test_repeated_user_is_400(self):
        for url in (self.base, self.base + '/tasks', self.base + '/audit', self.base + '/claims', self.base + '/provenance', self.base + '/writes', '/lg/job', '/lg/status'):
            code, _, err = self.client.get(url + '?user=a&user=b')
            self.assertEqual(code, 400, url)
            self.assertIn('user', err['message'], url)
        code, _, _ = self.client.post(self.manage + '/data?user=a&user=a', json_body={'nodes': []})
        self.assertEqual(code, 400)
        code, _, _ = self.client.get(self.base + '?user=a&role=r&role=s')
        self.assertNotEqual(code, 400)   # roles are a list

    def test_role_without_user_is_400(self):
        for url in (self.base, self.base + '/tasks', '/lg/job', '/lg/status'):
            code, _, err = self.client.get(url + '?role=r')
            self.assertEqual(code, 400, url)
            self.assertIn('role', err['message'], url)

    def test_unknown_body_members_are_400(self):
        base, manage = self.base, self.base.replace('/lg/job/', '/lg/manage/job/')
        for url, body in ((manage + '/data', {'nodes': [], 'node': []}),
                          (manage + '/data', {'nodes': [], 'state': 'done'}),
                          ('/lg/manage/job', {'nodes': [], 'bogus': 1}),
                          (manage + '/adapters', {'F': {'query': 'n()', 'limt': 1}}),
                          (manage + '/adapters/F', {'query': 'n()', 'bogus': 1}),
                          (base + '/tasks', {'update': {'state': 'retry', 'bogus': 1}}),
                          (base + '/tasks', {'update': {'state': 'retry'}, 'stat': 'done'})):
            code, _, _ = self.client.post(url, json_body=body)
            self.assertEqual(code, 400, (url, body))

    def test_user_role_only_on_scoped_routes(self):
        code, _, _ = self.client.get(self.base + '/status?user=nobody')
        self.assertEqual(code, 404)                                     # a job route: scoped, and nobody may not open it
        for method, url in (('get', '/lg/status'), ('get', '/lg/manage/usage'), ('get', '/lg/adapter'), ('get', '/lg/adapter/FOO'), ('post', '/lg/adapter/FOO?wait=0')):
            for qs in ('user=nobody', 'user=nobody&role=x', 'role=x'):
                code, _, _ = getattr(self.client, method)(url + ('&' if '?' in url else '?') + qs)
                self.assertEqual(code, 400, '%s %s %s' % (method, url, qs))

    def test_flags_are_strict_and_suppressible(self):
        summarized = lambda d: isinstance(d[0], dict)    # summary=true answers a header and objects, plain the IDs
        code, _, d = self.client.get('/lg/job?summary=1')
        self.assertEqual((code, summarized(d)), (200, True))
        for qs in ('?summary=', '?summary', '?summary=0', '?summary=false', '?summary=no', '?summary=N', '?summary=f'):
            code, _, d = self.client.get('/lg/job' + qs)
            self.assertEqual((code, summarized(d)), (200, False), qs)
        for qs in ('?summary=yes', '?summary=Y', '?summary=t', '?summary=TRUE'):
            code, _, d = self.client.get('/lg/job' + qs)
            self.assertEqual((code, summarized(d)), (200, True), qs)
        for qs in ('?summary=maybe', '?summary=flase', '?summary=on'):
            code, _, err = self.client.get('/lg/job' + qs)
            self.assertEqual(code, 400, qs)
            self.assertIn('summary', err['message'])
        code, _, _ = self.client.get('/lg/job?enabled=maybe')
        self.assertEqual(code, 400)
        code, _, got = self.client.get('/lg/job?enabled')
        self.assertEqual((code, len(got)), (200, 1))

    def test_repeats_and_integers(self):
        code, _, _ = self.client.get(self.base + '/delta?pos=0&pos=1')
        self.assertEqual(code, 400)
        for bad in ('pos=x', 'pos=-1', 'limit=1.5'):
            code, _, _ = self.client.get(self.base + '/delta?' + bad)
            self.assertEqual(code, 400, bad)
        code, _, _ = self.client.get(self.base + '/delta?pos=')
        self.assertEqual(code, 200)

    def test_bulk_delete_fields(self):
        for qs in ('created_before=yesterday', 'created_before=2100-01-01&dry_run=maybe', 'created_before=2100-01-01&limit=x'):
            code, _, _ = self.client.delete('/lg/manage/job?' + qs)
            self.assertEqual(code, 400, qs)
        code, _, d = self.client.delete('/lg/manage/job?created_before=2100-01-01&dry_run=true&limit=')
        self.assertEqual((code, d['count']), (200, 1))
