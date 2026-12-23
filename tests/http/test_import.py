"""Import (new surface): export-then-import through the server, validation statuses, merge, limits, access."""
import json
import uuid

from lgserver import ServerCase, LIMITS

JSON = {'Content-Type': 'application/json'}
Q = "n()->e()->n()"
BODY = {'config': {'enabled': True}, 'nodes': [
    {'type': 'host', 'value': 'a', 'color': 'red', 'obj': {'x': [1, 2]}, '$depth': 3},
    {'type': 'host', 'value': 'b'}, {'type': 'user', 'value': 'c'}],
    'edges': [{'type': 'link', 'value': '1', '$src': {'type': 'host', 'value': 'a'}, '$tgt': {'type': 'host', 'value': 'b'}, 'w': 2, '$cost': 2.5},
              {'type': 'link', 'value': '2', '$src': {'type': 'host', 'value': 'b'}, '$tgt': {'type': 'user', 'value': 'c'}}]}


def array(docs):
    """The import body: a JSON array with "[" and "]" on lines of their own and a record on each line in between."""
    return ('[\n' + ',\n'.join(json.dumps(d) for d in docs) + '\n]\n').encode()


def records(raw):
    return json.loads(raw)


class Test_Import(ServerCase):
    def make(self, body=None, **extra):
        b = dict(body or BODY)
        b.update(extra)
        return self.make_job(b)

    def export(self, job, query=Q):
        code, _, raw = self.client.get(self.job_url(job, 'export'), params={'query': query}, raw=True)
        self.assertEqual(code, 200)
        return raw

    def imp(self, job, raw, **kw):
        return self.client.request('POST', '/lg/manage/job/%s/import' % job, body=raw, headers=JSON, **kw)

    def count(self, job, q):
        code, _, data = self.query(job, q)
        self.assertEqual(code, 200)
        return data

    def test_round_trip(self):
        src = self.make()
        raw = self.export(src)
        dst = self.make({'nodes': [{'type': 'x', 'value': 'keep'}]})
        code, _, data = self.imp(dst, raw)
        self.assertEqual((code, data), (200, {'nodes': 3, 'edges': 2}))
        _, _, again = self.client.get(self.job_url(dst, 'export'), params={'query': Q}, raw=True)
        a, b = records(raw)[1:], records(again)[1:]
        self.assertEqual(sorted(map(json.dumps, a)), sorted(map(json.dumps, b)))
        # existing content survives
        code, _, _ = self.query(dst, "n(value='keep')")
        self.assertEqual(code, 200)

    def test_reimport_merges(self):
        src = self.make()
        raw = self.export(src)
        dst = self.make({'nodes': [{'type': 'x', 'value': 'keep'}]})
        self.assertEqual(self.imp(dst, raw)[0], 200)
        self.assertEqual(self.imp(dst, raw)[0], 200)
        _, _, again = self.client.get(self.job_url(dst, 'export'), params={'query': Q}, raw=True)
        head = records(again)[0]
        self.assertEqual((head['nodes'], head['edges']), (3, 2))

    def test_dump_is_refused(self):
        src = self.make()
        dst = self.make()
        code, _, dump = self.client.get('/lg/manage/job/%s/dump' % src, raw=True)
        self.assertEqual(code, 200)
        code, _, err = self.imp(dst, dump)
        self.assertEqual((code, err['error']), (422, 'VERSION'))

    def test_schema_mismatch(self):
        src = self.make()
        raw = self.export(src)
        code, _, data = self.client.post('/lg/manage/job', json_body={
            'keys': {'nodes': [{'name': 'id', 'type': 'string'}], 'edges': [{'name': 'id', 'type': 'string'}]}})
        if code != 201:
            self.skipTest('custom keys unavailable at job creation')
        code, _, err = self.imp(data['job'], raw)
        self.assertEqual((code, err['error']), (422, 'SCHEMA'))

    def test_bad_documents(self):
        src = self.make()
        raw = self.export(src)
        dst = self.make()
        docs = records(raw)
        cases = {
            'truncated': (array(docs[:-1]), 400),
            'unclosed': (raw[:raw.rindex(b']')], 400),
            'garbage': (raw + b'{"t":"n"', 400),
            'after_end': (raw + array([{'t': 'end', 'nodes': 0, 'edges': 0}]), 400),
            'not_an_array': (b'\n'.join(json.dumps(d).encode() for d in docs) + b'\n', 400),
            'empty_array': (b'[\n]\n', 400),
            'empty': (b'', 400),
        }
        for name, (body, status) in cases.items():
            code, _, err = self.imp(dst, body)
            self.assertEqual((name, code), (name, status))
            self.assertEqual(err['error'], 'PARSE' if name in ('garbage', 'unclosed', 'after_end', 'not_an_array') else 'BAD_ARG', name)
        bad = records(raw)
        bad[1]['props'] = {'$ID': 'x'}
        code, _, err = self.imp(dst, array(bad))
        self.assertEqual((code, err['error']), (400, 'RESERVED_KEY'))
        bad = records(raw)
        bad[0]['version'] = 99
        code, _, err = self.imp(dst, array(bad))
        self.assertEqual((code, err['error']), (422, 'VERSION'))
        # the position in an error is the line in the document: "[" is line 1
        bad = records(raw)
        bad[2]['i'] = 7
        code, _, err = self.imp(dst, array(bad))
        self.assertEqual(code, 400)
        self.assertIn('line 4', err['message'])
        # nothing was written by any failed import
        _, _, now = self.client.get(self.job_url(dst, 'export'), params={'query': Q}, raw=True)
        self.assertEqual(records(now)[0]['nodes'], 3)

    def test_failure_mid_import_changes_nothing(self):
        n = 9000
        head = records(self.export(self.make()))[0]
        head.update(nodes=n + 1, edges=0)
        ls = [head]
        for i in range(n):
            ls.append({'t': 'n', 'i': i, 'key': {'type': 't', 'value': 'c%d' % i}, 'props': {'pad': 'x' * 200}})
        ls.append({'t': 'n', 'i': n, 'key': {'type': 't', 'value': 'bad'}, 'props': {'x': [{'o': 1}]}})
        ls.append({'t': 'end', 'nodes': n + 1, 'edges': 0})
        raw = array(ls)
        self.assertGreater(len(raw), 2 << 20)
        dst = self.make({'nodes': []})
        code, _, err = self.imp(dst, raw)
        self.assertNotEqual(code, 200)
        _, _, ex = self.client.get(self.job_url(dst, 'export'), params={'query': "n(type='t')"}, raw=True)
        self.assertEqual(records(ex)[0]['nodes'], 0)
        # a document the first pass rejects writes nothing
        dst2 = self.make({'nodes': []})
        code, _, err = self.imp(dst2, array(ls[:-1]))
        self.assertEqual((code, err['error']), (400, 'BAD_ARG'))
        _, _, ex = self.client.get(self.job_url(dst2, 'export'), params={'query': "n()"}, raw=True)
        self.assertEqual(records(ex)[0]['nodes'], 0)

    def test_unknown_job(self):
        raw = self.export(self.make())
        code, _, err = self.imp(str(uuid.uuid4()), raw)
        self.assertEqual((code, err['error']), (404, 'NOT_FOUND'))


class Test_ImportAccess(ServerCase):
    def test_write_role_required(self):
        roles = {'alice': 'reader writer', 'bob': {'reader': True, 'writer': False}}
        job = self.make_job({'config': {'roles': roles},
       'nodes': [{'type': 'a', 'value': '1'}, {'type': 'a', 'value': '2'}],
       'edges': [{'type': 'e', 'value': '1', '$src': {'type': 'a', 'value': '1'}, '$tgt': {'type': 'a', 'value': '2'}}]})
        _, _, raw = self.client.get(self.job_url(job, 'export'), params={'query': Q}, raw=True)
        code, _, _ = self.client.request('POST', '/lg/manage/job/%s/import' % job, body=raw, headers=JSON,
                                         params={'user': 'carol'})
        self.assertEqual(code, 404)
        code, _, _ = self.client.request('POST', '/lg/manage/job/%s/import' % job, body=raw, headers=JSON,
                                         params={'user': 'alice', 'role': 'writer'})
        self.assertEqual(code, 200)
        code, _, _ = self.client.request('POST', '/lg/manage/job/%s/import' % job, body=raw, headers=JSON,
                                         params={'user': 'bob', 'role': 'writer'})
        self.assertEqual(code, 404)


class Test_ImportLimits(ServerCase):
    flags = LIMITS

    def test_oversize_body(self):
        job = self.make_job({'nodes': [{'type': 't', 'value': 'v'}]})
        code, _, raw = self.client.get('/lg/job/%s/export' % job, params={'query': 'n()'}, raw=True)
        self.assertEqual(code, 200)
        head = json.dumps(json.loads(raw)[0])  # this build's header, its version included
        body = ('[\n' + head + ',\n{"t":"n","i":0,"key":{"type":"t","value":"' + 'x' * (20 << 20) + '"},"props":{}}\n]\n').encode()
        code, _, err = self.client.request('POST', '/lg/manage/job/%s/import' % job, body=body, headers=JSON)
        self.assertIn(code, (400, 413))
