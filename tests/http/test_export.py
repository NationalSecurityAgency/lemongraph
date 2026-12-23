"""Selective export (new surface): format, selection rules, filters, as-of, errors, restore refusal, limits."""
import json

from contract import spec_version
from lgserver import ServerCase, LIMITS

JSON = {'Content-Type': 'application/json'}
Q = "n()->e()->n()"


def lines(raw):
    """The records, after checking the layout: "[" alone, a record per line (a comma after all but the last), "]" alone."""
    assert raw.endswith(b'\n')
    ls = raw.decode().split('\n')[:-1]
    assert ls[0] == '[' and ls[-1] == ']', ls
    body = ls[1:-1]
    assert all(x.endswith(',') for x in body[:-1]) and not body[-1].endswith(',')
    docs = [json.loads(x.rstrip(',')) for x in body]
    assert json.loads(raw) == docs
    return docs


class Test_Export(ServerCase):
    def make(self, body=None):
        body = body or {'config': {'enabled': True}, 'nodes': [
            {'type': 'host', 'value': 'a', 'color': 'red', 'size': 5, 'obj': {'x': [1, 2]}, 'tags': ['p', 'q'], '$depth': 0},
            {'type': 'host', 'value': 'b', 'color': 'blue'}, {'type': 'user', 'value': 'c', 'color': 'red', '$depth': 0}],
            'edges': [{'type': 'link', 'value': '1', '$src': {'type': 'host', 'value': 'a'}, '$tgt': {'type': 'host', 'value': 'b'}, 'w': 2, '$cost': 2.5},
                      {'type': 'link', 'value': '2', '$src': {'type': 'host', 'value': 'b'}, '$tgt': {'type': 'user', 'value': 'c'}}]}
        return self.make_job(body)

    def export(self, job, method='GET', **params):
        url = self.job_url(job, 'export')
        if method == 'GET':
            code, hdr, raw = self.client.get(url, params=params, raw=True)
        else:
            code, hdr, raw = self.client.post(url, json_body=params, raw=True)
        return code, hdr, raw

    def test_stream_shape(self):
        job = self.make()
        code, hdr, raw = self.export(job, query=Q)
        self.assertEqual(code, 200)
        self.assertEqual('application/json', hdr['content-type'])
        docs = lines(raw)
        head, nodes, edges, end = docs[0], docs[1:-3], docs[-3:-1], docs[-1]
        self.assertEqual((head['format'], head['version'], head['job']), ('lg-export', spec_version('ExportHeader'), job))
        self.assertEqual(head['keys']['nodes'][0]['name'], 'type')
        self.assertEqual((head['query'], head['filter'], head['stop'], head['include'], head['exclude'], head['keep_depth'], head['endpoints']),
                         ([Q], None, None, None, None, False, False))
        self.assertEqual((head['nodes'], head['edges']), (3, 2))
        self.assertEqual(end, {'t': 'end', 'nodes': 3, 'edges': 2})
        self.assertEqual([d['t'] for d in nodes], ['n'] * 3)
        self.assertEqual([d['t'] for d in edges], ['e'] * 2)
        by = {n['key']['value']: n for n in nodes}
        self.assertEqual(by['a']['props'], {'color': 'red', 'size': 5, 'obj': {'x': [1, 2]}, 'tags': ['p', 'q']})
        self.assertEqual(by['a']['key'], {'type': 'host', 'value': 'a'})
        e0 = edges[0]
        self.assertEqual((nodes[e0['src']]['key']['value'], nodes[e0['tgt']]['key']['value'], e0['props']), ('a', 'b', {'w': 2, '$cost': 2.5}))
        # no system fields or source ids anywhere
        self.assertNotIn(b'$ID', raw)
        self.assertNotIn(b'$depth', raw)
        self.assertNotIn(b'$seed', raw)
        # POST is the same document
        code, _, raw2 = self.export(job, 'POST', query=Q)
        self.assertEqual((code, raw2), (200, raw))
        # one valid JSON array, and line-by-line consumable
        self.assertEqual(json.loads(raw), docs)

    def test_edge_needs_both_endpoints(self):
        job = self.make()
        code, _, raw = self.export(job, query="n(type='host')")
        self.assertEqual(code, 200)
        d = lines(raw)
        self.assertEqual((d[0]['nodes'], d[0]['edges']), (2, 0))
        code, _, raw = self.export(job, query="n(type='user')")
        self.assertEqual((lines(raw)[0]['nodes'], lines(raw)[0]['edges']), (1, 0))
        # a kept edge whose endpoint is kept by the same match is in; every edge's ends are node lines
        code, _, raw = self.export(job, query="n(value='b')->e()")
        d = lines(raw)
        for e in (x for x in d if x.get('t') == 'e'):
            self.assertLess(e['src'], d[0]['nodes'])
            self.assertLess(e['tgt'], d[0]['nodes'])

    def counts(self, job, method='GET', **params):
        code, _, raw = self.export(job, method, **params)
        self.assertEqual(code, 200)
        d = lines(raw)
        self.assertEqual((d[0]['nodes'], d[0]['edges']), (d[-1]['nodes'], d[-1]['edges']))
        return d[0]['nodes'], d[0]['edges']

    def test_closed_world_and_endpoints(self):
        job = self.make()
        # n(host)->e() keeps host a, b and their out edges a-b, b-c; c is not kept, so b-c is dropped
        self.assertEqual(self.counts(job, query="n(type='host')->e()"), (2, 1))
        self.assertEqual(self.counts(job, query="n(type='host')->e()", endpoints='true'), (3, 2))
        # an edge-only query returns no nodes, so closed world exports nothing; endpoints exports the edges and their ends
        self.assertEqual(self.counts(job, query="@n()->e()"), (0, 0))
        self.assertEqual(self.counts(job, query="@n()->e()", endpoints='true'), (3, 2))
        # endpoints adds nodes only for edges the query kept: a node-only query is unchanged, and @-suppressed edges stay out
        self.assertEqual(self.counts(job, query="n(type='host')", endpoints='true'), (2, 0))
        self.assertEqual(self.counts(job, query="n(type='host')->@e()->n()", endpoints='true'), (3, 0))
        code, _, raw = self.export(job, 'POST', query="@n()->e()", endpoints=True)
        d = lines(raw)
        self.assertTrue(d[0]['endpoints'])
        nodes = [x for x in d if x.get('t') == 'n']
        for e in (x for x in d if x.get('t') == 'e'):
            self.assertLess(e['src'], len(nodes))
            self.assertLess(e['tgt'], len(nodes))
        code, _, data = self.client.get('/lg/job/%s/export' % job, params={'query': Q, 'endpoints': 'maybe'})
        self.assertEqual((code, data['error']), (400, 'BAD_ARG'))

    def test_several_queries_are_unioned(self):
        job = self.make()
        d = lines(self.export(job, query=["n(type='host')", "n(type='user')"])[2])
        self.assertEqual(d[0]['query'], ["n(type='host')", "n(type='user')"])
        self.assertEqual((d[0]['nodes'], d[0]['edges']), (3, 0))
        # as a JSON body array, and a single string is still one query
        self.assertEqual(self.export(job, 'POST', query=["n(type='host')", "n(type='user')"])[2], self.export(job, query=["n(type='host')", "n(type='user')"])[2])
        self.assertEqual(lines(self.export(job, 'POST', query=Q)[2])[0]['query'], [Q])
        # nodes from one, edges from another, an entity matched by both exported once; the edge rule applies to the union
        self.assertEqual(self.counts(job, query=['n()', '@n()->e()', "n(type='host')"]), (3, 2))
        self.assertEqual(self.counts(job, query=["n(value='a')", '@n()->e()']), (1, 0))
        self.assertEqual(self.counts(job, query=["n(value='a')", '@n()->e()'], endpoints='true'), (3, 2))
        # the filter applies to every query
        d = lines(self.export(job, query=["n(type='host')", "n(type='user')"], filter="1(color='red')")[2])
        self.assertEqual(sorted(x['key']['value'] for x in d[1:-1]), ['a', 'c'])
        # one bad or empty query fails the request cleanly
        code, _, data = self.client.get('/lg/job/%s/export' % job, params={'query': ['n()', 'n(']})
        self.assertEqual((code, data['error']), (400, 'PARSE'))
        # an empty member in a JSON body is refused (in the query string an empty value is skipped, as everywhere)
        code, _, data = self.client.post('/lg/job/%s/export' % job, json_body={'query': ['n()', '']})
        self.assertEqual((code, data['error']), (400, 'BAD_ARG'))
        code, _, data = self.client.post('/lg/job/%s/export' % job, json_body={'query': []})
        self.assertEqual((code, data['error']), (400, 'BAD_ARG'))
        # clone takes the same list and flag
        code, _, data = self.client.post('/lg/manage/job/%s/clone' % job, params={'mode': 'query', 'query': ['@n()->e()'], 'endpoints': 'true'})
        self.assertEqual(code, 201)
        code, _, body = self.client.get('/lg/job/%s' % data['job'])
        self.assertEqual((len(body['nodes']), len(body['edges'])), (3, 2))

    def test_clone_keys_override(self):
        job = self.make()
        ks = {'nodes': [{'name': 'value', 'type': 'string'}, {'name': 'type', 'type': 'string', 'nullable': True}],
              'edges': [{'name': 'type', 'type': 'string'}, {'name': 'value', 'type': 'string', 'nullable': True}]}
        code, _, data = self.client.post('/lg/manage/job/%s/clone' % job, json_body={'mode': 'query', 'query': 'n()', 'keys': ks})
        self.assertEqual(code, 201)
        _, _, info = self.client.get('/lg/job/%s' % data['job'])
        self.assertEqual([f['name'] for f in info['keys']['nodes']], ['value', 'type'])
        extra = json.loads(json.dumps(ks))
        extra['nodes'].append({'name': 'x', 'type': 'string'})
        code, _, err = self.client.post('/lg/manage/job/%s/clone' % job, json_body={'mode': 'query', 'query': 'n()', 'keys': extra})
        self.assertEqual((code, err['error']), (400, 'BAD_ARG'))
        code, _, err = self.client.post('/lg/manage/job/%s/clone' % job, json_body={'keys': ks})
        self.assertEqual((code, err['error']), (400, 'BAD_ARG'))
        code, _, err = self.client.post('/lg/manage/job/%s/clone' % job, params={'mode': 'query', 'query': 'n()', 'keys': '1'})
        self.assertEqual((code, err['error']), (400, 'BAD_ARG'))

    def test_include_exclude_depth(self):
        job = self.make()
        _, _, raw = self.export(job, query=Q, include='color')
        d = lines(raw)
        self.assertEqual(d[0]['include'], ['color'])
        self.assertEqual({tuple(sorted(x['props'])) for x in d[1:-1]}, {('color',), ()})
        _, _, raw = self.export(job, query=Q, include='')
        self.assertEqual([x['props'] for x in lines(raw)[1:-1]], [{}] * 5)
        _, _, raw = self.export(job, query=Q, exclude=['obj', 'tags', 'w'])
        d = lines(raw)
        self.assertEqual(d[0]['exclude'], ['obj', 'tags', 'w'])
        self.assertEqual(d[1]['props'], {'color': 'red', 'size': 5})
        _, _, raw = self.export(job, query=Q, keep_depth='true')
        d = lines(raw)
        self.assertTrue(d[0]['keep_depth'])
        self.assertTrue(all('$depth' in x['props'] for x in d[1:4]))
        self.assertNotIn(b'"$depth"', b''.join(l for l in raw.split(b'\n')[5:]))

    def test_cost_is_kept(self):
        job = self.make()
        _, _, raw = self.export(job, query=Q)
        d = lines(raw)
        self.assertEqual([e['props'].get('$cost') for e in d[4:6]], [2.5, None])
        self.assertNotIn(b'$depth', raw)
        _, _, raw = self.export(job, query=Q, keep_depth='true')
        d = lines(raw)
        self.assertTrue(all('$depth' in x['props'] for x in d[1:4]))
        self.assertTrue(all('$depth' not in x['props'] for x in d[4:6]))
        self.assertEqual(d[4]['props']['$cost'], 2.5)
        _, _, raw = self.export(job, query=Q, exclude='$cost')
        self.assertNotIn(b'$cost', raw.split(b'\n', 2)[2])
        self.assertEqual(lines(raw)[4]['props'], {'w': 2})

    def test_filter_and_as_of(self):
        job = self.make()
        _, _, raw = self.export(job, query="n()", filter="1(color='red')")
        d = lines(raw)
        self.assertEqual(sorted(x['key']['value'] for x in d[1:-1]), ['a', 'c'])
        self.assertEqual(d[0]['filter'], "1(color='red')")
        _, _, raw = self.export(job, query="n(value='b')")
        self.assertEqual(lines(raw)[1]['props'], {'color': 'blue'})
        code, _, _ = self.client.post('/lg/manage/job/%s' % job, json_body={'nodes': [{'type': 'host', 'value': 'b', 'color': 'green'}]})
        self.assertEqual(code, 200)
        _, _, raw = self.export(job, query="n(value='b')")
        self.assertEqual(lines(raw)[1]['props'], {'color': 'green'})
        # stop is a transaction id, inclusive: the creation request is txn 1 however many records it wrote
        for stop, color in ((1, 'blue'), (2, 'green'), (3, 'green'), (1000, 'green')):
            _, _, raw = self.export(job, query="n(value='b')", stop=stop)
            d = lines(raw)
            self.assertEqual((d[0]['stop'], d[1]['props']), (stop, {'color': color}), stop)
        _, _, raw = self.export(job, query="n()", stop=1)
        self.assertEqual(sorted(x['key']['value'] for x in lines(raw)[1:-1]), ['a', 'b', 'c'])

    def test_custom_keys(self):
        body = {'keys': {'nodes': [{'name': 'name', 'type': 'string'}, {'name': 'ver', 'type': 'number', 'nullable': True}],
                         'edges': [{'name': 'kind', 'type': 'string'}]},
                'nodes': [{'name': 'a', 'ver': 1, 'p': 1}, {'name': 'b'}],
                'edges': [{'$src': {'name': 'a', 'ver': 1}, '$tgt': {'name': 'b'}, 'kind': 'k'}]}
        job = self.make(body)
        code, _, raw = self.export(job, query="n(name='a')->e(kind='k')->n(name='b')")
        self.assertEqual(code, 200)
        d = lines(raw)
        self.assertEqual(d[0]['keys']['edges'], [{'name': 'kind', 'type': 'string', 'nullable': True}])
        self.assertEqual([x['key'] for x in d[1:3]], [{'name': 'a', 'ver': 1}, {'name': 'b', 'ver': None}])
        self.assertEqual(d[3]['key'], {'kind': 'k'})

    def test_errors(self):
        job = self.make()
        for params, status, err in (({}, 400, 'BAD_ARG'), ({'query': 'n('}, 400, 'PARSE'), ({'query': Q, 'stop': 'x'}, 400, 'BAD_ARG'),
                                    ({'query': Q, 'keep_depth': 'maybe'}, 400, 'BAD_ARG')):
            code, _, data = self.client.get('/lg/job/%s/export' % job, params=params)
            self.assertEqual((code, data['error']), (status, err), params)
        code, _, data = self.client.get('/lg/job/%s/export' % '99999999-9999-4999-8999-999999999999', params={'query': Q})
        self.assertEqual((code, data['error']), (404, 'NOT_FOUND'))

    def test_restore_refuses_export(self):
        job = self.make()
        _, _, raw = self.export(job, query=Q)
        new = '12121212-1212-4212-8212-121212121212'
        code, _, err = self.client.request('PUT', '/lg/manage/job/%s/restore' % new, body=raw, headers=JSON)
        self.assertEqual((code, err['error']), (422, 'VERSION'))
        code, _, err = self.client.request('PUT', '/lg/manage/job/%s/restore' % new, body=raw.split(b'\n')[1].rstrip(b','), headers=JSON)
        self.assertEqual((code, err['error']), (422, 'VERSION'))
        self.assertEqual(self.client.get('/lg/job/%s' % new)[0], 404)
        # the dump format is still a dump
        code, _, dump = self.client.get('/lg/manage/job/%s/dump' % job, raw=True)
        self.assertEqual(code, 200)


class Test_ExportLimits(ServerCase):
    flags = LIMITS

    def test_budget_is_a_clean_status(self):
        nodes = [{'type': 't', 'value': str(i)} for i in range(400)]
        job = self.make_job(nodes=nodes)
        code, _, err = self.client.get(self.job_url(job, 'export'), params={'query': 'n()'})
        self.assertEqual((code, err['error']), (422, 'LIMIT'))

    def test_budget_covers_all_queries(self):
        nodes = [{'type': 't', 'value': str(i)} for i in range(250)]
        url = self.job_url(self.make_job(nodes=nodes), 'export')
        code, _, _ = self.client.get(url, params={'query': 'n()'}, raw=True)
        self.assertEqual(code, 200)
        code, _, err = self.client.get(url, params={'query': ['n()', 'n()']})
        self.assertEqual((code, err['error']), (422, 'LIMIT'))
