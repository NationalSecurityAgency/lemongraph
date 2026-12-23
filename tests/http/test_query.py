"""Adhoc LGQL queries: GET|POST /lg/job/<id>/query (new surface)."""

from lgclient import chains, checkpoints, head, trailer
from lgserver import ServerCase


class Test_Query(ServerCase):
    def job(self):
        body = {'nodes': [{'type': 'host', 'value': 'a', 'weight': 1}, {'type': 'host', 'value': 'b', 'weight': 5},
                          {'type': 'ip', 'value': 'c'}],
                'edges': [{'type': 'has', '$src': {'type': 'host', 'value': 'a'}, '$tgt': {'type': 'ip', 'value': 'c'}}]}
        return self.make_job(body)

    def values(self, answer):
        return sorted(tuple(e['value'] for e in chain) for chain in chains(answer))

    def test_get_and_post_agree(self):
        job = self.job()
        q = "n(type='host',weight>2)"
        code, _, got = self.query(job, q)
        self.assertEqual(code, 200)
        self.assertEqual(self.values(got), [('b',)])
        code, _, posted = self.client.post('/lg/job/%s/query' % job, json_body={'query': q})
        self.assertEqual(code, 200)
        self.assertEqual(posted, got)

    def test_long_values_match(self):
        long_, mid = 'z' * 700, 'm' * 300
        body = {'nodes': [{'type': 'doc', 'value': 'long', 'note': long_}, {'type': 'doc', 'value': 'mid', 'note': mid},
                          {'type': 'doc', 'value': 'short', 'note': 'q'}]}
        job = self.make_job(body)
        for q, want in (("n(note='%s')" % long_, ['long']), ("n(note~/^z+$/)", ['long']),
                        ("n(note>'y')", ['long']), ("n(note!='%s',type='doc')" % long_, ['mid', 'short']),
                        ("n(note='%s')" % mid, ['mid']), ("n(note=*)", ['long', 'mid', 'short'])):
            code, _, got = self.client.post('/lg/job/%s/query' % job, json_body={'query': q})
            self.assertEqual(code, 200, q[:30])
            self.assertEqual(self.values(got), [(w,) for w in want], q[:30])

    def test_chain_keeps_unmarked_elements(self):
        job = self.job()
        code, _, got = self.client.post('/lg/job/%s/query' % job,
                                        json_body={'query': "n(type='host')->@e()->n(type='ip')"})
        self.assertEqual(code, 200)
        self.assertEqual(self.values(got), [('a', 'c')])
        code, _, got = self.client.post('/lg/job/%s/query' % job, json_body={'query': "n(type='host')->e()->n()"})
        self.assertEqual([e['type'] for e in chains(got)[0]], ['host', 'has', 'ip'])

    def test_parallel_edges_left_out_give_one_chain(self):
        # two edges join a and c; a chain that leaves the edge out keeps only the nodes, so both walks give the same
        # chain, and a page returns it once, ad hoc and streaming alike (all written in one txn, which a stream dedupes)
        edge = lambda t: {'type': t, '$src': {'type': 'host', 'value': 'a'}, '$tgt': {'type': 'ip', 'value': 'c'}}
        job = self.make_job({'nodes': [{'type': 'host', 'value': 'a'}, {'type': 'ip', 'value': 'c'}],
                             'edges': [edge('has'), edge('uses')]})
        q = "n(type='host')->n(type='ip')"
        for params in ({}, {'start': 0}):
            code, _, got = self.query(job, q, **params)
            self.assertEqual((code, self.values(got)), (200, [('a', 'c')]), params)
        self.assertEqual(len(chains(self.query(job, "n(type='host')->e()->n(type='ip')")[2])), 2)   # kept, the edges differ

    def ids_of(self, job, q, **params):
        return [tuple(e['$ID'] for e in c) for c in chains(self.query(job, q, **params)[2])]

    def test_a_dropped_repeat_does_not_count_toward_the_limit(self):
        # a has two edges to b and one to c (a node's edges are walked in type order): n()->n() finds a,b twice, the
        # second dropped as a repeat, then a,c
        edge = lambda t, s, d: {'type': t, '$src': {'type': 's', 'value': s}, '$tgt': {'type': 's', 'value': d}}
        job = self.make_job({'nodes': [{'type': 's', 'value': v} for v in 'abc'],
                             'edges': [edge('k1', 'a', 'b'), edge('k2', 'a', 'b'), edge('z', 'a', 'c')]})
        for params in ({}, {'limit': 2}, {'start': 0}):
            got = self.ids_of(job, "n(value='a')->n()", **params)
            self.assertEqual((len(got), len(set(got))), (2, 2), params)

    def test_the_largest_stop_is_the_present(self):
        job = self.job()
        self.assertEqual(self.ids_of(job, 'n()', stop=2 ** 64 - 1), self.ids_of(job, 'n()'))

    def test_a_chain_keeping_nothing_is_refused(self):
        job = self.job()
        for q in ('@n()', '@n()-@e()-@n()', '@n(type=\'host\')-@n()', 'meta():@n()'):
            code, _, err = self.query(job, q)
            self.assertEqual((code, err['error']), (400, 'PARSE'), q)
        self.assertEqual(self.query(job, '@n()-@e()-n()')[0], 200)

    def test_limit_and_more(self):
        job = self.job()
        code, headers, got = self.query(job, 'n()', limit=2)
        self.assertEqual((code, len(chains(got)), trailer(got)), (200, 2, {'chains': 2, 'more': True}))
        self.assertNotIn('x-lg-more', headers)
        for limit in (3, 0, None):
            code, headers, got = self.query(job, 'n()', **({} if limit is None else {'limit': limit}))
            self.assertEqual((len(chains(got)), trailer(got)), (3, {'chains': 3}), limit)

    def test_errors(self):
        job = self.job()
        code, _, err = self.query(job, 'n(type=')
        self.assertEqual((code, err['error']), (400, 'PARSE'))
        self.assertIsInstance(err['offset'], int)
        code, _, err = self.client.get('/lg/job/%s/query' % job)
        self.assertEqual((code, err['error']), (400, 'BAD_ARG'))
        code, _, err = self.client.post('/lg/job/%s/query' % job, json_body={'query': 5})
        self.assertEqual((code, err['error']), (400, 'BAD_ARG'))
        code, _, err = self.query(job, 'n(a=1' + ',a=1' * 300 + ')')
        self.assertEqual((code, err['error']), (422, 'LIMIT'))
        code, _, _ = self.client.get('/lg/job/00000000-0000-4000-8000-000000000000/query', params={'query': 'n()'})
        self.assertEqual(code, 404)


class Test_QueryStream(ServerCase):
    def setUp(self):
        super().setUp()
        self.url = self.job_url(self.make_job(nodes=[{'type': 'h', 'value': v} for v in 'abc']), 'query')

    def poll(self, **params):
        params.setdefault('query', 'n()')
        code, h, got = self.client.get(self.url, params=params)
        self.assertEqual(code, 200)
        self.assertEqual(head(got)['pos'], int(h['x-lg-pos']))
        self.assertNotIn('more', trailer(got))
        return h, sorted(c[0]['value'] for c in chains(got))

    def add(self, *vals, **props):
        code, _, _ = self.client.post(self.url[:-6].replace('/lg/job/', '/lg/manage/job/'), json_body={'nodes': [dict(type='h', value=v, **props) for v in vals]})
        self.assertEqual(code, 200)

    def test_follow_across_writes(self):
        h, got = self.poll(start=0)
        self.assertEqual(got, list('abc'))
        pos = h['x-lg-pos']
        self.add('d')
        h, got = self.poll(start=pos)
        self.assertEqual(got, ['d'])
        pos = h['x-lg-pos']
        h, got = self.poll(start=pos)
        self.assertEqual((got, h['x-lg-pos']), ([], pos))
        self.add('a', w=3)                     # an existing node that starts matching comes back
        self.assertEqual(self.poll(start=pos, query='n(w>2)')[1], ['a'])
        self.assertEqual(self.poll(start=pos)[1], [])  # n() itself is unchanged

    def test_a_checkpoint_follows_each_txn(self):
        self.add('d', 'e')                     # txn 2
        self.add('x', w=1)                     # txn 3: n(w>5) finds nothing in it, and it still gets its checkpoint
        self.add('f', w=9)                     # txn 4
        got = self.client.get(self.url, params={'query': 'n()', 'start': 0})[2]
        self.assertEqual(checkpoints(got), [2, 3, 4, 5])
        groups, run = [], []
        for x in got[1:-1]:                    # each txn's chains come before its checkpoint
            if isinstance(x, list):
                run.append(x[0]['value'])
            else:
                groups.append((sorted(run), x['pos']))
                run = []
        self.assertEqual(groups, [(list('abc'), 2), (['d', 'e'], 3), (['x'], 4), (['f'], 5)])
        got = self.client.get(self.url, params={'query': 'n(w>5)', 'start': 2, 'end': 4})[2]
        self.assertEqual((head(got)['pos'], checkpoints(got), chains(got)), (4, [3, 4], []))

    def test_a_limit_ends_the_answer_at_a_checkpoint(self):
        self.add('d', 'e')                     # txn 2
        self.add('f')                          # txn 3
        got = self.client.get(self.url, params={'query': 'n()', 'start': 0, 'limit': 2})[2]
        # the limit falls inside txn 1, which is read whole
        self.assertEqual((len(chains(got)), checkpoints(got), trailer(got)), (3, [2], {'chains': 3, 'more': True}))
        got = self.client.get(self.url, params={'query': 'n()', 'start': 2, 'limit': 2})[2]
        self.assertEqual((len(chains(got)), checkpoints(got), trailer(got)), (2, [3], {'chains': 2, 'more': True}))
        got = self.client.get(self.url, params={'query': 'n()', 'start': 3, 'limit': 2})[2]
        self.assertEqual((len(chains(got)), checkpoints(got), trailer(got)), (1, [4], {'chains': 1}))
        got = self.client.get(self.url, params={'query': 'n()', 'start': 0, 'limit': 5})[2]
        self.assertEqual(trailer(got), {'chains': 5, 'more': True})     # at the limit, with a txn left: more
        got = self.client.get(self.url, params={'query': 'n()', 'start': 0, 'limit': 6})[2]
        self.assertEqual(trailer(got), {'chains': 6})                   # at the limit at the window's end: not more

    def test_each_txn_is_read_as_of_its_own_end(self):
        """As a flow reads: a match that held only for a while is reported, as it was then, and again by each txn that changes what the query tests."""
        pos = self.poll(start=0)[0]['x-lg-pos']
        self.add('a', alert=True)                                          # a matches ...
        self.add('a', alert=False)                                         # ... and stops
        code, _, got = self.client.get(self.url, params={'query': 'n(alert=true)', 'start': pos})
        self.assertEqual(code, 200)
        self.assertEqual([(c[0]['value'], c[0]['alert'], c[0]['$updateID']) for c in chains(got)], [('a', True, int(pos))])
        self.add('b', w=1)
        self.add('b', w=2)
        got = chains(self.client.get(self.url, params={'query': 'n(w=*)', 'start': pos})[2])
        self.assertEqual([(c[0]['value'], c[0]['w']) for c in got], [('b', 1), ('b', 2)])

    def test_bad_arguments(self):
        for params in ({'end': 1}, {'start': 0, 'stop': 3}, {'start': 5, 'end': 2}, {'start': 'x'}, {'start': 0, 'cursor': '1.0.0'}):
            code, _, err = self.client.get(self.url, params=dict(query='n()', **params))
            self.assertEqual((code, err['error']), (400, 'BAD_ARG'), params)

    def flat(self, **params):
        params.setdefault('query', 'n()')
        code, h, got = self.client.get(self.url, params=params)
        self.assertEqual(code, 200)
        return h, [c[0] for c in chains(got)]

    def test_pos_counts_txns_not_records(self):
        h, got = self.poll(start=0)
        self.assertEqual((h['x-lg-pos'], got), ('2', ['a', 'b', 'c']))     # three records, one txn: next is 2
        self.add('d', 'e', 'f')
        self.assertEqual(self.poll(start=0)[0]['x-lg-pos'], '3')
        self.add('a')                                                      # already so: logs nothing, takes no txn
        self.assertEqual(self.poll(start=0)[0]['x-lg-pos'], '3')
        self.add('a', w=1)
        self.assertEqual(self.poll(start=0)[0]['x-lg-pos'], '4')
        for start, end, want in ((1, 2, 'abc'), (2, 3, 'def'), (2, 4, 'def'), (2, 0, 'def'), (1, 0, 'abcdef'), (3, 4, '')):
            self.assertEqual(self.poll(start=start, end=end)[1], sorted(want), (start, end))
        self.assertEqual(self.poll(start=3, end=4, query='n(w>0)')[1], ['a'])   # the change in txn 3 makes a newly match
        self.assertEqual(self.poll(start=1, end=2)[0]['x-lg-pos'], '2')    # a bounded stream reports its end

    def test_caught_up_cursor_gets_nothing(self):
        self.add('d', 'e')
        pos = self.poll(start=0)[0]['x-lg-pos']
        self.assertEqual(pos, '3')
        for start in (pos, 4, 1000):                                       # a start past the end is clamped back to the next txn
            h, got = self.poll(start=start)
            self.assertEqual((got, h['x-lg-pos']), ([], pos), start)
        for start, end in ((1, 1), (3, 3)):                                # an empty range
            h, got = self.poll(start=start, end=end)
            self.assertEqual((got, h['x-lg-pos']), ([], str(end)), (start, end))
        self.add('f')
        self.assertEqual(self.poll(start=pos)[1], ['f'])

    def test_end_past_the_next_txn_reads_to_the_end(self):
        h, want = self.poll(start=0)
        pos = int(h['x-lg-pos'])
        self.assertEqual(self.poll(start=0, end=pos)[0]['x-lg-pos'], str(pos))
        for end in (pos + 1, pos + 1000):                                  # as far as there is, and X-LG-Pos says how far
            h, got = self.poll(start=0, end=end)
            self.assertEqual((got, h['x-lg-pos']), (want, str(pos)), end)
        for params in ({'start': pos, 'end': pos - 1},):                   # an inverted range is the caller's mistake
            code, _, err = self.client.get(self.url, params=dict(query='n()', **params))
            self.assertEqual((code, err['error']), (400, 'BAD_ARG'), params)

    def test_a_chain_found_from_two_touched_elements_comes_once(self):
        # one txn makes x, y and the edge between them: the chain holds three touched elements, so the search finds it three
        # times, and keeps it only from the first
        url = self.url[:-6].replace('/lg/job/', '/lg/manage/job/')
        pos = int(self.poll(start=0)[0]['x-lg-pos'])
        self.assertEqual(self.client.post(url, json_body={'edges': [{'type': 'k', '$src': {'type': 'p', 'value': v + '1'},
                                                                     '$tgt': {'type': 'p', 'value': v + '2'}} for v in 'xyz']})[0], 200)
        for limit in (None, 1):
            params = dict(query="n(type='p')->e()->n(type='p')", start=pos, **({'limit': limit} if limit else {}))
            got = [tuple(e['$ID'] for e in c) for c in chains(self.client.get(self.url, params=params)[2])]
            self.assertEqual((len(got), len(set(got))), (3, 3), limit)

    def test_stop_is_the_last_txn_included(self):
        self.add('d', 'e')                                                 # txn 2
        self.add('a', w=3)                                                 # txn 3
        for stop, want in ((1, 'abc'), (2, 'abcde'), (3, 'abcde'), (4, 'abcde'), (1000, 'abcde'), (0, 'abcde')):
            self.assertEqual(self.poll(stop=stop)[1], list(want), stop)
        for stop, want in ((1, []), (2, []), (3, ['a']), (1000, ['a'])):    # matching is decided as of that txn
            self.assertEqual(self.poll(stop=stop, query='n(w>2)')[1], want, stop)
        for stop, want in ((1, None), (2, None), (3, 3), (0, 3)):           # ... and the chains show the entities as of it too
            a = [n for n in self.flat(stop=stop)[1] if n['value'] == 'a'][0]
            self.assertEqual(a.get('w'), want, stop)
        self.add('a', w=4)                                                 # txn 4: a stream bounded before it shows the txn 3 value
        self.assertEqual([n.get('w') for n in self.flat(start=3, end=4, query="n(value='a', w=*)")[1]], [3])
