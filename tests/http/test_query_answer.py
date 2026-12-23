"""A job query's answer is streamed whole, one record per line: header, chains (a stream adds a checkpoint after each
transaction), trailer. These tests read it raw: its layout, an answer cut off and resumed, and the ways one ends early."""
import time

from lgclient import RawStream, chains, checkpoints, head, trailer
from lgserver import ServerCase, descendants, alive, wait_until

LEAF_HUB_LEAF = "n(type='leaf')-n(type='hub')-n(type='leaf',ok=%d)"


class Base(ServerCase):
    def url(self, job):
        return '/lg/job/%s/query' % job

    def raw(self, job, **params):
        return RawStream(self.client.sockpath, self.url(job), params)

    def hub(self, leaves, ok, pad=0):
        """One hub joined to every leaf: leaf-hub-leaf walks about leaves**2 entities, and the first `ok` leaves match ok=1."""
        nodes = [{'type': 'hub', 'value': 'h'}]
        nodes += [{'type': 'leaf', 'value': str(i), 'ok': 1 if i < ok else 0, **({'pad': 'x' * pad} if pad else {})} for i in range(leaves)]
        edges = [{'type': 'e', '$src': {'type': 'leaf', 'value': str(i)}, '$tgt': {'type': 'hub', 'value': 'h'}} for i in range(leaves)]
        return self.make_job({'nodes': nodes, 'edges': edges})


class Test_Answer(Base):
    flags = '--query-budget 5000000'

    def test_layout_is_a_record_per_line(self):
        job = self.make_job({'nodes': [{'type': 'h', 'value': v} for v in 'ab']})
        self.client.post('/lg/manage/job/%s' % job, json_body={'nodes': [{'type': 'h', 'value': 'c'}]})
        for params, want in (({'query': 'n()'}, [dict, list, list, list, dict]),
                             ({'query': 'n()', 'start': 0}, [dict, list, list, dict, list, dict, dict])):
            r = self.raw(job, **params).read_all()
            r.close()
            self.assertEqual(r.status(), 200)
            recs, closed = r.records()
            self.assertTrue(closed)
            self.assertEqual([type(x) for x in recs], want, params)
            self.assertEqual((recs[0], recs[-1]), ({'pos': 3}, {'end': {'chains': 3}}))
            code, _, got = self.client.get(self.url(job), params=params)
            self.assertEqual((code, got), (200, recs))                   # the same answer, parsed whole
        self.assertEqual(checkpoints(recs), [2, 3])

    def test_every_match_by_default(self):
        job = self.make_job({'nodes': [{'type': 'big', 'value': str(i)} for i in range(2500)]})
        code, headers, got = self.client.get(self.url(job), params={'query': "n(type='big')"})
        self.assertEqual((code, len(chains(got)), trailer(got)), (200, 2500, {'chains': 2500}))
        self.assertEqual(len({c[0]['value'] for c in chains(got)}), 2500)
        self.assertEqual(int(headers['x-lg-pos']), head(got)['pos'])
        code, _, posted = self.client.post(self.url(job), json_body={'query': "n(type='big')"})
        self.assertEqual((code, posted), (200, got))
        code, _, got = self.client.get(self.url(job), params={'query': "n(type='big')", 'limit': 1000})
        self.assertEqual((len(chains(got)), trailer(got)), (1000, {'chains': 1000, 'more': True}))

    def test_paging_parameters_are_gone(self):
        job = self.make_job({'nodes': [{'type': 'a', 'value': 'x'}]})
        for params in ({'all': 'true'}, {'cursor': '2.0.0'}, {'start': 0, 'cursor': '1.0.0'}):
            code, _, err = self.client.get(self.url(job), params=dict(query='n()', **params))
            self.assertEqual((code, err['error']), (400, 'BAD_ARG'), params)
        for body in ({'query': 'n()', 'all': True}, {'query': 'n()', 'cursor': '2.0.0'}):
            code, _, err = self.client.post(self.url(job), json_body=body)
            self.assertEqual((code, err['error']), (400, 'BAD_ARG'), body)

    def test_a_cut_off_stream_resumes_from_its_last_checkpoint(self):
        job = self.make_job({'nodes': [{'type': 'n', 'value': 'seed'}]})
        for t in range(30):
            self.assertEqual(self.client.post('/lg/manage/job/%s' % job, json_body={
                'nodes': [{'type': 'n', 'value': '%d.%d' % (t, i), 'pad': 'x' * 1000} for i in range(100)]})[0], 200)
        whole = self.client.get(self.url(job), params={'query': 'n()', 'start': 0})[2]
        r = self.raw(job, query='n()', start=0).read_all(at_least=600000)   # about a fifth of it
        r.close()
        recs, closed = r.records()
        self.assertFalse(closed)
        last = max(i for i, x in enumerate(recs) if isinstance(x, dict) and i > 0)
        pos, end = recs[last]['pos'], recs[0]['pos']
        self.assertLess(pos, end)
        code, _, rest = self.client.get(self.url(job), params={'query': 'n()', 'start': pos, 'end': end})
        self.assertEqual(code, 200)
        got = [x for x in recs[1:last] if isinstance(x, list)] + chains(rest)
        self.assertEqual(got, chains(whole))                             # nothing lost, nothing twice

    def test_disconnect_releases_the_job(self):
        job = self.make_job({'nodes': [{'type': 'big', 'value': str(i), 'pad': 'x' * 100} for i in range(20000)]})
        before = len(descendants(self.proc.pid))
        for params in ({}, {'start': 0}):
            for _ in range(3):
                r = self.raw(job, query="n(type='big')", **params)
                self.assertEqual(r.status(), 200)
                r.close()
        # the serving children notice the closed socket and exit; the job is writable throughout
        code, _, _ = self.client.post('/lg/manage/job/%s/data' % job, json_body={'nodes': [{'type': 'extra', 'value': 'x'}]})
        self.assertEqual(code, 200)
        wait_until(lambda: len([p for p in descendants(self.proc.pid) if alive(p)]) <= before, 15, 'the serving children to exit', 0.1)
        code, _, got = self.client.get(self.url(job), params={'query': "n(type='extra')"})
        self.assertEqual((code, len(chains(got))), (200, 1))

    def test_budget_before_the_first_byte_is_a_clean_error(self):
        # the graph's cost (4000 * 4000 entities) is over this server's budget, and nothing matches before it runs out
        self.assertEqual(self.client.get('/lg/status')[2]['limits']['query_budget'], 5000000)
        job = self.hub(4000, 0)
        code, _, err = self.client.get(self.url(job), params={'query': LEAF_HUB_LEAF % 2})
        self.assertEqual((code, err['error']), (422, 'LIMIT'))

    def test_budget_after_the_first_byte_ends_with_an_error_trailer(self):
        job = self.hub(4000, 1)
        r = self.raw(job, query=LEAF_HUB_LEAF % 1).read_all()
        r.close()
        self.assertEqual(r.status(), 200)
        recs, closed = r.records()
        self.assertTrue(closed, 'the answer ends whole')
        end = recs[-1]['end']
        self.assertEqual((end['error'], end['chains'], 'more' in end), ('LIMIT', len(recs) - 2, False))
        self.assertIn('--query-budget', end['message'])
        self.assertGreater(end['chains'], 0)
        self.assertEqual(self.client.get('/lg/status')[0], 200)


class Test_MaxTime(Base):
    flags = '--query-max-time 500'

    def test_a_reader_too_slow_to_take_the_answer_is_cut_off(self):
        self.assertEqual(self.client.get('/lg/status')[2]['limits']['query_max_time_ms'], 500)
        # ~10 MB of answer: the server blocks on the socket long before the reader starts, still inside a piece when the
        # time runs out, so it cannot end the answer with a trailer: it cuts the connection, and the job's txn is let go
        job = self.make_job({'nodes': [{'type': 'big', 'value': str(i), 'pad': 'x' * 200} for i in range(40000)]})
        r = self.raw(job, query="n(type='big')")
        self.assertEqual(r.status(), 200)
        time.sleep(1.5)
        r.read_all()
        r.close()
        recs, closed = r.records()
        self.assertFalse(closed, 'the answer was cut off')
        self.assertEqual(list(recs[0]), ['pos'])
        self.assertNotIn('end', recs[-1])
        self.assertLess(len(recs), 40000)
        self.assertEqual(self.client.get('/lg/status')[0], 200)
        # the time left bounds each piece, not the answer read at speed: a small one is unaffected
        code, _, got = self.client.get(self.url(job), params={'query': "n(type='big',value='7')"})
        self.assertEqual((code, len(chains(got))), (200, 1))
