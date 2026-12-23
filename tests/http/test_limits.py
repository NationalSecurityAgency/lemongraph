"""Limits (new surface). Runs with small limits (LIMITS in lgserver.py). Key names under /lg/status "limits" are assumed."""
import unittest

from lgclient import RawStream, chains, trailer
from lgserver import ServerCase, LIMITS


class Test_Limits(ServerCase):
    flags = LIMITS

    def limits(self):
        code, _, body = self.client.get('/lg/status')
        self.assertEqual(code, 200)
        return body['limits']

    def post_with_body_of(self, size):
        pad = size - len('{"meta":{"x":""}}')
        code, _, data = self.client.request('POST', '/lg/manage/job', body='{"meta":{"x":"%s"}}' % ('a' * pad),
                                            headers={'Content-Type': 'application/json'})
        return code

    def test_status_exposes_effective_limits(self):
        lim = self.limits()
        self.assertEqual(lim['max_body'], 65536)
        self.assertEqual(lim['max_depth'], 16)
        self.assertEqual(lim['max_restore'], 262144)
        self.assertEqual(lim['query_budget'], 300)

    def test_body_at_limit_accepted_one_over_rejected(self):
        n = self.limits()['max_body']
        self.assertEqual(self.post_with_body_of(n), 201)
        self.assertEqual(self.post_with_body_of(n + 1), 413)

    def test_depth_at_limit_accepted_one_over_rejected(self):
        d = self.limits()['max_depth']
        def body(depth):
            return '{"meta":{"x":%s}}' % ('{"a":' * (depth - 3) + '{}' + '}' * (depth - 3))   # meta and object count as 2 levels
        h = {'Content-Type': 'application/json'}
        self.assertEqual(self.client.request('POST', '/lg/manage/job', body=body(d), headers=h)[0], 201)
        self.assertEqual(self.client.request('POST', '/lg/manage/job', body=body(d + 1), headers=h)[0], 422)

    def test_query_budget_flag(self):
        def job(n):
            return self.job_url(self.make_job(nodes=[{'type': 'a', 'value': str(i)} for i in range(n)]), 'query')
        small, big = job(100), job(400)
        self.assertEqual(self.client.get(small, params={'query': 'n()', 'limit': 1000})[0], 200)
        hub = self.job_url(self.make_job(nodes=[{'type': 'h', 'value': 'h'}] + [{'type': 'a', 'value': str(i)} for i in range(400)],
                                         edges=[{'type': 'e', '$src': {'type': 'h', 'value': 'h'}, '$tgt': {'type': 'a', 'value': str(i)}}
                                                for i in range(400)]), 'query')
        # the budget covers the whole answer: it runs out inside one seed's search (a hub joined to 400 nodes), or over many
        # small ones, before the first piece is out, so a 422, ad hoc or streaming
        for url, params in ((hub, {'query': "n(type='h',value='h')->e()->n(value='nope')"}), (big, {'query': 'n()'}),
                            (big, {'query': 'n()', 'start': 0}), (big, {'query': "n(value='nope')"})):
            code, _, err = self.client.get(url, params=params)
            self.assertEqual((code, err['error']), (422, 'LIMIT'), params)
        code, _, got = self.client.get(big, params={'query': 'n()', 'limit': 100})   # a limit can bring it under
        self.assertEqual((code, len(chains(got))), (200, 100))

    def hub(self, leaves, ok, pad=0):
        nodes = [{'type': 'hub', 'value': 'h'}]
        nodes += [{'type': 'leaf', 'value': str(i), 'ok': 1 if i < ok else 0, **({'pad': 'x' * pad} if pad else {})} for i in range(leaves)]
        edges = [{'type': 'e', '$src': {'type': 'leaf', 'value': str(i)}, '$tgt': {'type': 'hub', 'value': 'h'}} for i in range(leaves)]
        return self.job_url(self.make_job(nodes=nodes, edges=edges), 'query')

    def test_budget_trip_before_and_after_the_first_byte(self):
        # leaf-hub-leaf visits about leaves**2 entities, far over the 300 allowed by this server
        pattern = "n(type='leaf')-n(type='hub')-n(type='leaf',%s=1)"
        # no match is ever found, so nothing is sent before the budget trips: a clean 422
        url = self.hub(60, 0)
        code, _, err = self.client.get(url, params={'query': pattern % 'ok'})
        self.assertEqual((code, err['error']), (422, 'LIMIT'))
        # matches turn up first and fat ones fill the first 64 KB piece, so the 200 and real bytes are out when the
        # budget trips: the answer ends with an error trailer (the same graph with the budget not tripping is checked below)
        url = self.hub(40, 40, pad=1000)
        r = RawStream(self.client.sockpath, url, {'query': pattern % 'ok'}).read_all()
        r.close()
        self.assertEqual(r.status(), 200)
        self.assertGreater(len(r.body), 65536, 'a first piece was streamed')
        recs, closed = r.records()
        self.assertTrue(closed)
        self.assertEqual(recs[-1]['end']['error'], 'LIMIT')
        self.assertEqual(self.client.get('/lg/status')[0], 200)
        # the same query under a budget it fits in is complete: tell "cut off by the budget" from "just failed"
        url = self.hub(4, 4, pad=1000)
        code, _, got = self.client.get(url, params={'query': pattern % 'ok'})
        self.assertEqual((code, len(chains(got)), trailer(got)), (200, 12, {'chains': 12}))  # leaf-hub-leaf with two different leaves

    def test_rejected_request_leaves_server_usable(self):
        self.post_with_body_of(self.limits()['max_body'] + 1)
        self.assertEqual(self.client.get('/lg/status')[0], 200)


class Test_DefaultLimits(ServerCase):
    def test_default_depth_is_64(self):
        code, _, body = self.client.get('/lg/status')
        self.assertEqual(body['limits']['max_depth'], 64)
        self.assertEqual(body['limits']['max_restore'], 1 << 30)
        lim = body['limits']
        self.assertEqual((lim['max_header_bytes'], lim['max_headers'], lim['max_url'], lim['max_requests'], lim['max_job_size']),
                         (16384, 100, 8192, 1000, 0))


if __name__ == '__main__':
    unittest.main()
