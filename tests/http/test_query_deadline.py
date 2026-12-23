"""LGQL wall-clock deadline (--query-deadline): a LIMIT like the step budget, over the whole answer, and time spent waiting
for a slow reader is not counted. The tripping tests use a deadline a tiny fraction of the query's cost (16 million
steps), so they cannot pass early; nothing here asserts that a query finishes inside a short deadline."""
import time

from lgclient import RawStream, chains
from lgserver import ServerCase, wait_until

HUB_QUERY = "n(type='leaf')-n(type='hub')-n(type='leaf',ok=2)"
# over two hubs joined to every leaf: one seed, hub a, whose search alone walks every leaf to hub b and out to every leaf again
ONE_SEED_QUERY = "n(type='hub',value='a')-n(type='leaf')-n(type='hub')-n(type='leaf',ok=2)"


class Base(ServerCase):
    def make(self, nodes, edges=()):
        return self.make_job({'nodes': nodes, 'edges': list(edges)})

    def url(self, job):
        return '/lg/job/%s/query' % job

    def hub(self, ok_leaves):
        nodes = [{'type': 'hub', 'value': 'h'}]
        nodes += [{'type': 'leaf', 'value': str(i), 'ok': 1 if i < ok_leaves else 0} for i in range(4000)]
        edges = [{'type': 'e', '$src': {'type': 'leaf', 'value': str(i)}, '$tgt': {'type': 'hub', 'value': 'h'}} for i in range(4000)]
        return self.make(nodes, edges)


class Test_QueryDeadline(Base):
    flags = '--query-deadline 20 --query-budget 100000000'

    def test_status_reports_it(self):
        lim = self.client.get('/lg/status')[2]['limits']
        self.assertEqual((lim['query_deadline_ms'], lim['query_budget']), (20, 100000000))

    def test_before_first_byte_is_a_clean_limit(self):
        job = self.hub(0)
        two = self.make_job(nodes=[{'type': 'hub', 'value': h} for h in 'ab'] + [{'type': 'leaf', 'value': str(i), 'ok': 0} for i in range(4000)],
                            edges=[{'type': 'e', '$src': {'type': 'leaf', 'value': str(i)}, '$tgt': {'type': 'hub', 'value': h}}
                                   for i in range(4000) for h in 'ab'])
        for j, params in ((two, {'query': ONE_SEED_QUERY}), (job, {'query': HUB_QUERY})):
            code, _, err = self.client.get(self.url(j), params=params)
            self.assertEqual((code, err['error']), (422, 'LIMIT'), params)
        # a later, cheap query on the same job is unaffected: it can only miss the 20 ms deadline when the machine stalls, so it is retried
        def cheap():
            code, _, got = self.client.get(self.url(job), params={'query': "n(type='hub')"})
            return got if code == 200 else None
        self.assertEqual(len(chains(wait_until(cheap, 10, 'a cheap query to finish inside the deadline', 0.05))), 1)


class Test_QueryDeadlineSlowReader(Base):
    flags = '--query-deadline 1000'

    def test_waiting_for_the_reader_is_not_charged(self):
        # ~14 MB of answer for ~40000 steps of work: the server blocks on the socket long before the reader catches up
        job = self.make([{'type': 'big', 'value': str(i), 'pad': 'x' * 200} for i in range(40000)])
        r = RawStream(self.client.sockpath, self.url(job), {'query': "n(type='big')"})
        self.assertEqual(r.status(), 200)
        time.sleep(3)  # three deadlines; the margin keeps a loaded machine from tripping the deadline on real work
        r.read_all()
        r.close()
        self.assertGreater(len(r.body), 10 * 1000 * 1000)
        recs, closed = r.records()
        self.assertTrue(closed, 'the answer did not end whole')
        self.assertEqual(recs[-1], {'end': {'chains': 40000}})          # and not with an error trailer
