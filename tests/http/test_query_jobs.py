"""GET/POST /lg/job/query: one LGQL query over the jobs the list would show (new surface)."""
from lgserver import ServerCase
from lgclient import chains

ROLES = {'alice': ['r'], 'bob': ['r']}


def groups(answer):
    """The answer after its header, as [(marker, [chain, ...]), ...]."""
    out = []
    for item in answer[1:]:
        if isinstance(item, dict):
            out.append((item, []))
        else:
            out[-1][1].append(item)
    return out


class Test_QueryJobs(ServerCase):
    def make(self, hosts, user='alice', other_type=False):
        nodes = [{'type': 'z' if other_type else 'h', 'value': v} for v in hosts]
        return self.make_job({'nodes': nodes, 'config': {'roles': {user: ['r']}}})

    def q(self, method='get', **params):
        params.setdefault('query', "n(type='h')")
        code, headers, data = getattr(self.client, method)('/lg/job/query', params=params)
        self.assertEqual(code, 200, data)
        self.assertEqual((headers.get('x-lg-more') == 'true'), bool(data[0].get('more')))
        self.assertEqual(headers.get('x-lg-cursor'), data[0].get('cursor'))
        return headers, data

    def test_answer_shape_and_per_job_groups(self):
        a, b, c = self.make('xyz'), self.make('p'), self.make('q', other_type=True)
        headers, data = self.q()
        self.assertEqual(data[0], {'jobs': 3})
        got = {m['job']: (m, ch) for m, ch in groups(data)}
        self.assertEqual(set(got), {a, b})                      # no match, no group
        self.assertEqual([len(got[a][1]), len(got[b][1])], [3, 1])
        self.assertEqual(sorted(ch[0]['value'] for ch in got[a][1]), ['x', 'y', 'z'])
        code, _, one = self.query(a, "n(type='h')")
        self.assertEqual(got[a][0]['pos'], one[0]['pos'])       # the per-job pos, as a single query gives it
        self.assertEqual(got[a][1], chains(one))               # the chains are the single query's
        self.assertNotIn(c, [m['job'] for m, _ in groups(data)])

    def test_post_body_form_and_errors(self):
        self.make('x')
        code, _, data = self.client.post('/lg/job/query', json_body={'query': "n(type='h')", 'limit': 10})
        self.assertEqual((code, data[0]['jobs'], len(groups(data))), (200, 1, 1))
        self.assertEqual(self.client.get('/lg/job/query')[0], 400)
        self.assertEqual(self.client.get('/lg/job/query', params={'query': 'n(type='})[0], 400)
        self.assertEqual(self.client.get('/lg/job/query', params={'query': 'n()', 'cursor': 'nope'})[0], 400)
        for bad in ('all', 'start', 'stop'):
            self.assertEqual(self.client.get('/lg/job/query', params={'query': 'n()', bad: '1'})[0], 400, bad)

    def test_user_and_role_scope_like_the_list(self):
        a, b = self.make('xy', 'alice'), self.make('z', 'bob')
        for user, mine in (('alice', a), ('bob', b)):
            _, data = self.q(user=user)
            self.assertEqual([m['job'] for m, _ in groups(data)], [mine])
            self.assertEqual(self.client.get('/lg/job', params={'user': user})[2], [mine])
        _, data = self.q(user='alice', role='nope')
        self.assertEqual((data[0], len(data)), ({'jobs': 0}, 1))
        _, data = self.q(user='carol')
        self.assertEqual(data, [{'jobs': 0}])

    def test_time_windows_and_enabled(self):
        a = self.make('x')
        b = self.make_job({'nodes': [{'type': 'h', 'value': 'y'}], 'config': {'enabled': False}})
        _, data = self.q(created_after='2100-01-01T00:00:00Z')
        self.assertEqual(data, [{'jobs': 0}])
        _, data = self.q(modified_after='2000-01-01T00:00:00Z')
        self.assertEqual({m['job'] for m, _ in groups(data)}, {a, b})
        _, data = self.q(enabled='false')
        self.assertEqual([m['job'] for m, _ in groups(data)], [b])
        _, data = self.q(enabled='true')
        self.assertEqual([m['job'] for m, _ in groups(data)], [a])

    def test_paging_with_limit_and_after(self):
        jobs = [self.make('abc'), self.make('d'), self.make('ef'), self.make('g')]
        seen, chains, pages, after = [], 0, 0, None
        while True:
            params = {'limit': 3}
            if after:
                params['cursor'] = after
            headers, data = self.q(**params)
            pages += 1
            self.assertLessEqual(sum(len(ch) for _, ch in groups(data)), 3)
            seen += [m['job'] for m, _ in groups(data)]
            chains += sum(len(ch) for _, ch in groups(data))
            if 'x-lg-more' not in headers:
                break
            after = headers['x-lg-cursor']
            self.assertLess(pages, 6)
        self.assertEqual((seen, chains), (jobs, 7))
        self.assertGreater(pages, 1)

    def test_a_first_job_over_the_limit_is_cut_and_marked(self):
        a = self.make('abcde')
        _, data = self.q(limit=2)
        (marker, chains), = groups(data)
        self.assertEqual((marker['job'], len(chains), marker.get('more')), (a, 2, True))
        self.assertNotIn('more', data[0])                         # nothing else to page to
