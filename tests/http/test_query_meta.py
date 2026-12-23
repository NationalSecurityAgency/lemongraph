"""meta(): a query's gate on the job's meta, its "meta" member of the answer header, and the body $updateID."""
from lgclient import chains
from lgserver import ServerCase

CH = "n(type='h')"


def groups(answer):
    out = []
    for item in answer[1:]:
        if isinstance(item, dict):
            out.append((item, []))
        else:
            out[-1][1].append(item)
    return out


def own(meta):
    """The meta's own keys, without its $updateID and $last_modified."""
    return {k: v for k, v in meta.items() if not k.startswith('$')}


class Base(ServerCase):
    def make(self, meta=None, roles=None, nodes='xy', **config):
        body = {'nodes': [{'type': 'h', 'value': v} for v in nodes], 'config': dict(config)}
        if meta:
            body['meta'] = meta
        if roles:
            body['config']['roles'] = roles
        return self.make_job(body)

    def ask(self, job, query, method='get', **params):
        code, _, data = self.query(job, query, **params)
        self.assertEqual(code, 200, data)
        return data


class Test_Gate(Base):
    def test_a_gate_alone_returns_the_meta_in_the_header(self):
        job = self.make(meta={'owner': 'ann'}, roles={'alice': ['r']})
        data = self.ask(job, "meta(owner='ann')")
        self.assertEqual(chains(data), [])
        m = data[0]['meta']
        self.assertEqual(list(m), ['$updateID', '$last_modified', 'owner'])      # the middleware-owned config is not in it
        self.assertGreater(m['$updateID'], 0)
        self.assertEqual(m['owner'], 'ann')
        self.assertIsInstance(data[0]['pos'], int)
        self.assertEqual(m, self.client.get('/lg/job/%s/meta' % job)[2])           # what the meta route serves

    def test_a_gate_that_fails_leaves_no_chains(self):
        job = self.make(meta={'owner': 'ann'})
        for q in ("meta(owner='bob')", "meta(owner='bob'):" + CH, "@meta(owner='bob'):" + CH,
                  "meta(meta.owner='ann')"):                                     # keys are the meta's own, unprefixed
            data = self.ask(job, q)
            self.assertEqual(list(data[0]), ['pos'], q)
            self.assertEqual(data[1:], [{'end': {'chains': 0}}], q)

    def test_a_gate_in_front_of_a_chain(self):
        job = self.make(meta={'owner': 'ann'})
        data = self.ask(job, "meta(owner='ann'):" + CH)
        self.assertEqual(own(data[0]['meta']), {'owner': 'ann'})
        self.assertEqual(sorted(c[0]['value'] for c in chains(data)), ['x', 'y'])
        plain = self.ask(job, CH)
        self.assertNotIn('meta', plain[0])
        self.assertEqual(plain[1:], data[1:])

    def test_a_hidden_gate_gates_without_returning(self):
        job = self.make(meta={'owner': 'ann'})
        data = self.ask(job, "@meta(owner='ann'):" + CH)
        self.assertNotIn('meta', data[0])
        self.assertEqual(len(chains(data)), 2)

    def test_empty_tests_and_dotted_paths(self):
        job = self.make(meta={'a': {'b': 1}}, roles={'alice': ['r']}, priority=7)
        self.assertIn('meta', self.ask(job, 'meta()')[0])
        self.assertIn('meta', self.ask(job, 'meta(a.b=1,a)')[0])
        self.assertNotIn('meta', self.ask(job, 'meta(a.b=2)')[0])
        for q in ('meta(config.priority=7)', 'meta(priority=7)', 'meta(roles.alice)', 'meta(config)', 'meta(enabled=true)'):
            self.assertNotIn('meta', self.ask(job, q)[0], q)

    def test_as_of_reads_the_meta_as_it_stood(self):
        job = self.make(meta={'v': 1})
        first = self.ask(job, 'meta()')[0]
        self.assertEqual(self.client.post('/lg/manage/job/%s' % job, json_body={'meta': {'v': 2}})[0], 200)
        now = self.ask(job, 'meta()')[0]['meta']
        self.assertEqual(own(now), {'v': 2})
        old = self.ask(job, 'meta()', stop=first['pos'] - 1)[0]['meta']
        self.assertEqual(old, first['meta'])
        self.assertEqual(own(old), {'v': 1})
        self.assertGreater(now['$updateID'], old['$updateID'])

    def test_post_body_form(self):
        job = self.make(meta={'owner': 'ann'})
        code, _, data = self.client.post('/lg/job/%s/query' % job, json_body={'query': "meta(owner='ann'):" + CH})
        self.assertEqual((code, len(chains(data)), 'meta' in data[0]), (200, 2, True))

    def test_refusals(self):
        job = self.make()
        for q in ('@meta()', '@meta(a)', 'meta():', 'meta() n()', 'meta():meta()', 'n():meta()', 'meta(), n()',
                  'meta($ID=1):n()', 'meta(@x)', 'g()', 'g(meta.a)', 'META()'):
            code, _, data = self.query(job, q)
            self.assertEqual(code, 400, q)
        self.assertEqual(self.query(job, 'meta()', start='1')[0], 400)
        self.assertEqual(self.query(job, 'meta():n()', start='1')[0], 400)


class Test_Bulk(Base):
    def q(self, query, **params):
        code, _, data = self.client.get('/lg/job/query', params={'query': query, **params})
        self.assertEqual(code, 200, data)
        return data

    def test_the_gate_selects_jobs_and_marks_carry_the_meta(self):
        a = self.make(meta={'t': 'a'}, nodes='x')
        b = self.make(meta={'t': 'b'}, nodes='yz')
        data = self.q("meta(t='b'):" + CH)
        (marker, chains), = groups(data)
        self.assertEqual(marker['job'], b)
        self.assertEqual(own(marker['meta']), {'t': 'b'})
        self.assertEqual(len(chains), 2)
        self.assertEqual(data[0]['jobs'], 2)
        data = self.q("@meta(t='a'):" + CH)
        (marker, chains), = groups(data)
        self.assertEqual((marker['job'], len(chains), 'meta' in marker), (a, 1, False))

    def test_a_gate_alone_lists_the_jobs_that_match(self):
        a = self.make(meta={'t': 'a'})
        b = self.make(meta={'t': 'b'})
        data = self.q("meta(t=['a','b'])")
        self.assertEqual([(m['job'], m['meta']['t']) for m, ch in groups(data)], [(a, 'a'), (b, 'b')])
        self.assertTrue(all(not ch for _, ch in groups(data)))

    def test_a_gate_alone_counts_one_toward_the_limit(self):
        jobs = [self.make(meta={'t': 'a'}) for _ in range(3)]
        seen, after = [], None
        for _ in range(6):
            params = {'limit': 2}
            if after:
                params['cursor'] = after
            code, headers, data = self.client.get('/lg/job/query', params={'query': "meta(t='a')", **params})
            self.assertEqual(code, 200)
            self.assertLessEqual(len(groups(data)), 2)
            seen += [m['job'] for m, _ in groups(data)]
            if not data[0].get('more'):
                break
            after = data[0]['cursor']
        self.assertEqual(seen, jobs)

    def test_a_job_whose_gate_holds_with_no_chain_still_has_a_marker(self):
        a = self.make(meta={'t': 'a'}, nodes='x')
        data = self.q("meta(t='a'):n(type='none')")
        (marker, chains), = groups(data)
        self.assertEqual((marker['job'], chains, own(marker['meta'])), (a, [], {'t': 'a'}))
        self.assertEqual(self.q("@meta(t='a'):n(type='none')"), [{'jobs': 1}])

    def test_refusals(self):
        self.make()
        for q in ('@meta()', 'meta():', 'g()'):
            self.assertEqual(self.client.get('/lg/job/query', params={'query': q})[0], 400, q)


class Test_UpdateID(Base):
    """The meta's own $updateID: on the meta a gate returns and the meta route serves, a precondition as a meta body's $updateID."""
    def gated(self, job):
        return self.ask(job, 'meta()')[0]['meta']

    def post(self, job, body):
        return self.client.post('/lg/manage/job/%s' % job, json_body=body)

    def meta(self, job):
        return self.client.get('/lg/job/%s/meta' % job)[2]

    def test_a_matching_precondition_applies(self):
        job = self.make(meta={'n': 1})
        u = self.gated(job)['$updateID']
        self.assertEqual(self.meta(job)['$updateID'], u)
        code, _, data = self.post(job, {'meta': {'$updateID': u, 'n': 2}})
        self.assertEqual(code, 200, data)
        after = self.gated(job)
        self.assertEqual(own(after), {'n': 2})
        self.assertGreater(after['$updateID'], u)

    def test_a_stale_precondition_conflicts_and_writes_nothing(self):
        job = self.make(meta={'n': 1})
        u = self.gated(job)['$updateID']
        self.assertEqual(self.post(job, {'meta': {'n': 2}})[0], 200)
        code, _, data = self.post(job, {'meta': {'$updateID': u, 'n': 3}, 'nodes': [{'type': 'h', 'value': 'new'}]})
        self.assertEqual(code, 409, data)
        self.assertEqual(own(self.gated(job)), {'n': 2})
        self.assertEqual(len(chains(self.ask(job, CH))), 2)         # the node was rolled back with it

    def test_node_and_settings_writes_do_not_move_it(self):
        job = self.make(meta={'n': 1})
        u = self.gated(job)['$updateID']
        self.assertEqual(self.post(job, {'nodes': [{'type': 'h', 'value': 'new'}]})[0], 200)
        self.assertEqual(self.post(job, {'config': {'priority': 9}})[0], 200)
        self.assertEqual(self.client.post('/lg/job/%s/paused' % job, json_body={'paused': True})[0], 200)
        self.assertEqual(self.gated(job)['$updateID'], u)
        self.assertEqual(self.post(job, {'meta': {'$updateID': u, 'x': 1}})[0], 200)

    def test_a_bad_value_is_a_400(self):
        job = self.make()
        for bad in ('x', -1, 1.5, None, [1]):
            self.assertEqual(self.post(job, {'meta': {'$updateID': bad, 'x': 1}})[0], 400, bad)
        self.assertEqual(self.post(job, {'$updateID': 0, 'meta': {'x': 1}})[0], 400)    # not a job-body member

    def test_read_modify_write_loop(self):
        """Read the meta, change it, post it back whole: its $updateID makes the write conditional, $last_modified is dropped.
        The meta a gate returns works the same way."""
        job = self.make(meta={'count': 0})
        for read in (self.meta, self.gated, self.meta):
            m = read(job)
            m['count'] += 1
            code, _, data = self.client.post('/lg/manage/job/%s/meta' % job, json_body=m)
            self.assertEqual(code, 200, data)
        stale = dict(self.meta(job), count=99, **{'$updateID': 1})
        self.assertEqual(self.client.post('/lg/manage/job/%s/meta' % job, json_body=stale)[0], 409)
        self.assertEqual(own(self.gated(job)), {'count': 3})
