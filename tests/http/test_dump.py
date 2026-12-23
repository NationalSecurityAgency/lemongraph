"""Log-faithful job dump/restore (new surface): round trips, bad documents, scoping, limits."""
import json
import unittest
import uuid

from contract import spec_version
from lgclient import rows
from lgserver import ServerCase, LIMITS

JSON = {'Content-Type': 'application/json'}
DEFAULT_KEYS = {'nodes': [{'name': 'type', 'type': 'string', 'nullable': False}, {'name': 'value', 'type': 'string', 'nullable': False}],
                'edges': [{'name': 'type', 'type': 'string', 'nullable': False}, {'name': 'value', 'type': 'string', 'nullable': True}]}


class Test_Dump(ServerCase):
    def rich_job(self, **extra):
        body = {'meta': {'t': 1}, 'config': {'enabled': True, 'roles': {'alice': ['r']}},
                'adapters': {'A': {'query': 'n()'}},
                'chains': [[{'type': 'host', 'value': 'a.example', 'p': 1}, {'type': 'link', 'value': ''},
                            {'type': 'host', 'value': 'b.example'}]]}
        body.update(extra)
        job = self.make_job(body)
        code, _, _ = self.client.post('/lg/manage/job/%s' % job, json_body={'chains': [[{'type': 'host', 'value': 'c.example'}]]})
        self.assertEqual(code, 200)
        return job

    def dump(self, job, **kw):
        code, h, raw = self.client.get('/lg/manage/job/%s/dump' % job, raw=True, **kw)
        return code, h, raw

    def put(self, job, raw, **kw):
        return self.client.request('PUT', '/lg/manage/job/%s/restore' % job, body=raw, headers=JSON, **kw)

    def test_settings_travel_as_reserved_graph_properties(self):
        job = self.rich_job()
        self.client.post('/lg/manage/job/%s/config' % job, json_body={'priority': 7, 'enabled': False, 'knob': 1})
        code, _, raw = self.dump(job)
        self.assertEqual(code, 200)
        doc = json.loads(raw)
        graph = {op[2]: op[3] for txn in doc[1:] if txn[0] == 'x' for op in txn[2] if op[0] == 'p' and op[1] == 0}
        self.assertEqual(graph['$roles'], {'alice': ['r']})
        self.assertEqual((graph['$priority'], graph['$enabled'], graph['$config']), (7, False, {'knob': 1}))
        for old in ('roles', 'priority', 'enabled', 'config'):
            self.assertNotIn(old, graph)
        # a '$' name outside the four is refused on restore
        bad = json.loads(raw)
        for txn in bad[1:]:
            if txn[0] == 'x':
                for op in txn[2]:
                    if op[0] == 'p' and op[1] == 0 and op[2] == '$config':
                        op[2] = '$other'
        code, _, _ = self.put(str(uuid.uuid4()), json.dumps(bad).encode())
        self.assertEqual(code, 400)

    def test_claims_travel_and_survive_the_round_trip(self):
        job = self.rich_job()
        code, _, claimed = self.client.post('/lg/adapter/A', params={'timeout': 60, 'instance': 'host-1:4242'})
        self.assertEqual(code, 200)
        task = claimed[0]['task']
        raw = self.dump(job)[2]
        doc = json.loads(raw)
        claims = [e[1] for e in doc[1:] if e[0] == 'c']
        self.assertEqual(len(claims), 1)
        self.assertEqual((claims[0]['task'], claims[0]['adapter'], claims[0]['instance'], claims[0]['retries'], claims[0]['timeout_ms']),
                         (task, 'A', 'host-1:4242', 0, 60000))
        self.assertGreater(claims[0]['claimed'], 0)
        self.assertEqual(doc[-1][1]['claims'], 1)
        new = str(uuid.uuid4())
        self.assertEqual(self.put(new, raw)[0], 201)
        again = json.loads(self.dump(new)[2])
        self.assertEqual([e for e in again[1:] if e[0] == 'c'], [e for e in doc[1:] if e[0] == 'c'])
        # deleting the task leaves its row
        code, _, _ = self.client.request('DELETE', '/lg/manage/job/%s/tasks/%s' % (job, task))
        self.assertIn(code, (200, 204))
        self.assertEqual(len([e for e in json.loads(self.dump(job)[2])[1:] if e[0] == 'c']), 1)

    def test_reports_travel_and_survive_the_round_trip(self):
        job = self.rich_job()
        code, _, claimed = self.client.post('/lg/adapter/A', params={'timeout': 60})
        self.assertEqual(code, 200)
        task = claimed[0]['task']
        code, _, _ = self.client.post(self.client.task_url(job, task), json_body={'state': 'done', 'details': 'ok'})
        self.assertEqual(code, 200)
        raw = self.dump(job)[2]
        doc = json.loads(raw)
        reports = [e[1] for e in doc[1:] if e[0] == 'r']
        self.assertEqual(len(reports), 1)
        self.assertEqual((reports[0]['task'], reports[0]['adapter'], reports[0]['from'], reports[0]['state']), (task, 'A', 'active', 'done'))
        self.assertEqual(reports[0]['details'], 'ok')
        self.assertEqual(doc[-1][1]['reports'], 1)
        self.assertLessEqual(reports[0]['claimed'], reports[0]['stamp'])
        self.assertGreater(reports[0]['claimed'], 0)
        new = str(uuid.uuid4())
        self.assertEqual(self.put(new, raw)[0], 201)
        again = json.loads(self.dump(new)[2])
        self.assertEqual([e for e in again[1:] if e[0] == 'r'], [e for e in doc[1:] if e[0] == 'r'])
        # deleting the task leaves its row
        code, _, _ = self.client.request('DELETE', '/lg/manage/job/%s/tasks/%s' % (job, task))
        self.assertIn(code, (200, 204))
        self.assertEqual(len([e for e in json.loads(self.dump(job)[2])[1:] if e[0] == 'r']), 1)

    def test_round_trip_is_identical(self):
        job = self.rich_job()
        code, h, raw = self.dump(job)
        self.assertEqual(code, 200)
        doc = json.loads(raw)
        self.assertEqual(doc[0]['format'], 'lg-dump')
        self.assertEqual(doc[0]['job'], job)
        self.assertEqual(doc[-1][0], 'end')
        new = str(uuid.uuid4())
        code, h, data = self.put(new, raw)
        self.assertEqual(code, 201, data)
        self.assertEqual((h['location'], h['x-lg-job'], data), ('/lg/job/%s' % new, new, {'job': new}))
        code, _, raw2 = self.dump(new)
        self.assertEqual(code, 200)
        self.assertEqual(raw2.replace(new.encode(), job.encode()), raw)
        # same graph, same cursors
        _, _, d1 = self.client.get('/lg/job/%s/delta' % job, params={'pos': 0})
        _, _, d2 = self.client.get('/lg/job/%s/delta' % new, params={'pos': 0})
        self.assertEqual(d1[1:], d2[1:])
        self.assertEqual(d1[0]['pos'], d2[0]['pos'])
        # flows and tasks came along, and the copy is a live job
        _, _, c1 = self.client.get('/lg/job/%s/adapters' % job)
        _, _, c2 = self.client.get('/lg/job/%s/adapters' % new)
        self.assertEqual(c1, c2)
        _, _, t1 = self.client.get('/lg/job/%s/tasks' % job)
        t1 = rows(t1)
        _, _, t2 = self.client.get('/lg/job/%s/tasks' % new)
        t2 = rows(t2)
        self.assertEqual(t1, t2)
        code, _, _ = self.client.post('/lg/manage/job/%s/data' % new, json_body={'nodes': [{'type': 'host', 'value': 'd.example'}]})
        self.assertEqual(code, 200)

    def staged_job(self):
        """Four transactions holding seven records or so: create (staged, two nodes), two nodes, enable, one node."""
        job = self.make_job({
            'config': {'enabled': False}, 'adapters': {'FOO': {'query': 'n()'}},
            'nodes': [{'type': 'a', 'value': 'A'}, {'type': 'a', 'value': 'B'}]})
        self.assertEqual(self.client.post('/lg/manage/job/%s' % job, json_body={'nodes': [{'type': 'a', 'value': 'C'}, {'type': 'a', 'value': 'D'}]})[0], 200)
        self.assertEqual(self.client.post('/lg/manage/job/%s/config' % job, json_body={'enabled': True})[0], 200)
        self.assertEqual(self.client.post('/lg/manage/job/%s' % job, json_body={'nodes': [{'type': 'a', 'value': 'E'}]})[0], 200)
        code, _, tasks = self.client.post('/lg/adapter/FOO', params={'timeout': 60})   # moves the flow to the end
        self.assertEqual((code, tasks[0]['length']), (200, 5))
        return job

    def positions(self, job):
        _, _, delta = self.client.get('/lg/job/%s/delta' % job, params={'pos': 0})
        updates = {e['value']: e['$updateID'] for _, e in delta[1:]}
        status = self.client.get('/lg/job/%s/status' % job)[2]
        flow = self.client.get('/lg/job/%s/adapters' % job)[2]['FOO']['flows']['n()']['status']['pos']
        return delta[0]['pos'], status['boundary'], flow, updates

    def test_txn_positions_survive_the_round_trip(self):
        job = self.staged_job()
        raw = self.dump(job)[2]
        doc = json.loads(raw)
        txns = [t for t in doc[1:] if t[0] == 'x']
        self.assertEqual(len(txns), 4)
        self.assertGreater(doc[0]['end'], len(txns))      # the header's end counts log records, which outnumber transactions
        self.assertEqual(doc[0]['boundary'], 4)           # the enabling transaction (3) plus one
        want = (5, 4, 5, {'A': 1, 'B': 1, 'C': 2, 'D': 2, 'E': 4})
        self.assertEqual(self.positions(job), want)
        new = str(uuid.uuid4())
        self.assertEqual(self.put(new, raw)[0], 201)
        self.assertEqual(self.positions(new), want)
        for pos in (0, 2, 3, 4, 5):
            self.assertEqual(self.client.get('/lg/job/%s/delta' % new, params={'pos': pos})[2][1:],
                             self.client.get('/lg/job/%s/delta' % job, params={'pos': pos})[2][1:], pos)
        # the copy continues the numbering
        self.assertEqual(self.client.post('/lg/manage/job/%s' % new, json_body={'nodes': [{'type': 'a', 'value': 'F'}, {'type': 'a', 'value': 'G'}]})[0], 200)
        header, *items = self.client.get('/lg/job/%s/delta' % new, params={'pos': 5})[2]
        self.assertEqual((header['pos'], sorted((e['value'], e['$updateID']) for _, e in items)), (6, [('F', 5), ('G', 5)]))

    def test_restore_checks_the_boundary_is_a_txn(self):
        doc = json.loads(self.dump(self.staged_job())[2])
        for boundary in (1, 6, 99):                       # 0 (not enabled) or a transaction id plus one, 2 to 5 here
            doc[0]['boundary'] = boundary
            new = str(uuid.uuid4())
            code, _, err = self.put(new, json.dumps(doc))
            self.assertEqual((code, err['error']), (400, 'BAD_ARG'), boundary)
            self.assertEqual(self.client.get('/lg/job/%s' % new)[0], 404, boundary)
        for boundary in (0, 2, 5):
            doc[0]['boundary'] = boundary
            new = str(uuid.uuid4())
            self.assertEqual(self.put(new, json.dumps(doc))[0], 201, boundary)
            self.assertEqual(self.client.get('/lg/job/%s/status' % new)[2]['boundary'], boundary)

    def test_restore_refuses_records_of_another_width(self):
        job = self.staged_job()
        self.assertEqual(self.client.post('/lg/manage/job/%s/adapters/FOO/inject' % job, json_body={})[0], 200)
        doc = json.loads(self.dump(job)[2])
        self.assertEqual(self.put(str(uuid.uuid4()), json.dumps(doc))[0], 201)
        task = next(e[1] for e in doc[1:] if e[0] == 'k')
        queued = next(e for e in doc[1:] if e[0] == 'q')
        for widen in (task['ids'][1], queued[3]):          # one ID more than `n()` keeps: a task's records share one width
            widen.append(widen[0])
            new = str(uuid.uuid4())
            code, _, err = self.put(new, json.dumps(doc))
            self.assertEqual((code, err['error']), (400, 'BAD_ARG'))
            self.assertEqual(self.client.get('/lg/job/%s' % new)[0], 404)
            widen.pop()

    def test_existing_id_is_409_and_nothing_changes(self):
        job = self.rich_job()
        raw = self.dump(job)[2]
        code, _, err = self.put(job, raw)
        self.assertEqual((code, err['error']), (409, 'EXISTS'))
        self.assertEqual(self.dump(job)[2], raw)

    def test_restamp(self):
        job = self.rich_job()
        raw = self.dump(job)[2]
        keep, restamp = str(uuid.uuid4()), str(uuid.uuid4())
        self.assertEqual(self.put(keep, raw)[0], 201)
        self.assertEqual(self.put(restamp, raw, params={'restamp': 'true'})[0], 201)
        h0 = json.loads(raw)[0]
        hk = json.loads(self.dump(keep)[2])[0]
        hr = json.loads(self.dump(restamp)[2])[0]
        self.assertEqual((hk['created'], hk['modified']), (h0['created'], h0['modified']))
        self.assertEqual(hr['created'], hr['modified'])
        self.assertGreaterEqual(hr['created'], h0['modified'])
        self.assertGreater(hr['created'], h0['created'])
        _, _, info = self.client.get('/lg/job/%s/status' % keep)
        _, _, orig = self.client.get('/lg/job/%s/status' % job)
        self.assertEqual(info['created'], orig['created'])

    def test_bad_documents_leave_no_job(self):
        raw = self.dump(self.rich_job())[2]
        new = str(uuid.uuid4())
        for cut in (len(raw) - 1, len(raw) - 40, len(raw) // 2, 5):
            code, _, err = self.put(new, raw[:cut])
            self.assertIn(code, (400, 422), cut)
            self.assertEqual(self.client.get('/lg/job/%s' % new)[0], 404, cut)
        self.assertEqual(self.put(new, b'')[0], 400)
        self.assertEqual(self.put(new, b'{"format":"lg-dump"}')[0], 400)
        doc = json.loads(raw)
        current = doc[0]['version']
        self.assertEqual(current, spec_version('DumpHeader'))  # what this build writes is what the spec documents
        for version in sorted({0, current - 1, current + 1}):  # versions start at 1: 0 is always an earlier one
            doc[0]['version'] = version
            code, _, err = self.put(new, json.dumps(doc))
            self.assertEqual((code, err['error']), (422, 'VERSION'))
        doc[0]['version'] = current
        doc[0]['format'] = 'lg-export'
        code, _, err = self.put(new, json.dumps(doc))
        self.assertEqual((code, err['error']), (422, 'VERSION'))
        doc[0]['format'] = 'lg-dump'
        doc[0]['end'] += 1
        code, _, err = self.put(new, json.dumps(doc))
        self.assertEqual((code, err['error']), (422, 'DIVERGED'))
        doc[0]['end'] -= 1
        doc.insert(1, ['x', 1700000000000000, [['d', 99999]]])
        code, _, err = self.put(new, json.dumps(doc))
        self.assertEqual((code, err['error']), (422, 'DIVERGED'))
        self.assertEqual(self.client.get('/lg/job/%s' % new)[0], 404)
        self.assertEqual(self.put('not-a-uuid', raw)[0], 400)

    def test_keys_in_header(self):
        job = self.rich_job()
        raw = self.dump(job)[2]
        doc = json.loads(raw)
        stamps = [t[1] for t in doc[1:] if t[0] == 'x']
        self.assertTrue(stamps and all(isinstance(x, int) and x > 0 for x in stamps) and stamps == sorted(stamps))
        self.assertEqual(doc[0]['keys'], DEFAULT_KEYS)
        new = str(uuid.uuid4())
        self.assertEqual(self.put(new, raw)[0], 201)
        self.assertEqual(self.client.get('/lg/job/%s/status' % new)[2]['keys'], DEFAULT_KEYS)
        for bad in (None, [], {'nodes': [{'name': 'a'}]}, {'nodes': [{'name': 'a', 'type': 'string'}]}):
            if bad is None:
                del doc[0]['keys']
            else:
                doc[0]['keys'] = bad
            code, _, err = self.put(str(uuid.uuid4()), json.dumps(doc))
            self.assertEqual((code, err['error']), (400, 'BAD_ARG'), bad)

    def test_parameters_and_scope(self):
        job = self.rich_job()
        raw = self.dump(job)[2]
        self.assertEqual(self.client.get('/lg/manage/job/%s/dump?bogus=1' % job)[0], 400)
        self.assertEqual(self.put(str(uuid.uuid4()), raw, params={'restamp': 'maybe'})[0], 400)
        self.assertEqual(self.put(str(uuid.uuid4()), raw, params={'bogus': 1})[0], 400)
        self.assertEqual(self.client.get('/lg/manage/job/%s/dump?user=nobody' % job)[0], 404)
        self.assertEqual(self.client.get('/lg/manage/job/%s/dump?user=alice' % job)[0], 200)
        self.assertEqual(self.client.get('/lg/manage/job/%s/dump?user=alice&role=other' % job)[0], 404)
        self.assertEqual(self.client.get('/lg/manage/job/%s/dump' % uuid.uuid4())[0], 404)

    def test_empty_job_and_unicode(self):
        job = self.make_job({'nodes': [{'type': 't', 'value': 'café \U0001f34b'}]})
        raw = self.dump(job)[2]
        new = str(uuid.uuid4())
        self.assertEqual(self.put(new, raw)[0], 201)
        self.assertEqual(self.dump(new)[2].replace(new.encode(), job.encode()), raw)

    def spliced_job(self):
        job = self.make_job()
        members = ['member-%04d-%s' % (i, 'x' * 20) for i in range(0, 400, 2)]
        for i in range(5):
            members.append('member-%04d-%s' % (2 * i + 1, 'x' * 20))
            code, _, _ = self.client.post('/lg/manage/job/%s/data' % job, json_body={'nodes': [{'type': 't', 'value': 'n', 'tags': sorted(members)}]})
            self.assertEqual(code, 200)
        return job

    def test_splice_records_round_trip(self):
        job = self.spliced_job()
        code, _, raw = self.dump(job)
        self.assertEqual(code, 200)
        doc = json.loads(raw)
        ops = [op for txn in doc[1:] if txn[0] == 'x' for op in txn[2]]
        splices = [op for op in ops if op[0] == 'sp']
        self.assertTrue(splices, 'the job has spliced versions')
        new = str(uuid.uuid4())
        code, _, data = self.put(new, raw)
        self.assertEqual(code, 201, data)
        self.assertEqual(self.dump(new)[2].replace(new.encode(), job.encode()), raw)

    def test_bad_splice_records(self):
        job = self.spliced_job()
        doc = json.loads(self.dump(job)[2])
        sp = [op for txn in doc[1:] if txn[0] == 'x' for op in txn[2] if op[0] == 'sp'][0]
        orig = list(sp)
        new = str(uuid.uuid4())
        gap, length, pay = orig[4][0]
        for field, value, want in ((3, 1, (400, 'BAD_ARG')), (3, 99999, (400, 'BAD_ARG')), (4, [[1 << 40, length, pay]], (400, 'BAD_ARG')),
                                   (4, [[gap, 1 << 40, pay]], (400, 'BAD_ARG')), (4, [[gap, length, '!!!!']], (400, 'BAD_ARG')),
                                   (4, [], (400, 'BAD_ARG')), (4, [[gap, length]], (400, 'BAD_ARG')), (4, [[gap, 0, '']], (400, 'BAD_ARG')),
                                   (4, orig[4] + [[0, 0, 'QQ==']], (400, 'BAD_ARG')), (1, 99999, (422, 'DIVERGED')),
                                   (2, '$x', (400, 'BAD_ARG'))):
            sp[:] = orig
            sp[field] = value
            code, _, err = self.put(new, json.dumps(doc))
            self.assertEqual((code, err['error']), want, (field, value))
            self.assertEqual(self.client.get('/lg/job/%s' % new)[0], 404)
        sp[:] = orig
        self.assertEqual(self.put(new, json.dumps(doc))[0], 201)


class Test_DumpLimits(ServerCase):
    flags = LIMITS

    def limits(self):
        return self.client.get('/lg/status')[2]['limits']

    def test_restore_is_not_bound_by_max_body(self):
        lim = self.limits()
        pad = 'a' * 20000
        job = self.make_job()
        for i in range(6):
            code, _, _ = self.client.post('/lg/manage/job/%s/data' % job, json_body={'nodes': [{'type': 't', 'value': pad + str(i)}]})
            self.assertEqual(code, 200)
        _, _, raw = self.client.get('/lg/manage/job/%s/dump' % job, raw=True)
        self.assertGreater(len(raw), lim['max_body'])
        self.assertLess(len(raw), lim['max_restore'])
        new = str(uuid.uuid4())
        code, _, _ = self.client.request('PUT', '/lg/manage/job/%s/restore' % new, body=raw, headers=JSON)
        self.assertEqual(code, 201)

    def test_over_max_restore_is_413(self):
        n = self.limits()['max_restore']
        body = b'[' + b'0,' * (n // 2) + b'0]'
        code, _, err = self.client.request('PUT', '/lg/manage/job/%s/restore' % uuid.uuid4(), body=body, headers=JSON)
        self.assertEqual(code, 413)
        self.assertEqual(self.client.get('/lg/status')[0], 200)

    def test_nesting_allows_max_depth_plus_three(self):
        d = self.limits()['max_depth']
        inner = '{"a":' * (d - 3) + '{}' + '}' * (d - 3)   # meta and its object are 2 levels: the deepest body the server accepts
        code, _, data = self.client.request('POST', '/lg/manage/job', body='{"meta":{"x":%s}}' % inner, headers=JSON)
        self.assertEqual(code, 201)
        _, _, raw = self.client.get('/lg/manage/job/%s/dump' % data['job'], raw=True)
        self.assertIn(inner.encode(), raw)
        new = str(uuid.uuid4())
        code, _, err = self.client.request('PUT', '/lg/manage/job/%s/restore' % new, body=raw, headers=JSON)
        self.assertEqual(code, 201, err)
        deeper = raw.replace(inner.encode(), b'{"a":' + inner.encode() + b'}')
        code, _, err = self.client.request('PUT', '/lg/manage/job/%s/restore' % uuid.uuid4(), body=deeper, headers=JSON)
        self.assertEqual((code, err['error']), (422, 'LIMIT'))


if __name__ == '__main__':
    unittest.main()
