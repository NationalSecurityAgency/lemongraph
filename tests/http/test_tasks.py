"""Task and flow behaviors carried over from old lemongraph: flow pos/autotask, task GET/list/bulk update,
inject by query, retry counts, GET /lg backlog shape and the listing date filters (new surface)."""
import json
import time
import uuid

from lgclient import chains, rows, task_path
from lgserver import ServerCase, wait_until

FUTURE = 4102444800   # 2100-01-01
PAST = 946684800      # 2000-01-01


class Test_Tasks(ServerCase):
    def make(self, adapters, nodes=3, **config):
        body = {'config': config, 'adapters': adapters, 'nodes': [{'type': 'a', 'value': str(i)} for i in range(nodes)]}
        return self.make_job(body)

    def claim(self, adapter):
        code, _, data = self.client.post('/lg/adapter/' + adapter, params={'timeout': 60})
        self.assertEqual(code, 200)
        return data

    def tasks(self, job, **params):
        code, _, data = self.client.get('/lg/job/%s/tasks' % job, params=params)
        self.assertEqual(code, 200)
        return rows(data)

    def audit_rows(self, job):
        code, _, data = self.client.get('/lg/job/%s/audit' % job)
        self.assertEqual(code, 200)
        return rows(data)

    def test_touch_restarts_the_lease_and_nothing_else(self):
        job = self.make({'FOO': {'query': 'n()', 'limit': 3}})
        head = self.claim('FOO')[0]
        url = task_path(head) + '/touch'
        audit = self.audit_rows(job)
        before = time.time()
        code, _, got = self.client.post(url)                                   # no body
        self.assertEqual(code, 200)
        self.assertEqual({k: got[k] for k in ('task', 'adapter', 'job', 'state', 'timeout', 'length')},
                         {'task': head['task'], 'adapter': 'FOO', 'job': job, 'state': 'active', 'timeout': 60, 'length': 3})
        self.assertTrue(before - 1 <= got['timestamp'] <= time.time() + 1 and 'location' not in got)
        self.assertEqual((self.client.post(url, json_body={})[0], self.client.post(url, json_body={'timeout': 5})[2]['timeout']), (200, 5))
        self.assertEqual(self.client.post(url, json_body={'timeout': None})[2]['timeout'], 0)    # null: never expires
        self.assertEqual(self.audit_rows(job), audit)                           # a touch is no result: no audit row
        self.assertEqual([(t['state'], t['length']) for t in self.tasks(job)], [('active', 3)])

    def test_touch_refuses_what_it_does_not_do(self):
        job = self.make({'FOO': {'query': 'n()', 'limit': 3}})
        head = self.claim('FOO')[0]
        url = task_path(head) + '/touch'
        for body in ({'state': 'done'}, {'details': 'x'}, {'timeout': 'soon'}, {'timeout': 5, 'touch': False}, [1]):
            code, _, err = self.client.post(url, json_body=body)
            self.assertEqual(code, 400, body)
        self.assertEqual(err['error'], 'BAD_ARG')
        code, _, err = self.client.post('/lg/adapter/BAR/%s/%s/touch' % (job, head['task']))
        self.assertEqual((code, err['message']), (404, 'no such task'))       # another adapter's task
        self.assertEqual(self.client.post(task_path(head), json_body={})[0], 200)   # done
        code, _, err = self.client.post(url)
        self.assertEqual((code, err['message']), (400, "current task state 'done' not in allowed: active"))
        self.assertEqual(self.client.post(task_path(head), json_body={'state': ['active']})[0], 400)  # as the keepalive body

    def test_task_result_merges_meta_but_not_config_or_flows(self):
        job = self.make({'FOO': {'query': 'n()'}}, nodes=1, roles={'alice': ['owner']})
        c = self.client
        meta_url = '/lg/job/%s/meta' % job
        self.assertEqual(c.post('/lg/manage/job/%s/meta' % job, json_body={'initial': 'yes'})[0], 200)
        before = c.get(meta_url)[2]
        head = self.claim('FOO')[0]
        task_url = task_path(head)
        for field, value in (('config', {'enabled': False}), ('adapters', {}), ('keys', {})):
            body = {'meta': {'unwanted': True}, field: value}
            code, _, err = c.post(task_url, json_body=body)
            self.assertEqual((code, err['error']), (400, 'BAD_ARG'), field)
            self.assertEqual(c.get(meta_url)[2], before)
            self.assertEqual(self.tasks(job)[0]['state'], 'active')
        # An outdated meta precondition leaves graph data and task state untouched too.
        body = {'meta': {'$updateID': before['$updateID'] - 1, 'unwanted': True},
                'nodes': [{'type': 'a', 'value': 'new'}]}
        code, _, err = c.post(task_url, json_body=body)
        self.assertEqual((code, err['error']), (409, 'CONFLICT'))
        self.assertEqual((c.get(meta_url)[2], self.tasks(job)[0]['state']), (before, 'active'))
        self.assertEqual(c.get('/lg/job/%s/status' % job)[2]['nodes'], 1)
        # A result may update meta and the graph together, with the same precondition and deletion rules as the meta route.
        body = {'meta': {'$updateID': before['$updateID'], '$delete': ['initial'], 'source': 'FOO'},
                'nodes': [{'type': 'a', 'value': 'new'}]}
        self.assertEqual(c.post(task_url, json_body=body)[0], 200)
        meta = c.get(meta_url)[2]
        self.assertEqual((meta['source'], 'initial' in meta, meta['$updateID'] > before['$updateID']), ('FOO', False, True))
        self.assertEqual(self.tasks(job)[0]['state'], 'done')
        self.assertEqual(c.get('/lg/job/%s/status' % job)[2]['nodes'], 2)
        self.assertEqual(len(self.audit_rows(job)), 1)
        self.assertEqual(c.get('/lg/manage/job/%s/config' % job)[2]['roles'], {'alice': ['owner']})

    def test_backlog_shape_is_adapter_then_query(self):
        self.make({'FOO': {'query': 'n()'}, 'BAR': {'query': "n(value='1')"}})
        self.make({'FOO': {'query': 'n()'}})
        self.make({'FOO': {'query': 'n()'}}, enabled=False)
        code, _, work = self.client.get('/lg/adapter')
        self.assertEqual(code, 200)
        self.assertEqual(work, {'FOO': {'n()': {'ready': 2, 'active': 0}}, 'BAR': {"n(value='1')": {'ready': 1, 'active': 0}}})
        self.assertEqual(self.client.get('/lg/adapter/BAR')[::2], (200, {"n(value='1')": {'ready': 1, 'active': 0}}))
        self.assertEqual(self.client.get('/lg/adapter/NOPE')[::2], (200, {}))

    def test_backlog_counts_leased_work_as_active(self):
        def backlog(ready, active):
            return {'FOO': {'n()': {'ready': ready, 'active': active}}}
        job = self.make({'FOO': {'query': 'n()'}}, nodes=1)
        self.claim('FOO')                                               # the one task is leased: out, and nothing to claim now
        self.assertEqual(self.client.get('/lg/adapter')[::2], (200, backlog(0, 1)))
        code, _, _ = self.client.post('/lg/manage/job/%s/tasks' % job, json_body={'state': 'active', 'update': {'state': 'retry'}})
        self.assertEqual(code, 200)
        self.assertEqual(self.client.get('/lg/adapter')[::2], (200, backlog(1, 0)))   # a retry is claimable at once
        code, _, _ = self.client.post('/lg/adapter/FOO', params={'timeout': 0.2})
        self.assertEqual(code, 200)
        self.assertEqual(self.client.get('/lg/adapter')[::2], (200, backlog(0, 1)))
        # a lease that ran out is claimable again, and still out until someone claims or finishes it
        wait_until(lambda: self.client.get('/lg/adapter')[2] == backlog(1, 1), 10, 'the lease to run out', 0.05)

    def test_flow_active_means_claimable_now(self):
        job = self.make({'FOO': {'query': 'n()', 'limit': 1}}, nodes=1)
        active = lambda: self.client.get('/lg/job/%s/adapters/FOO' % job)[2]['flows']['n()']['status']['active']
        self.assertTrue(active())                                       # stream to read
        self.assertEqual(self.client.post('/lg/adapter/FOO', params={'timeout': 0.2})[0], 200)
        self.assertFalse(active())                                      # the only work is leased
        wait_until(active, 10, 'the lease to run out', 0.05)            # claimable again
        self.assertEqual(self.client.post('/lg/manage/job/%s/config' % job, json_body={'enabled': False})[0], 200)
        self.assertFalse(active())                                      # a disabled job has nothing to claim

    def test_caught_up_flow_skips_writes_it_does_not_match(self):
        """lg-lite's catch-up: a write a caught-up flow finds nothing in moves its bookmark past it, so the job is not ready."""
        job = self.make({'FOO': {'query': "n(type='hit')"}}, nodes=1)
        flow = lambda: self.client.get('/lg/job/%s/adapters/FOO' % job)[2]['flows']["n(type='hit')"]['status']
        write = lambda t: self.client.post('/lg/manage/job/%s' % job, json_body={'nodes': [{'type': t, 'value': '1'}]})[2]['pos']
        self.assertEqual(self.client.get('/lg/adapter/FOO')[::2], (200, {}))
        self.assertFalse(flow()['active'])
        pos = write('miss')
        self.assertEqual((flow()['pos'], flow()['active']), (pos, False))   # moved past the write, which held no match
        self.assertEqual(self.client.get('/lg/adapter/FOO')[::2], (200, {}))
        pos = write('hit')
        self.assertEqual((flow()['pos'], flow()['active']), (pos - 1, True))  # stays on the write that matched
        self.assertEqual(self.client.get('/lg/adapter/FOO')[2], {"n(type='hit')": {'ready': 1, 'active': 0}})
        self.assertEqual(self.claim('FOO')[0]['length'], 1)

    def test_user_pause_is_apart_from_enabled(self):
        job = self.make({'PZ': {'query': 'n()', 'limit': 1}}, nodes=2, roles={'alice': ['r']})
        c = self.client
        backlog = lambda: c.get('/lg/adapter/PZ')[2].get('n()', {}).get('ready', 0)
        cfg = lambda: c.get('/lg/manage/job/%s/config' % job)[2]
        paused = lambda v, **p: c.post('/lg/job/%s/paused' % job, json_body={'paused': v}, params=p)[0]
        self.assertEqual((cfg()['enabled'], cfg()['paused'], backlog()), (True, False, 1))
        self.assertEqual(paused(True, user='bob'), 404)                 # scoped like the job's other routes
        self.assertEqual(paused(True, user='alice'), 200)
        self.assertEqual((cfg()['enabled'], cfg()['paused']), (True, True))
        self.assertEqual(backlog(), 0)                                   # no work while paused
        self.assertEqual(c.post('/lg/adapter/PZ', params={'wait': 0})[0], 204)
        self.assertFalse(c.get('/lg/job/%s/adapters/PZ' % job)[2]['flows']['n()']['status']['active'])
        self.assertEqual(c.get('/lg/job/%s/delta' % job, params={'pos': 0})[2][0]['paused'], True)
        for bad in ({'paused': 1}, {'paused': True, 'enabled': True}, {}, []):
            self.assertEqual(c.post('/lg/job/%s/paused' % job, json_body=bad)[0], 400, bad)
        # the operator's switch is its own: disabling and enabling leaves the pause, and resuming does not enable
        self.assertEqual(c.post('/lg/manage/job/%s/config' % job, json_body={'enabled': False})[0], 200)
        self.assertEqual(paused(False), 200)
        self.assertEqual((cfg()['enabled'], cfg()['paused'], backlog()), (False, False, 0))
        self.assertEqual(c.post('/lg/manage/job/%s/config' % job, json_body={'enabled': True, 'paused': True})[0], 200)
        self.assertEqual(backlog(), 0)                                   # the middleware can set the pause too
        self.assertEqual(paused(False), 200)
        self.assertEqual(backlog(), 1)
        self.assertEqual(c.post('/lg/adapter/PZ', params={'wait': 0})[0], 200)

    def test_flow_pos_rules(self):
        job = self.make({'FOO': {'query': 'n()', 'limit': 1}})
        for _ in range(3):
            self.claim('FOO')
        code, _, _ = self.client.post('/lg/adapter/FOO')
        self.assertEqual(code, 204)
        url = '/lg/manage/job/%s/adapters/FOO' % job
        # 1 is the beginning: the stream is read again
        code, _, _ = self.client.post(url, json_body={'pos': 1})
        self.assertEqual(code, 200)
        self.claim('FOO')
        # 0 is now: the stream skips what was written since and the buffer is dropped
        code, _, _ = self.client.post('/lg/manage/job/%s' % job, json_body={'nodes': [{'type': 'a', 'value': 'skipped'}]})
        self.assertEqual(code, 200)
        code, _, _ = self.client.post(url, json_body={'pos': 0})
        self.assertEqual(code, 200)
        code, _, _ = self.client.post('/lg/adapter/FOO')
        self.assertEqual(code, 204)
        # a new flow starts from now, so it sees only what is written afterwards
        code, _, _ = self.client.post('/lg/manage/job/%s/adapters/BAR' % job, json_body={'query': 'n()', 'limit': 1})
        self.assertEqual(code, 200)
        code, _, _ = self.client.post('/lg/adapter/BAR')
        self.assertEqual(code, 204)
        code, _, _ = self.client.post('/lg/manage/job/%s' % job, json_body={'nodes': [{'type': 'a', 'value': 'new'}]})
        self.assertEqual(code, 200)
        self.claim('BAR')

    def test_flow_pos_counts_txns(self):
        # a position is a txn id however many records it wrote; below 1 it counts txns back from now, the txn of the
        # configuring write (which is a txn of its own, so each case gets a fresh job: an earlier rewind would count)
        for pos, chains in ((1, 8), (2, 5), (3, 3), (-1, 3), (-2, 5), (-3, 8), (-100, 8), (99, 0), (0, 0)):
            job = self.make({'FOO': {'query': 'n()', 'limit': 100}})    # txn 1: three nodes
            for vals in ('34', '567'):                                  # txn 2: two nodes, txn 3: three
                code, _, _ = self.client.post('/lg/manage/job/%s' % job, json_body={'nodes': [{'type': 'a', 'value': v} for v in vals]})
                self.assertEqual(code, 200)
            code, _, written = self.client.post('/lg/manage/job/%s/adapters/FOO' % job, json_body={'pos': pos})   # txn 4, when it changes the start
            self.assertEqual(code, 200, pos)
            # the claim's timeout is the task's: a short one could expire under load and hand an earlier iteration's task out again
            code, _, data = self.client.post('/lg/adapter/FOO')
            self.assertEqual((code, data[0]['length'] if chains else None), (200 if chains else 204, chains or None), pos)
            code, _, cfg = self.client.get('/lg/job/%s/adapters' % job)
            self.assertEqual(cfg['FOO']['flows']['n()']['status']['pos'], written['pos'], pos)   # read back as the next txn: one past the last

    def test_autotask_false_generates_nothing_but_injection_works(self):
        job = self.make({'FOO': {'query': 'n()', 'limit': 1, 'autotask': False}})
        code, _, work = self.client.get('/lg/adapter')
        self.assertEqual(work, {})
        code, _, _ = self.client.post('/lg/adapter/FOO')
        self.assertEqual(code, 204)
        code, _, data = self.client.post('/lg/manage/job/%s/adapters/FOO/inject' % job)
        self.assertEqual(code, 200)
        self.assertEqual(data, {'chains': 3})
        self.assertEqual(self.tasks(job), [])                           # injected records are buffered, not tasks
        code, _, cfgs = self.client.get('/lg/job/%s/adapters' % job)
        self.assertEqual(cfgs['FOO']['flows']['n()']['status']['qlen'], 3)
        for left in (2, 1, 0):
            self.claim('FOO')
            code, _, cfgs = self.client.get('/lg/job/%s/adapters' % job)
            self.assertEqual(cfgs['FOO']['flows']['n()']['status']['qlen'], left)
        self.assertEqual([(t['state'], t['retries']) for t in self.tasks(job)], [('active', 0)] * 3)    # a first handout does not count as a retry

    def test_inject_by_query_takes_a_filter(self):
        job = self.make({'FOO': {'query': 'n()', 'limit': 2, 'autotask': False}}, nodes=5)
        code, _, data = self.client.post('/lg/manage/job/%s/adapters/FOO/inject' % job, json_body={'filter': "1(value='1')"})
        self.assertEqual(code, 200)
        self.assertEqual(data, {'chains': 1})
        code, _, _ = self.client.post('/lg/manage/job/%s/adapters/NOPE/inject' % job)
        self.assertEqual(code, 404)                                     # injecting needs a flow
        code, _, _ = self.client.post('/lg/manage/job/%s/adapters/FOO/inject' % job, json_body=[[1]])
        self.assertEqual(code, 400)                                     # the body is parameters, not records
        code, data = self.client.post('/lg/manage/job/%s/adapters/FOO/inject' % job, params={'filter': "1(value='none')"}, json_body={'filter': "1(value='1')"})[::2]
        self.assertEqual((code, data), (200, {'chains': 0}))            # the query string wins

    def test_inject_by_query_bypasses_the_stored_filter(self):
        job = self.make({'FOO': {'query': 'n()', 'limit': 2, 'autotask': False, 'filter': "1(value='1')"}}, nodes=5)
        code, _, data = self.client.post('/lg/manage/job/%s/adapters/FOO/inject' % job)
        self.assertEqual(code, 200)
        self.assertGreater(data['chains'], 1)                           # the flow's own filter would have left one
        code, _, data = self.client.post('/lg/manage/job/%s/adapters/FOO/inject' % job, json_body={'filter': "1(value='1')"})
        self.assertEqual(data, {'chains': 1})                           # a filter in the request still narrows it

    def test_inject_queues_each_record_once(self):
        # two parallel edges, left out of the records by n()->n(): the query answers [A,B] once, and inject queues it once
        query = "n(type='h')->n(type='h')"
        job = self.make_job({'adapters': {'FOO': {'query': query, 'limit': 10, 'autotask': False}},
                             'nodes': [{'type': 'h', 'value': v} for v in 'AB'],
                             'edges': [{'type': t, '$src': {'type': 'h', 'value': 'A'}, '$tgt': {'type': 'h', 'value': 'B'}} for t in ('k1', 'k2')]})
        code, _, got = self.client.get('/lg/job/%s/query' % job, params={'query': query})
        self.assertEqual((code, len(chains(got))), (200, 1))
        code, _, data = self.client.post('/lg/manage/job/%s/adapters/FOO/inject' % job)
        self.assertEqual((code, data), (200, {'chains': 1}))
        claimed = self.claim('FOO')
        self.assertEqual([[e['value'] for e in rec] for rec in claimed[1:]], [['A', 'B']])

    def test_task_get_returns_the_records(self):
        job = self.make({'FOO': {'query': 'n()', 'limit': 3}})
        claimed = self.claim('FOO')
        task = claimed[0]['task']
        code, _, got = self.client.get('/lg/job/%s/tasks/%s' % (job, task))
        self.assertEqual(code, 200)
        self.assertEqual(got[0]['task'], task)
        self.assertEqual(len(got), 4)
        self.assertEqual(got[1:], claimed[1:])

    def test_claim_and_get_carry_job_and_priority(self):
        job = self.make({'FOO': {'query': 'n()', 'limit': 3}}, priority=7)
        code, headers, claimed = self.client.post('/lg/adapter/FOO', params={'timeout': 60})
        self.assertEqual(code, 200)
        where = '/lg/adapter/FOO/%s/%s' % (job, claimed[0]['task'])
        self.assertEqual(claimed[0]['job'], job)
        self.assertEqual(headers['location'], where)          # the URL is in the header only, and the body names its parts
        self.assertEqual((task_path(claimed[0]), 'location' in claimed[0]), (where, False))
        code, _, err = self.client.post('/lg/adapter/BAR/%s/%s' % (job, claimed[0]['task']), json_body={'state': 'done'})
        self.assertEqual((code, err['message']), (404, 'no such task'))  # another adapter's task is not found under its name
        self.assertEqual((claimed[0]['priority'], headers['x-lg-priority']), (7, '7'))
        code, _, got = self.client.get('/lg/job/%s/tasks/%s' % (job, claimed[0]['task']))
        self.assertEqual((got[0]['job'], task_path(got[0]), got[0]['priority'], 'location' in got[0]), (job, where, 7, False))
        self.assertTrue(all(k not in t for t in self.tasks(job) for k in ('job', 'location', 'priority')))

    def test_task_header_is_the_old_status_object(self):
        job = self.make({'FOO': {'query': 'n()', 'limit': 3, 'timeout': 30}})
        before = time.time()
        head = self.claim('FOO')[0]
        for header in (head, self.tasks(job)[0]):
            self.assertEqual({k: header[k] for k in ('adapter', 'query', 'state', 'retries', 'timeout', 'details', 'length')},
                             {'adapter': 'FOO', 'query': 'n()', 'state': 'active', 'retries': 0, 'timeout': 60, 'details': None, 'length': 3})
            self.assertTrue(isinstance(header['timestamp'], float) and before - 1 <= header['timestamp'] <= time.time() + 1)
            self.assertTrue(not {'records', 'updated'} & set(header))

    def test_claimed_is_set_by_the_claim_only(self):
        job = self.make({'FOO': {'query': 'n()', 'limit': 1}}, nodes=1)
        before = time.time()
        head = self.claim('FOO')[0]
        task = head['task']
        self.assertTrue(isinstance(head['claimed'], float) and before - 1 <= head['claimed'] <= time.time() + 1)
        listed = self.tasks(job)[0]
        self.assertEqual(listed['claimed'], head['claimed'])
        # a touch to any time moves `timestamp` but not `claimed`
        url = self.client.task_url(job, task)
        code, _, _ = self.client.post(url, json_body={'state': ['active'], 'touch': FUTURE, 'timeout': 5})
        self.assertEqual(code, 200)
        after = self.tasks(job)[0]
        self.assertEqual((after['timestamp'], after['claimed']), (FUTURE, head['claimed']))
        # claimed again after the timeout lapses (a past touch), the stamp is the new claim
        code, _, _ = self.client.post(url, json_body={'state': ['active'], 'touch': PAST, 'timeout': 5})
        self.assertEqual(code, 200)
        again = self.claim('FOO')[0]
        self.assertEqual((again['task'], again['retries']), (task, 1))
        self.assertGreaterEqual(again['claimed'], head['claimed'])
        # injecting makes no task: its records are buffered until a claim builds one
        code, _, injected = self.client.post('/lg/manage/job/%s/adapters/FOO/inject' % job, json_body={'query': 'n()'})
        self.assertIn(code, (200, 201, 202))
        self.assertEqual(len(self.tasks(job)), 1)                       # the injected records wait in the buffer

    def test_claim_params_query_ignore_job_limit(self):
        a = self.make({'FOO': {'query': 'n()', 'limit': 1, 'autotask': False}}, nodes=2)
        b = self.make({'FOO': {'query': 'n()', 'limit': 1, 'autotask': False}}, nodes=2)
        code, _, _ = self.client.post('/lg/manage/job/%s/adapters/FOO' % a, json_body={'query': "n(value='1')", 'limit': 5, 'autotask': False})
        self.assertEqual(code, 200)
        for query, chains in (('n()', 2), ("n(value='1')", 1)):
            code, _, data = self.client.post('/lg/manage/job/%s/adapters/FOO/inject' % a, params={'query': query})
            self.assertEqual((code, data), (200, {'chains': chains}))
        code, _, data = self.client.post('/lg/manage/job/%s/adapters/FOO/inject' % a, json_body={'query': 'n(value=7)'})
        self.assertEqual(code, 404)
        self.assertEqual(self.tasks(a), [])
        # a pinned query is served alone
        code, _, got = self.client.post('/lg/adapter/FOO', params={'timeout': 60, 'query': "n(value='1')", 'job': a})
        self.assertEqual((code, got[0]['query'], got[0]['job']), (200, "n(value='1')", a))
        code, _, _ = self.client.post('/lg/adapter/FOO', params={'timeout': 60, 'query': "n(value='1')", 'job': a})
        self.assertEqual(code, 204)
        # ignore skips an open task, job picks the job whatever the index says
        left = []
        for _ in range(2):
            code, _, got = self.client.post('/lg/adapter/FOO', params={'timeout': 60, 'job': a, 'query': 'n()'})
            self.assertEqual(code, 200)
            left.append(got[0]['task'])
        for task in left:
            code, _, _ = self.client.post(self.client.task_url(a, task), json_body={'state': 'retry'})
            self.assertEqual(code, 200)
        code, _, _ = self.client.post('/lg/manage/job/%s/adapters/FOO/inject' % b)
        self.assertEqual(code, 200)
        code, _, got = self.client.post('/lg/adapter/FOO', params={'timeout': 60, 'ignore': left, 'job': [b, a]})
        self.assertEqual((code, got[0]['job']), (200, b))
        code, _, got = self.client.post('/lg/adapter/FOO', json_body={'timeout': 60, 'ignore': left, 'job': a})
        self.assertEqual(code, 204)
        code, _, got = self.client.post('/lg/adapter/FOO', json_body={'timeout': 60, 'job': a})
        self.assertEqual((code, got[0]['task']), (200, left[0]))
        # limit overrides the flow's for the task built by this claim
        c = self.make({'FOO': {'query': 'n()', 'limit': 1}}, nodes=5)
        code, _, got = self.client.post('/lg/adapter/FOO', params={'timeout': 60, 'job': c, 'limit': 3})
        self.assertEqual((code, got[0]['length']), (200, 3))
        code, _, _ = self.client.post('/lg/adapter/FOO', params={'limit': 'many'})
        self.assertEqual(code, 400)

    def test_open_tasks_go_out_in_ready_order(self):
        """A retry first, then lapsed tasks in the order they lapsed, whatever order they were made in (lg-lite's retry index)."""
        job = self.make({'FOO': {'query': 'n()', 'limit': 1}})
        made = [self.claim('FOO')[0]['task'] for _ in range(3)]
        url = lambda t: self.client.task_url(job, t)
        for task, touch in ((made[0], PAST + 100), (made[1], PAST)):
            self.assertEqual(self.client.post(url(task), json_body={'state': ['active'], 'touch': touch, 'timeout': 5})[0], 200)
        self.assertEqual(self.client.post(url(made[2]), json_body={'state': 'retry'})[0], 200)
        self.assertEqual([self.claim('FOO')[0]['task'] for _ in range(3)], [made[2], made[1], made[0]])
        self.assertEqual(self.client.post('/lg/adapter/FOO')[0], 204)

    def test_timeout_zero_never_expires(self):
        job = self.make({'FOO': {'query': 'n()'}, 'BAR': {'query': 'n()', 'timeout': 0}, 'BAZ': {'query': 'n()'}}, nodes=1)
        code, _, foo = self.client.post('/lg/adapter/FOO', params={'timeout': 0})
        self.assertEqual(code, 200)
        self.claim('BAR')
        # a control that does expire: once it has been handed out a second time, the clock has run past the other two
        code, _, _ = self.client.post('/lg/adapter/BAZ', params={'timeout': 0.05})
        self.assertEqual(code, 200)
        def reclaimed():
            code, _, data = self.client.post('/lg/adapter/BAZ', params={'timeout': 60})
            return data if code == 200 else None
        self.assertEqual(wait_until(reclaimed, 10, 'the control task to expire', 0.05)[0]['retries'], 1)
        self.assertEqual({t['state'] for t in self.tasks(job)}, {'active'})
        for adapter in ('FOO', 'BAR', 'BAZ'):
            code, _, _ = self.client.post('/lg/adapter/' + adapter)
            self.assertEqual(code, 204)
        # a timeout set on the task makes it expire again, and it is handed out a second time
        code, _, _ = self.client.post('/lg/manage/job/%s/tasks' % job, json_body={'task': foo[0]['task'], 'update': {'timeout': 0.05, 'touch': True}})
        self.assertEqual(code, 200)
        def claimed():
            code, _, data = self.client.post('/lg/adapter/FOO', params={'timeout': 60})
            return data if code == 200 else None
        again = wait_until(claimed, 10, 'the expired task to be claimable again', 0.05)
        self.assertEqual((again[0]['task'], again[0]['retries']), (foo[0]['task'], 1))

    def test_result_post_takes_touch_and_timeout(self):
        job = self.make({'FOO': {'query': 'n()', 'limit': 1}})
        a, b, c = self.claim('FOO'), self.claim('FOO'), self.claim('FOO')
        url = '/lg/adapter/FOO/%s/' % job
        before = {t['task']: t['timestamp'] for t in self.tasks(job)}
        code, _, _ = self.client.post(url + a[0]['task'], json_body={'state': 'retry', 'touch': False, 'timeout': 5})
        self.assertEqual(code, 200)
        code, _, _ = self.client.post(url + b[0]['task'], json_body={'state': 'retry', 'timeout': None})
        self.assertEqual(code, 200)
        after = {t['task']: t for t in self.tasks(job)}
        self.assertEqual(after[a[0]['task']]['timestamp'], before[a[0]['task']])
        self.assertGreater(after[b[0]['task']]['timestamp'], before[b[0]['task']])
        self.assertEqual((after[a[0]['task']]['timeout'], after[b[0]['task']]['timeout']), (5, 0))
        for bad in ('yes', -1, [1]):
            code, _, _ = self.client.post(url + c[0]['task'], json_body={'touch': bad})
            self.assertEqual(code, 400)
        self.assertEqual({t['task']: t['state'] for t in self.tasks(job)}[c[0]['task']], 'active')

    def test_touch_timestamp_sets_the_timeout_base(self):
        job = self.make({'FOO': {'query': 'n()', 'limit': 1}}, nodes=1)
        task = self.claim('FOO')[0]['task']
        url = self.client.task_url(job, task)
        # a timestamp far ahead: the task would not expire during the test; a past one expires at once
        code, _, _ = self.client.post(url, json_body={'state': ['active'], 'touch': FUTURE, 'timeout': 5})
        self.assertEqual(code, 200)
        self.assertEqual(self.tasks(job)[0]['timestamp'], FUTURE)
        code, _, _ = self.client.post('/lg/adapter/FOO', params={'timeout': 60})
        self.assertEqual(code, 204)
        code, _, _ = self.client.post(url, json_body={'state': ['active'], 'touch': PAST, 'timeout': 5})
        self.assertEqual(code, 200)
        self.assertEqual(self.tasks(job)[0]['timestamp'], PAST)
        again = self.claim('FOO')
        self.assertEqual((again[0]['task'], again[0]['retries']), (task, 1))

    def test_result_post_state_guard(self):
        job = self.make({'FOO': {'query': 'n()', 'limit': 1}}, nodes=2)
        a, b = self.claim('FOO'), self.claim('FOO')
        url = '/lg/adapter/FOO/%s/' % job
        marker = {'nodes': [{'type': 'guard', 'value': 'x'}]}
        code, _, _ = self.client.post(url + a[0]['task'], json_body={'state': 'error', 'details': 'bad'})
        self.assertEqual(code, 200)
        # a finished task is not an allowed current state: refused, and nothing in the post is written
        code, _, err = self.client.post(url + a[0]['task'], json_body=dict(marker, state='done'))
        self.assertEqual(code, 400)
        self.assertIn("current task state 'error' not in allowed: active, idle", err['message'])
        code, _, found = self.client.post('/lg/job/%s/query' % job, json_body={'query': "n(type='guard')"})
        self.assertEqual((code, chains(found)), (200, []))
        # a list names the allowed current states and changes nothing
        code, _, err = self.client.post(url + b[0]['task'], json_body={'state': ['idle', 'retry']})
        self.assertEqual(code, 400)
        self.assertIn("current task state 'active' not in allowed: retry, idle", err['message'])
        code, _, _ = self.client.post(url + b[0]['task'], json_body={'state': ['active', 'retry']})
        self.assertEqual(code, 200)
        self.assertEqual({t['task']: t['state'] for t in self.tasks(job)}[b[0]['task']], 'active')
        # an object maps each allowed current state to its new one
        code, _, _ = self.client.post(url + b[0]['task'], json_body={'state': {'idle': 'done', 'active': 'retry'}})
        self.assertEqual(code, 200)
        self.assertEqual({t['task']: t['state'] for t in self.tasks(job)}[b[0]['task']], 'retry')
        code, _, err = self.client.post(url + b[0]['task'], json_body={'state': {'active': 'done'}})
        self.assertEqual(code, 400)
        self.assertIn("current task state 'retry' not in allowed: active", err['message'])
        # a retried task can be taken as retry -> done
        code, _, _ = self.client.post(url + b[0]['task'], json_body={'state': {'retry': 'done'}})
        self.assertEqual(code, 200)

    def test_void_and_active_are_result_targets(self):
        job = self.make({'FOO': {'query': 'n()', 'limit': 1}}, nodes=2)
        a, b = self.claim('FOO'), self.claim('FOO')
        url = '/lg/adapter/FOO/%s/' % job
        code, _, _ = self.client.post(url + a[0]['task'], json_body={'state': 'void'})
        self.assertEqual(code, 200)
        states = lambda: {t['task']: t['state'] for t in self.tasks(job)}
        self.assertEqual(states()[a[0]['task']], 'void')
        # a void task is finished: it is not an allowed current state, and nothing re-issues it
        code, _, err = self.client.post(url + a[0]['task'], json_body={})
        self.assertEqual(code, 400)
        self.assertIn("current task state 'void' not in allowed: active, idle", err['message'])
        code, _, _ = self.client.post('/lg/adapter/FOO', params={'timeout': 60})
        self.assertEqual(code, 204)
        # active is a valid target: keep the task alive with a new timeout
        code, _, _ = self.client.post(url + b[0]['task'], json_body={'state': {'active': 'active'}, 'timeout': 60})
        self.assertEqual(code, 200)
        code, _, _ = self.client.post(url + b[0]['task'], json_body={'state': 'idle'})
        self.assertEqual(code, 200)
        code, _, _ = self.client.post(url + b[0]['task'], json_body={'state': {'idle': 'active'}})
        self.assertEqual(code, 200)
        self.assertEqual(states()[b[0]['task']], 'active')
        # the bulk update takes void as well
        code, _, data = self.client.post('/lg/manage/job/%s/tasks' % job, json_body={'state': 'active', 'update': {'state': 'void'}})
        self.assertEqual((code, len(rows(data))), (200, 1))
        self.assertEqual(set(states().values()), {'void'})

    def test_idle_task_is_parked_until_moved_on(self):
        job = self.make({'FOO': {'query': 'n()', 'limit': 1}}, nodes=1)
        task = self.claim('FOO')[0]['task']
        url, mine = '/lg/job/%s/tasks' % job, '/lg/adapter/FOO/%s/' % job
        code, _, _ = self.client.post(mine + task, json_body={'state': 'idle'})
        self.assertEqual(code, 200)
        self.assertEqual([t['state'] for t in self.tasks(job, state='idle')], ['idle'])
        self.assertEqual(self.tasks(job, state=['active', 'retry']), [])
        # not work: nothing is handed out, now or after the timeout would have run out
        code, _, _ = self.client.post('/lg/adapter/FOO', params={'timeout': 0.05})
        self.assertEqual(code, 204)
        time.sleep(0.3)
        code, _, _ = self.client.post('/lg/adapter/FOO')
        self.assertEqual(code, 204)
        self.assertEqual([(t['state'], t['retries']) for t in self.tasks(job)], [('idle', 0)])
        # it still takes a result, and the bulk update wakes it
        code, _, _ = self.client.post(mine + task, json_body={'state': ['idle'], 'details': 'later'})
        self.assertEqual(code, 200)
        code, _, data = self.client.post(url, json_body={'state': 'idle', 'update': {'state': 'retry'}})
        self.assertEqual((code, [t['state'] for t in rows(data)]), (200, ['idle']))
        again = self.claim('FOO')[0]
        self.assertEqual((again['task'], again['retries']), (task, 1))
        code, _, data = self.client.post('/lg/manage/job/%s/tasks' % job, json_body={'state': 'active', 'update': {'state': 'idle'}})
        self.assertEqual((code, len(rows(data))), (200, 1))
        code, _, _ = self.client.post(mine + task, json_body={})
        self.assertEqual(code, 200)
        self.assertEqual([t['state'] for t in self.tasks(job)], ['done'])

    def test_result_post_details_only_when_present(self):
        job = self.make({'FOO': {'query': 'n()', 'limit': 1}}, nodes=1)
        task = self.claim('FOO')[0]['task']
        url = self.client.task_url(job, task)
        code, _, _ = self.client.post(url, json_body={'state': ['active'], 'details': 'keep me'})
        self.assertEqual(code, 200)
        code, _, _ = self.client.post(url, json_body={'state': ['active']})
        self.assertEqual(code, 200)
        self.assertEqual(self.tasks(job)[0]['details'], 'keep me')
        code, _, _ = self.client.post(url, json_body={'details': None})
        self.assertEqual(code, 200)
        self.assertIsNone(self.tasks(job)[0]['details'])

    def test_details_are_any_json_value(self):
        job = self.make({'FOO': {'query': 'n()', 'limit': 1}}, nodes=3)
        c = self.client
        tasks = [self.claim('FOO')[0]['task'] for _ in range(3)]
        trace = {'error': 'boom\u0000', 'retryable': False, 'trace': ['frame %d' % i for i in range(2000)]}
        values = [trace, 7, 'x' * 300]
        for task, value in zip(tasks, values):
            code, _, _ = c.post(c.task_url(job, task), json_body={'state': 'error', 'details': value})
            self.assertEqual(code, 200)
        listed = {t['task']: t['details'] for t in self.tasks(job)}
        self.assertEqual([listed[t] for t in tasks], values)
        self.assertEqual(c.get(c.task_url(job, tasks[0]))[2][0]['details'], trace)
        # the audit row keeps them whole
        self.assertEqual([(r['task'], r['details']) for r in self.audit_rows(job)], list(zip(tasks, values)))
        # at most 64 KiB (of the stored value: a string's bytes plus one); a refused post changes nothing
        url = c.task_url(job, tasks[2])
        code, _, err = c.post(url, json_body={'state': ['error'], 'details': 'y' * 65536})
        self.assertEqual(code, 400)
        self.assertIn('at most 65536 bytes', err['message'])
        code, _, err = c.post('/lg/manage/job/%s/tasks' % job, json_body={'update': {'details': ['z' * 70000]}})
        self.assertEqual(code, 400)
        self.assertEqual(self.tasks(job)[2]['details'], 'x' * 300)
        self.assertEqual(c.post(url, json_body={'state': ['error'], 'details': 'y' * 65535})[0], 200)
        self.assertEqual(c.post(url, json_body={'state': ['error'], 'details': 'x' * 300})[0], 200)
        # a dump carries them whole, and a restore gives them back
        new = str(uuid.uuid4())
        code, _, raw = c.get('/lg/manage/job/%s/dump' % job, raw=True)
        self.assertEqual(code, 200)
        self.assertEqual(c.request('PUT', '/lg/manage/job/%s/restore' % new, body=raw, headers={'Content-Type': 'application/json'})[0], 201)
        self.assertEqual({t['task']: t['details'] for t in self.tasks(new)}, listed)
        self.assertEqual(self.audit_rows(new), self.audit_rows(job))
        # a restore holds task and audit details to the same 64 KiB
        for tag in ('k', 'r'):
            big = json.loads(raw)
            next(e for e in big[1:] if e[0] == tag)[1]['details'] = 'z' * 70000
            code, _, err = c.request('PUT', '/lg/manage/job/%s/restore' % uuid.uuid4(), body=json.dumps(big),
                                     headers={'Content-Type': 'application/json'})
            self.assertEqual((code, err['error']), (400, 'BAD_ARG'), tag)

    def test_list_filters(self):
        a = self.make({'FOO': {'query': 'n()', 'limit': 1}, 'BAR': {'query': 'n()', 'limit': 1}})
        self.make({'FOO': {'query': 'n()', 'limit': 1}})
        for _ in range(3):
            self.claim('FOO')
        self.claim('BAR')
        every = self.tasks(a)
        self.assertEqual({t['adapter'] for t in every}, {'FOO', 'BAR'})
        foo = self.tasks(a, adapter='FOO')
        self.assertTrue(foo and all(t['adapter'] == 'FOO' for t in foo))
        one = every[0]['task']
        self.assertEqual([t['task'] for t in self.tasks(a, task=one)], [one])
        self.assertTrue(all('chains' not in t for t in every))
        withdata = self.tasks(a, data='true')
        self.assertTrue(all(len(t['chains']) == t['length'] for t in withdata))
        entity = withdata[0]['chains'][0][0]
        hit = self.tasks(a, id=entity['$ID'])
        self.assertTrue(hit and all(t['chains'] for t in hit))
        for state in ('bogus', 'active,retry'):
            code, _, err = self.client.get('/lg/job/%s/tasks' % a, params={'state': state})
            self.assertEqual(code, 400, state)

    def test_bulk_update_and_retry_counts(self):
        job = self.make({'FOO': {'query': 'n()', 'limit': 1}})
        for _ in range(3):
            self.claim('FOO')
        url = '/lg/manage/job/%s/tasks' % job
        code, _, data = self.client.post(url, json_body={'adapter': 'FOO', 'update': {'state': 'retry', 'retry': True, 'details': 'again'}})
        self.assertEqual(code, 200)
        self.assertEqual([t['state'] for t in rows(data)], ['active'] * 3)      # shown as they were before the update
        got = self.tasks(job)
        self.assertEqual({t['state'] for t in got}, {'retry'})
        self.assertEqual({t['details'] for t in got}, {'again'})
        self.assertEqual({t.get('retries') for t in got}, {1})
        # a reissued task counts another retry
        again = self.claim('FOO')
        self.assertEqual(again[0]['retries'], 2)
        code, _, data = self.client.post(url, json_body={'task': again[0]['task'], 'update': {'retry': 9, 'timeout': 30, 'touch': True}})
        self.assertEqual(code, 200)
        self.assertEqual([t['retries'] for t in self.tasks(job, task=again[0]['task'])], [9])
        code, _, data = self.client.delete('/lg/manage/job/%s/tasks' % job)
        self.assertEqual((code, len(rows(data))), (200, 3))
        self.assertEqual(self.tasks(job), [])

    def test_bulk_update_empty_selector_list_selects_nothing(self):
        job = self.make({'FOO': {'query': 'n()', 'limit': 1}})
        for _ in range(2):
            self.claim('FOO')
        url = '/lg/manage/job/%s/tasks' % job
        for sel in ({'id': []}, {'adapter': []}, {'task': []}):
            code, _, data = self.client.post(url, json_body=dict(sel, update={'state': 'void'}))
            self.assertEqual((code, rows(data)), (200, []), sel)
        self.assertEqual({t['state'] for t in self.tasks(job)}, {'active'})
        # omitting the selector selects every task
        code, _, data = self.client.post(url, json_body={'update': {'state': 'void'}})
        self.assertEqual((code, len(rows(data))), (200, 2))
        self.assertEqual({t['state'] for t in self.tasks(job)}, {'void'})

    def test_bulk_update_without_update_only_lists(self):
        job = self.make({'FOO': {'query': 'n()', 'limit': 1}}, nodes=2)
        for _ in range(2):
            self.claim('FOO')
        url = '/lg/job/%s/tasks' % job
        before = self.tasks(job)
        code, headers, data = self.client.post(url, json_body={'state': 'active'})
        self.assertEqual(code, 200)
        self.assertEqual([t['task'] for t in rows(data)], [t['task'] for t in before])
        self.assertNotIn('chains', rows(data)[0])
        self.assertEqual(self.tasks(job), before)
        # data asks for the records, as on the list; an id selects the tasks holding it and shows those records
        code, _, data = self.client.post(url, json_body={'data': True})
        self.assertTrue(all(t['chains'] for t in rows(data)))
        entity = rows(data)[0]['chains'][0][0]['$ID']
        code, _, data = self.client.post(url, json_body={'id': [entity]})
        self.assertEqual(code, 200)
        self.assertTrue(rows(data) and all(t['chains'] for t in rows(data)))
        code, _, _ = self.client.post(url, json_body={'state': 'bogus'})
        self.assertEqual(code, 400)
        code, _, _ = self.client.post(url, json_body={'data': 'yes'})
        self.assertEqual(code, 400)
        # paged as the list is: at most limit, then more and the cursor to continue after
        code, headers, data = self.client.post(url, json_body={'limit': 1})
        self.assertEqual((code, len(rows(data)), data[0].get('more')), (200, 1, True))
        self.assertEqual(headers.get('x-lg-more'), 'true')
        code, _, rest = self.client.post(url, json_body={'limit': 1, 'cursor': data[0]['cursor']})
        self.assertEqual((len(rows(rest)), rest[0].get('more')), (1, None))
        self.assertEqual([t['task'] for t in rows(data) + rows(rest)], [t['task'] for t in before])

    def test_bulk_update_shows_tasks_with_records_as_before(self):
        job = self.make({'FOO': {'query': 'n()', 'limit': 1}}, nodes=1)
        self.claim('FOO')
        code, _, data = self.client.post('/lg/manage/job/%s/tasks' % job, json_body={'data': True, 'update': {'state': 'void'}})
        self.assertEqual(code, 200)
        self.assertEqual([(t['state'], len(t['chains'])) for t in rows(data)], [('active', 1)])
        code, _, data = self.client.delete('/lg/manage/job/%s/tasks' % job, params={'data': 'true'})
        self.assertEqual(code, 200)
        self.assertEqual([(t['state'], len(t['chains'])) for t in rows(data)], [('void', 1)])
        self.assertEqual(self.tasks(job), [])

    def test_a_users_bulk_update_retries_or_voids(self):
        job = self.make({'FOO': {'query': 'n()', 'limit': 1}}, nodes=3)
        tasks = [self.claim('FOO')[0]['task'] for _ in range(3)]
        mine = '/lg/adapter/FOO/%s/' % job
        self.assertEqual(self.client.post(mine + tasks[0], json_body={'state': 'error'})[0], 200)
        self.assertEqual(self.client.post(mine + tasks[1], json_body={'state': 'done'})[0], 200)
        url = '/lg/job/%s/tasks' % job
        for update in ({'state': 'done'}, {'state': 'idle'}, {'state': 'active'}, {'state': 'delete'}, {'touch': True},
                       {'timeout': 5}, {'details': 'x'}, {'retry': 3}, {'state': 'retry', 'details': 'x'}):
            code, _, err = self.client.post(url, json_body={'update': update})
            self.assertEqual(code, 400, update)
        # every task but the active one, which is the adapter's
        code, _, data = self.client.post(url, json_body={'update': {'state': 'retry'}})
        self.assertEqual((code, sorted(t['task'] for t in rows(data))), (200, sorted(tasks[:2])))
        states = {t['task']: t['state'] for t in self.tasks(job)}
        self.assertEqual(states, {tasks[0]: 'retry', tasks[1]: 'retry', tasks[2]: 'active'})
        code, _, data = self.client.post(url, json_body={'state': 'active', 'update': {'state': 'void'}})
        self.assertEqual((code, rows(data)), (200, []))
        code, _, data = self.client.post(url, json_body={'state': 'retry', 'update': {'state': 'void'}})
        self.assertEqual((code, len(rows(data))), (200, 2))

    def test_bulk_update_in_chunks(self):
        job = self.make({'FOO': {'query': 'n()', 'limit': 1}}, nodes=5)
        tasks = sorted(self.claim('FOO')[0]['task'] for _ in range(5))
        url = '/lg/manage/job/%s/tasks' % job
        # an update that moves tasks out of the selection: the same body again until more is gone
        seen = []
        for _ in range(3):
            code, headers, data = self.client.post(url, json_body={'state': 'active', 'limit': 2, 'update': {'state': 'idle'}})
            self.assertEqual(code, 200)
            seen += [t['task'] for t in rows(data)]
            if not data[0].get('more'):
                break
            self.assertEqual((headers.get('x-lg-more'), headers.get('x-lg-cursor')), ('true', data[0]['cursor']))
        self.assertEqual(seen, tasks)
        # one that does not: follow the cursor
        seen, cursor = [], None
        while True:
            body = {'limit': 2, 'update': {'details': 'seen'}}
            if cursor:
                body['cursor'] = cursor
            code, _, data = self.client.post(url, json_body=body)
            self.assertEqual(code, 200)
            seen += [t['task'] for t in rows(data)]
            cursor = data[0].get('cursor')
            if not data[0].get('more'):
                break
        self.assertEqual(seen, tasks)
        self.assertEqual({t['details'] for t in self.tasks(job)}, {'seen'})

    def test_bulk_delete(self):
        job = self.make({'FOO': {'query': 'n()', 'limit': 1}, 'BAR': {'query': 'n()', 'limit': 1}}, nodes=3)
        foo = sorted(self.claim('FOO')[0]['task'] for _ in range(3))
        bar = self.claim('BAR')[0]['task']
        self.assertEqual(self.client.post('/lg/adapter/FOO/%s/%s' % (job, foo[0]), json_body={})[0], 200)
        url = '/lg/manage/job/%s/tasks' % job
        code, _, data = self.client.delete(url, params={'state': 'done'})
        self.assertEqual((code, [t['task'] for t in rows(data)]), (200, [foo[0]]))
        code, headers, data = self.client.delete(url, params={'adapter': 'FOO', 'limit': 1})   # pages: limit, then more
        self.assertEqual((code, [t['task'] for t in rows(data)], data[0].get('more')), (200, [foo[1]], True))
        self.assertEqual(headers.get('x-lg-more'), 'true')
        code, _, data = self.client.delete(url, params={'adapter': 'FOO'})
        self.assertEqual((code, [t['task'] for t in rows(data)], data[0].get('more')), (200, [foo[2]], None))
        self.assertEqual([t['task'] for t in self.tasks(job)], [bar])
        self.assertEqual(self.client.delete(url, params={'state': 'bogus'})[0], 400)
        # one task, whichever adapter's; adapters do not delete
        self.assertEqual(self.client.delete('/lg/adapter/BAR/%s/%s' % (job, bar))[0], 405)
        self.assertEqual(self.client.delete('%s/%s' % (url, bar))[0], 204)
        self.assertEqual(self.tasks(job), [])

    def test_adapter_task_fetch(self):
        job = self.make({'FOO': {'query': 'n()', 'limit': 1}}, nodes=0)
        c = self.client
        self.assertEqual(c.post('/lg/manage/job/%s/meta' % job, json_body={'owner': 'ann', 'x': 1})[0], 200)
        self.assertEqual(c.post('/lg/manage/job/%s/config' % job, json_body={'token': 's3'})[0], 200)
        self.assertEqual(c.post('/lg/manage/job/%s' % job, json_body={'nodes': [{'type': 'a', 'value': '0'}]})[0], 200)
        meta_rev = c.get('/lg/job/%s/meta' % job)[2]['$updateID']
        claimed = self.claim('FOO')
        task = claimed[0]['task']
        url = '/lg/adapter/FOO/%s/%s' % (job, task)
        code, _, data = self.client.get(url)
        self.assertEqual(code, 200)
        self.assertEqual((data[0]['task'], data[1:]), (task, claimed[1:]))       # the claim's shape and records
        self.assertNotIn('meta', data[0])
        # the meta as of the task's newest record, the config as it is now, each with the $updateID it was read at
        self.assertEqual(c.post('/lg/manage/job/%s/meta' % job, json_body={'owner': 'bob'})[0], 200)
        self.assertEqual(c.post('/lg/manage/job/%s/config' % job, json_body={'token': 's4'})[0], 200)
        config_rev = c.get('/lg/manage/job/%s/config' % job)[2]['$updateID']
        code, _, data = self.client.get(url, params={'meta': 'owner', 'config': 'token'})
        self.assertEqual((code, data[0]['meta'], data[0]['config'], data[1:]),
                         (200, {'$updateID': meta_rev, 'owner': 'ann'}, {'$updateID': config_rev, 'token': 's4'}, claimed[1:]))
        self.assertEqual(self.client.get('/lg/adapter/BAR/%s/%s' % (job, task))[0], 404)   # another adapter's task
        self.assertEqual(self.client.get(url, params={'user': 'alice'})[0], 400)          # unscoped, as every adapter route


class Test_ListDates(ServerCase):
    def test_date_filters_on_the_job_list(self):
        ids = []
        for _ in range(2):
            ids.append(self.make_job())
        for plain in (True, False):
            def listing(**params):
                if not plain:
                    params['summary'] = 'true'
                code, _, data = self.client.get('/lg/job', params=params)
                self.assertEqual(code, 200)
                return data if plain else [s['job'] for s in rows(data)]
            self.assertEqual(sorted(listing(created_after=PAST)), sorted(ids))
            self.assertEqual(listing(created_after=FUTURE), [])
            self.assertEqual(sorted(listing(created_before=FUTURE, modified_before=FUTURE)), sorted(ids))
            self.assertEqual(listing(created_before=PAST), [])
            self.assertEqual(listing(modified_after=FUTURE), [])


class Test_Status(ServerCase):
    def test_status_has_version_and_uptime(self):
        code, _, first = self.client.get('/lg/status')
        self.assertEqual(code, 200)
        self.assertTrue(isinstance(first['version'], str) and first['version'])
        second = wait_until(lambda: (lambda st: st if st['uptime'] > first['uptime'] else None)(self.client.get('/lg/status')[2]),
                            5, 'the uptime to advance')
        self.assertTrue(0 <= first['uptime'] < second['uptime'])

    def test_status_limits(self):
        code, _, st = self.client.get('/lg/status')
        self.assertEqual(code, 200)
        self.assertEqual(st['name'], 'lg')
        self.assertEqual(sorted(st['limits']), ['max_body', 'max_depth', 'max_header_bytes', 'max_headers', 'max_job_size', 'max_requests', 'max_restore', 'max_url', 'max_wait', 'query_budget', 'query_deadline_ms', 'query_max_time_ms', 'spool_at'])
        for name, v in st['limits'].items():
            self.assertTrue(isinstance(v, int) and v >= 0, name)
