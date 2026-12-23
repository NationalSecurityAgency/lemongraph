"""Adapter config routes and the task list state filter."""
import uuid

from lgclient import rows
from lgserver import ServerCase

NODES = [{'type': 'a', 'value': str(i)} for i in range(3)]


def current(cfg):
    """(query, settings and status in one dict) of the current flow in one adapter's read."""
    q = cfg['query']
    flow = dict(cfg['flows'][q])
    flow.update(flow.pop('status'))
    return q, flow


def names(cfgs):
    """The adapters of an all-adapters read (without its $updateID and $last_modified)."""
    return [k for k in cfgs if not k.startswith('$')]


class Test_Config(ServerCase):
    def make(self, adapters=None):
        body = {'config': {'enabled': True}, 'nodes': NODES}
        if adapters is not None:
            body['adapters'] = adapters
        return self.make_job(body)

    def test_get_one_and_missing(self):
        job = self.make({'FOO': {'query': 'n()', 'limit': 5}})
        code, _, cfg = self.client.get('/lg/job/%s/adapters/FOO' % job)
        self.assertEqual(code, 200)
        self.assertEqual(list(cfg), ['$updateID', '$last_modified', 'query', 'flows'])
        self.assertEqual((cfg['query'], list(cfg['flows'])), ('n()', ['n()']))
        cfg = cfg['flows']['n()']
        self.assertEqual(cfg['limit'], 5)
        self.assertIs(cfg['enabled'], True)
        self.assertEqual(sorted(cfg['status']), ['active', 'pos', 'qlen', 'tasks'])
        code, _, _ = self.client.get('/lg/job/%s/adapters/BAR' % job)
        self.assertEqual(code, 404)
        code, _, _ = self.client.get('/lg/job/%s/adapters/FOO' % uuid.uuid4())
        self.assertEqual(code, 404)

    def test_partial_update_inherits_query_and_keeps_tasks(self):
        job = self.make({'FOO': {'query': 'n()', 'limit': 1}})
        code, _, _ = self.client.post('/lg/adapter/FOO', params={'timeout': 60})
        self.assertEqual(code, 200)
        code, _, before = self.client.get('/lg/job/%s/tasks' % job)
        before = rows(before)
        self.assertEqual(len(before), 1)
        code, _, _ = self.client.post('/lg/manage/job/%s/adapters/FOO' % job, json_body={'timeout': 7})
        self.assertEqual(code, 200)
        code, _, cfg = self.client.get('/lg/job/%s/adapters/FOO' % job)
        query, cfg = current(cfg)
        self.assertEqual((query, cfg['timeout']), ('n()', 7))
        # the stream bookmark and the buffer survive: the two other matches are still waiting
        self.assertEqual(cfg['qlen'], 2)
        code, _, after = self.client.get('/lg/job/%s/tasks' % job)
        after = rows(after)
        self.assertEqual([t['task'] for t in after], [t['task'] for t in before])

    def test_new_adapter_tasks_existing_graph(self):
        job = self.make()
        code, _, tasks = self.client.get('/lg/job/%s/tasks' % job)
        tasks = rows(tasks)
        self.assertEqual(tasks, [])
        code, _, _ = self.client.post('/lg/manage/job/%s/adapters' % job, json_body={'FOO': {'query': 'n()', 'limit': 1, 'pos': 1}})
        self.assertEqual(code, 200)
        # a new flow starts from now; pos 1 reads the graph that is already there, and tasks are made when claimed
        for _ in range(3):
            code, _, _ = self.client.post('/lg/adapter/FOO', params={'timeout': 60})
            self.assertEqual(code, 200)
        code, _, _ = self.client.post('/lg/adapter/FOO')
        self.assertEqual(code, 204)
        code, _, tasks = self.client.get('/lg/job/%s/tasks' % job)
        tasks = rows(tasks)
        self.assertEqual(len(tasks), 3)
        code, _, cfgs = self.client.get('/lg/job/%s/adapters' % job)
        self.assertEqual(names(cfgs), ['FOO'])
        code, _, _ = self.client.post('/lg/manage/job/%s/adapters/BAR' % job, json_body={'query': "n(value='1')", 'limit': 1, 'pos': 1})
        self.assertEqual(code, 200)
        code, _, _ = self.client.post('/lg/adapter/BAR', params={'timeout': 60})
        self.assertEqual(code, 200)
        code, _, tasks = self.client.get('/lg/job/%s/tasks' % job)
        tasks = rows(tasks)
        self.assertEqual(len(tasks), 4)

    def test_bad_config_is_400_and_stores_nothing(self):
        job = self.make()
        for path, body in (('/lg/manage/job/%s/adapters', {'FOO': {'query': 'n()'}, 'BAR': {}}),
                           ('/lg/manage/job/%s/adapters', []),
                           ('/lg/manage/job/%s/adapters/FOO', {}),
                           ('/lg/manage/job/%s/adapters/FOO', {'query': 'n('}),
                           ('/lg/manage/job/%s/adapters/FOO', {'query': 'n()', 'limit': 'x'}),
                           ('/lg/manage/job/%s/adapters/FOO', {'query': 'n()', 'drain': 1}),
                           ('/lg/manage/job/%s/adapters/FOO', {'query': 'n()', 'flows': {'n(value=1)': {}}}),
                           ('/lg/manage/job/%s/adapters/FOO', {'query': 'n()', 'flows': {'n()': {'query': 'n()'}}}),
                           ('/lg/manage/job/%s/adapters', {'$delete': ['FOO']}),
                           ('/lg/manage/job/%s/adapters/FOO', [])):
            code, _, data = self.client.post(path % job, json_body=body)
            self.assertEqual(code, 400, (path, body))
            self.assertEqual(data['error'], 'BAD_ARG')
        code, _, cfgs = self.client.get('/lg/job/%s/adapters' % job)
        self.assertEqual(cfgs, {'$updateID': 0})

    def test_unknown_job_is_404(self):
        code, _, _ = self.client.post('/lg/manage/job/%s/adapters' % uuid.uuid4(), json_body={'FOO': {'query': 'n()'}})
        self.assertEqual(code, 404)


    def test_new_query_retires_the_old_one_which_keeps_draining(self):
        job = self.make({'FOO': {'query': "n(value='0')", 'limit': 1}})
        code, _, _ = self.client.post('/lg/manage/job/%s/adapters/FOO' % job, json_body={'query': "n(value='1')", 'pos': 1})
        self.assertEqual(code, 200)
        code, _, cfg = self.client.get('/lg/job/%s/adapters/FOO' % job)
        self.assertEqual(list(cfg['flows']), ["n(value='0')", "n(value='1')"])
        self.assertEqual(current(cfg)[0], "n(value='1')")
        old, new = cfg['flows']["n(value='0')"], cfg['flows']["n(value='1')"]
        # the new query takes the current flow's settings; the retired flow stops making tasks from the stream
        self.assertEqual((new['limit'], new['autotask'], new['start']), (1, True, 1))
        self.assertEqual(old['autotask'], False)
        # a flow is told apart by its query: re-posting the old one makes it current again and keeps its own settings
        code, _, _ = self.client.post('/lg/manage/job/%s/adapters/FOO' % job, json_body={'query': "n(value='0')", 'limit': 2})
        self.assertEqual(code, 200)
        code, _, cfg = self.client.get('/lg/job/%s/adapters/FOO' % job)
        self.assertEqual(current(cfg)[0], "n(value='0')")
        self.assertEqual(cfg['flows']["n(value='0')"]['limit'], 2)
        self.assertEqual(cfg['flows']["n(value='1')"]['limit'], 1)
        # an adapter listing shows the query of each flow
        code, _, cfgs = self.client.get('/lg/job/%s/adapters' % job)
        self.assertEqual(names(cfgs), ['FOO'])
        self.assertEqual(sorted(cfgs['FOO']['flows']), ["n(value='0')", "n(value='1')"])

    def test_versioned_like_meta(self):
        job = self.make({'FOO': {'query': 'n()', 'limit': 1}})
        code, _, cfg = self.client.get('/lg/job/%s/adapters/FOO' % job)
        rev = cfg['$updateID']
        self.assertGreater(rev, 0)
        # a claim moves the bookmark, which is progress, not configuration: the version stays
        code, _, claimed = self.client.post('/lg/adapter/FOO', params={'timeout': 60})
        self.assertEqual(claimed[0]['adapters_rev'], rev)
        code, _, cfg = self.client.get('/lg/job/%s/adapters/FOO' % job)
        self.assertEqual((cfg['$updateID'], cfg['flows']['n()']['status']['qlen']), (rev, 2))
        # a read posted back changes nothing: the job does not move, and the bookmark is not rewound
        code, _, written = self.client.post('/lg/manage/job/%s/adapters/FOO' % job, json_body=cfg)
        self.assertEqual(code, 200)
        code, _, again = self.client.get('/lg/job/%s/adapters/FOO' % job)
        self.assertEqual(again, cfg)
        code, _, written2 = self.client.post('/lg/manage/job/%s/adapters' % job, json_body={'FOO': {'limit': 2}})
        self.assertEqual(code, 200)
        self.assertEqual(written2['pos'], written['pos'] + 1)
        # the read's $updateID is now stale, and so is if_pos
        code, _, data = self.client.post('/lg/manage/job/%s/adapters/FOO' % job, json_body=cfg)
        self.assertEqual((code, data['error']), (409, 'CONFLICT'))
        code, _, data = self.client.post('/lg/manage/job/%s/adapters/FOO' % job, json_body={'limit': 3}, params={'if_pos': written['pos']})
        self.assertEqual((code, data['error']), (409, 'CONFLICT'))
        # a task built after the change records it; the property shows it with a history
        code, _, cfgs = self.client.get('/lg/job/%s/adapters' % job)
        code, _, claimed = self.client.post('/lg/adapter/FOO', params={'timeout': 60})
        self.assertEqual(claimed[0]['adapters_rev'], cfgs['$updateID'])
        self.assertEqual(cfgs['FOO']['flows']['n()']['limit'], 2)

    def test_flows_drain_and_query_selector(self):
        job = self.make({'FOO': {'query': "n(value='0')", 'limit': 1, 'pos': 1}})
        code, _, claimed = self.client.post('/lg/adapter/FOO', params={'timeout': 60})
        self.assertEqual(code, 200)
        task = claimed[0]['task']
        code, _, _ = self.client.post(self.client.task_url(job, task), json_body={'state': 'retry'})
        # flows changes a flow in place, without making it current
        code, _, _ = self.client.post('/lg/manage/job/%s/adapters/FOO' % job, json_body={'query': "n(value='1')"})
        code, _, _ = self.client.post('/lg/manage/job/%s/adapters/FOO' % job, json_body={'flows': {"n(value='0')": {'timeout': 5}}})
        self.assertEqual(code, 200)
        code, _, cfg = self.client.get('/lg/job/%s/adapters/FOO' % job)
        self.assertEqual((cfg['query'], cfg['flows']["n(value='0')"]['timeout']), ("n(value='1')", 5))
        # the task list selects by the query a task was made from
        code, _, old = self.client.get('/lg/job/%s/tasks' % job, params={'query': "n(value='0')"})
        self.assertEqual([t['task'] for t in rows(old)], [task])
        code, _, new = self.client.get('/lg/job/%s/tasks' % job, params={'query': "n(value='1')"})
        self.assertEqual(rows(new), [])
        # drain false abandons the retired flow: its waiting task is set aside
        code, _, _ = self.client.post('/lg/manage/job/%s/adapters/FOO' % job, json_body={'query': "n(value='2')", 'drain': False})
        self.assertEqual(code, 200)
        code, _, old = self.client.get('/lg/job/%s/tasks' % job, params={'query': "n(value='0')"})
        self.assertEqual([t['state'] for t in rows(old)], ['retry'])  # n(value='0') was not the one retired now
        code, _, _ = self.client.post('/lg/manage/job/%s/adapters/FOO' % job, json_body={'query': "n(value='0')"})
        code, _, _ = self.client.post('/lg/manage/job/%s/adapters/FOO' % job, json_body={'query': "n(value='2')", 'drain': False})
        code, _, old = self.client.get('/lg/job/%s/tasks' % job, params={'query': "n(value='0')"})
        self.assertEqual([t['state'] for t in rows(old)], ['void'])


class Test_TaskState(ServerCase):
    def test_state_filter(self):
        c = self.client
        job = self.make_job({
            'config': {'enabled': True}, 'adapters': {'FOO': {'query': 'n()', 'limit': 1}}, 'nodes': NODES})
        code, _, claimed = c.post('/lg/adapter/FOO', params={'timeout': 60})
        self.assertEqual(code, 200)
        # inject two more records, then claim twice: each claim builds a task from the buffer
        rec_id = claimed[1][0]['$ID']
        for _ in range(2):
            code, _, _ = c.post('/lg/manage/job/%s/adapters/FOO/inject' % job, json_body={'filter': '1($ID=%d)' % rec_id})
            self.assertEqual(code, 200)
        for _ in range(2):
            code, _, _ = c.post('/lg/adapter/FOO', params={'timeout': 60})
            self.assertEqual(code, 200)
        # park one task as retry, one stays active, one goes idle
        every = rows(c.get('/lg/job/%s/tasks' % job)[2])
        self.assertEqual(len(every), 3)
        for task, state in zip(every[:2], ('retry', 'idle')):
            code, _, _ = c.post(c.task_url(job, task['task']), json_body={'state': state})
            self.assertEqual(code, 200)
        code, _, retry = c.get('/lg/job/%s/tasks' % job, params={'state': 'retry'})
        self.assertEqual(len(rows(retry)), 1)
        code, _, active = c.get('/lg/job/%s/tasks' % job, params={'state': 'active'})
        active = rows(active)
        self.assertEqual(len(active), 1)
        code, _, both = c.get('/lg/job/%s/tasks' % job, params={'state': ['active', 'retry']})
        both = rows(both)
        self.assertEqual(len(both), 2)
        code, _, none = c.get('/lg/job/%s/tasks' % job, params={'state': 'done'})
        none = rows(none)
        self.assertEqual(none, [])
        # paging counts only matching tasks
        code, headers, page = c.get('/lg/job/%s/tasks' % job, params={'state': ['active', 'retry', 'idle'], 'limit': 1})
        page = rows(page)
        self.assertEqual((len(page), headers.get('x-lg-more')), (1, 'true'))
        code, _, data = c.get('/lg/job/%s/tasks' % job, params={'state': 'bogus'})
        self.assertEqual(code, 400)
        self.assertEqual(data['error'], 'BAD_ARG')


class Test_Batching(ServerCase):
    def test_stream_is_buffered_and_tasks_hold_up_to_limit(self):
        c = self.client
        job = self.make_job({
            'config': {'enabled': True}, 'adapters': {'FOO': {'query': 'n()', 'limit': 3}},
            'nodes': [{'type': 'a', 'value': str(i)} for i in range(5)]})
        code, _, tasks = c.get('/lg/job/%s/tasks' % job)
        tasks = rows(tasks)
        self.assertEqual(tasks, [])
        code, _, cfg = c.get('/lg/job/%s/adapters/FOO' % job)
        cfg = current(cfg)[1]
        self.assertEqual((cfg['limit'], cfg['qlen']), (3, 0))
        # the first claim reads the stream, takes `limit` records and buffers the other two
        code, _, claimed = c.post('/lg/adapter/FOO', params={'timeout': 60})
        self.assertEqual(code, 200)
        self.assertEqual(claimed[0]['length'], 3)
        self.assertEqual(len(claimed), 4)
        self.assertTrue(all(len(rec) == 1 for rec in claimed[1:]))
        code, _, cfg = c.get('/lg/job/%s/adapters/FOO' % job)
        self.assertEqual(current(cfg)[1]['qlen'], 2)
        # later writes wait in the graph: the next task drains the buffer first, then reads on to fill itself
        c.post('/lg/manage/job/%s' % job, json_body={'nodes': [{'type': 'a', 'value': 'x'}, {'type': 'a', 'value': 'y'}, {'type': 'a', 'value': 'z'}]})
        code, _, claimed = c.post('/lg/adapter/FOO', params={'timeout': 60})
        self.assertEqual((claimed[0]['length'], len(claimed)), (3, 4))
        values = [rec[0]['value'] for rec in claimed[1:]]
        self.assertEqual(values[:2], ['3', '4'])
        self.assertEqual(values[2], 'x')
        code, _, cfg = c.get('/lg/job/%s/adapters/FOO' % job)
        self.assertEqual(current(cfg)[1]['qlen'], 2)
        code, _, claimed = c.post('/lg/adapter/FOO', params={'timeout': 60})
        self.assertEqual([rec[0]['value'] for rec in claimed[1:]], ['y', 'z'])
        code, _, _ = c.post('/lg/adapter/FOO')
        self.assertEqual(code, 204)
        code, _, tasks = c.get('/lg/job/%s/tasks' % job)
        tasks = rows(tasks)
        self.assertEqual(sorted(t['length'] for t in tasks), [2, 3, 3])

    def test_limit_validation(self):
        c = self.client
        for bad in (-1, 100001, 'x', 1.5):
            code, _, data = c.post('/lg/manage/job', json_body={'adapters': {'FOO': {'query': 'n()', 'limit': bad}}})
            self.assertEqual((code, data['error']), (400, 'BAD_ARG'), bad)
        job = self.make_job(adapters={'FOO': {'query': 'n()', 'limit': 0}})
        code, _, cfg = c.get('/lg/job/%s/adapters/FOO' % job)
        self.assertEqual(current(cfg)[1]['limit'], 200)
