"""Optimistic concurrency: `if_pos` on a job write, `$updateID` in a record, and the `pos` that a query or a write answers with."""
import threading

from lgclient import Client, chains, head, task_path, written
from lgserver import ServerCase

COUNTER = "n(type='counter')"


class Base(ServerCase):
    def make(self, **body):
        body.setdefault('nodes', [{'type': 'counter', 'value': 'c', 'n': 0}])
        return self.make_job(body)

    def read(self, job, client=None, query=COUNTER, **params):
        code, headers, got = (client or self.client).get('/lg/job/%s/query' % job, params={'query': query, **params})
        self.assertEqual(code, 200)
        self.assertEqual(int(headers['x-lg-pos']), head(got)['pos'])    # the headers only mirror the body
        return head(got)['pos'], chains(got)

    def write(self, job, nodes, path='', client=None, **params):
        return (client or self.client).post(('/lg/job/%s%s' if path else '/lg/manage/job/%s%s') % (job, path), json_body={'nodes': nodes}, params=params)

    def counter(self, job):
        return self.read(job)[1][0][0]['n']


class Test_Position(Base):
    def test_plain_query_reports_where_it_stands(self):
        job = self.make()
        pos, _ = self.read(job)
        self.assertEqual(pos, 2)                                   # the create is txn 1
        self.assertEqual(self.write(job, [{'type': 'counter', 'value': 'c', 'n': 1}])[0], 200)
        self.assertEqual(self.read(job)[0], 3)
        self.assertEqual(self.write(job, [{'type': 'counter', 'value': 'c', 'n': 1}])[0], 200)    # changes nothing
        self.assertEqual(self.read(job)[0], 3)
        self.assertEqual(self.read(job, stop=1)[0], 2)             # as the job stood after txn 1
        self.assertEqual(self.read(job, stop=1000)[0], 3)          # a stop past the end is the present

    def test_an_empty_answer_is_the_header_and_trailer(self):
        job = self.make()
        code, _, got = self.query(job, "n(type='none')")
        self.assertEqual((code, got), (200, [{'pos': 2}, {'end': {'chains': 0}}]))

    def test_a_write_answers_with_the_position_it_leaves(self):
        job = self.make()
        for path, body in (('', {'nodes': [{'type': 'k', 'value': '1'}]}),
                           ('/data', {'nodes': [{'type': 'k', 'value': '2'}]}),
                           ('/meta', {'note': 'a'}),
                           ('/config', {'settings': {'s': 1}})):
            code, _, answer = self.client.post('/lg/manage/job/%s%s' % (job, path), json_body=body)
            self.assertEqual(code, 200, path)
            self.assertEqual(answer['pos'], self.read(job)[0], path)
        code, _, answer = self.write(job, [{'type': 'k', 'value': '2'}])                    # changes nothing
        self.assertEqual(answer['pos'], self.read(job)[0])

    def test_a_write_answer_is_the_next_if_pos(self):
        job = self.make()
        pos = self.read(job)[0]
        for i in range(1, 4):                                                                # no read in between
            code, _, answer = self.write(job, [{'type': 'counter', 'value': 'c', 'n': i}], if_pos=pos)
            self.assertEqual(code, 200)
            self.assertEqual(answer['pos'], pos + 1)
            pos = answer['pos']
        self.write(job, [{'type': 'other', 'value': 'x'}])
        self.assertEqual(self.write(job, [{'type': 'counter', 'value': 'c', 'n': 9}], if_pos=pos)[0], 409)
        self.assertEqual(self.counter(job), 3)

    def test_matches_a_delta(self):
        job = self.make()
        self.write(job, [{'type': 'counter', 'value': 'd'}])
        self.assertEqual(self.read(job)[0], self.client.get('/lg/job/%s/delta' % job)[2][0]['pos'])


class Test_IfPos(Base):
    def test_job_write(self):
        job = self.make()
        pos, _ = self.read(job)
        code, _, _ = self.write(job, [{'type': 'counter', 'value': 'c', 'n': 1}], if_pos=pos)
        self.assertEqual(code, 200)
        code, _, err = self.write(job, [{'type': 'counter', 'value': 'c', 'n': 2}, {'type': 'other', 'value': 'x'}], if_pos=pos)
        self.assertEqual((code, err['error']), (409, 'CONFLICT'))
        self.assertIn('job moved: position is %d, expected %d' % (pos + 1, pos), err['message'])
        self.assertEqual(self.counter(job), 1)                     # nothing of the refused body was applied
        self.assertEqual(self.read(job, query="n(type='other')")[1], [])

    def test_every_write_route(self):
        job = self.make()
        for path, body in (('', {'nodes': [{'type': 'k', 'value': '1'}]}),
                           ('/data', {'nodes': [{'type': 'k', 'value': '2'}]}),
                           ('/meta', {'note': 'a'}),
                           ('/config', {'settings': {'s': 1}})):
            pos, _ = self.read(job)
            self.assertEqual(self.client.post('/lg/manage/job/%s%s' % (job, path), json_body=body, params={'if_pos': pos})[0], 200, path)
            code, _, err = self.client.post('/lg/manage/job/%s%s' % (job, path), json_body=body, params={'if_pos': pos - 1})
            self.assertEqual((code, err['error']), (409, 'CONFLICT'), path)

    def test_zero_and_bad_values(self):
        job = self.make()
        self.assertEqual(self.write(job, [{'type': 'a', 'value': '1'}], if_pos=0)[0], 200)    # 0 is unconditional
        for bad in ('x', '-1', '1.5'):
            self.assertEqual(self.write(job, [{'type': 'a', 'value': '2'}], if_pos=bad)[0], 400, bad)
        self.assertEqual(self.write(job, [{'type': 'a', 'value': '2'}], if_pos=10 ** 6)[0], 409)

    def test_other_routes_do_not_take_it(self):
        job = self.make()
        self.assertEqual(self.client.post('/lg/job/%s/query' % job, json_body={'query': COUNTER}, params={'if_pos': 1})[0], 400)
        self.assertEqual(self.client.request('PUT', '/lg/manage/job/%s' % job, json_body={}, params={'if_pos': 1})[0], 400)

    def test_claims_and_tasks_do_not_move_it(self):
        job = self.make(adapters={'FOO': {'query': COUNTER}})
        pos, _ = self.read(job)
        code, _, task = self.client.post('/lg/adapter/FOO', params={'timeout': 60})
        self.assertEqual(code, 200)
        self.assertEqual(self.client.post(self.client.task_url(job, task[0]['task']), json_body={'state': 'done'})[0], 200)
        self.assertEqual(self.write(job, [{'type': 'counter', 'value': 'c', 'n': 5}], if_pos=pos)[0], 200)


class Test_UpdateID(Base):
    def node(self, job, value='c'):
        got = self.read(job, query="n(value='%s')" % value)[1]
        return got[0][0]

    def test_unchanged_applies_changed_conflicts(self):
        job = self.make()
        n = self.node(job)
        rec = {'type': 'counter', 'value': 'c', 'n': 1, '$updateID': n['$updateID']}
        self.assertEqual(self.write(job, [rec])[0], 200)
        code, _, err = self.write(job, [{**rec, 'n': 2}])          # the same stale token again
        self.assertEqual((code, err['error']), (409, 'CONFLICT'))
        self.assertEqual(self.counter(job), 1)

    def test_a_read_record_posts_back(self):
        job = self.make()
        n = self.node(job)
        n['n'] += 1
        self.assertEqual(self.write(job, [n])[0], 200)             # $ID, key, properties and $updateID, as read
        self.assertEqual(self.counter(job), 1)

    def test_conflict_applies_nothing(self):
        job = self.make()
        n = self.node(job)
        self.write(job, [{'type': 'counter', 'value': 'c', 'n': 7}])
        code, _, _ = self.write(job, [{'type': 'fresh', 'value': 'f'}, {'$ID': n['$ID'], 'n': 9, '$updateID': n['$updateID']}])
        self.assertEqual(code, 409)
        self.assertEqual(self.read(job, query="n(type='fresh')")[1], [])
        self.assertEqual(self.counter(job), 7)

    def test_unrelated_writes_do_not_conflict(self):
        job = self.make(nodes=[{'type': 'counter', 'value': 'c', 'n': 0}, {'type': 'counter', 'value': 'd', 'n': 0}])
        n = self.node(job)
        self.write(job, [{'type': 'counter', 'value': 'd', 'n': 1}])
        self.assertEqual(self.write(job, [{'$ID': n['$ID'], 'n': 1, '$updateID': n['$updateID']}])[0], 200)
        pos = self.read(job)[0]
        self.write(job, [{'type': 'counter', 'value': 'd', 'n': 2}])
        self.assertEqual(self.write(job, [{'type': 'counter', 'value': 'c', 'n': 2}], if_pos=pos)[0], 409)    # the job did move

    def test_zero_creates_if_absent(self):
        job = self.make()
        rec = {'type': 'lock', 'value': 'L', 'owner': 'a', '$updateID': 0}
        self.assertEqual(self.write(job, [rec])[0], 200)
        code, _, err = self.write(job, [{**rec, 'owner': 'b'}])
        self.assertEqual((code, err['error']), (409, 'CONFLICT'))
        self.assertEqual(self.read(job, query="n(type='lock')")[1][0][0]['owner'], 'a')
        n = self.node(job, 'c')
        self.assertEqual(self.write(job, [{'$ID': n['$ID'], 'n': 1, '$updateID': 0}])[0], 400)

    def test_deleted_is_a_conflict(self):
        job = self.make()
        n = self.node(job)
        self.assertEqual(self.write(job, [{'$ID': n['$ID'], '$delete': True}])[0], 200)
        code, _, data = self.write(job, [{'$ID': n['$ID'], 'n': 1, '$updateID': n['$updateID']}])
        self.assertEqual(code, 409)
        self.assertEqual(written(self.write(job, [{'$ID': n['$ID'], 'n': 1}])[2]), {'skipped': 1})     # without one it is dropped

    def test_delete_is_conditional(self):
        job = self.make()
        n = self.node(job)
        self.write(job, [{'type': 'counter', 'value': 'c', 'n': 3}])
        self.assertEqual(self.write(job, [{'$ID': n['$ID'], '$delete': True, '$updateID': n['$updateID']}])[0], 409)
        self.assertEqual(self.counter(job), 3)
        n = self.node(job)
        self.assertEqual(self.write(job, [{'$ID': n['$ID'], '$delete': True, '$updateID': n['$updateID']}])[0], 200)
        self.assertEqual(self.read(job)[1], [])

    def test_bad_value(self):
        job = self.make()
        for bad in ('x', -1, 1.5, True, None):
            self.assertEqual(self.write(job, [{'type': 'counter', 'value': 'c', '$updateID': bad}])[0], 400, repr(bad))

    def test_task_result(self):
        job = self.make(adapters={'FOO': {'query': COUNTER}})
        n = self.node(job)
        code, _, task = self.client.post('/lg/adapter/FOO', params={'timeout': 60})
        self.assertEqual(code, 200)
        self.write(job, [{'type': 'counter', 'value': 'c', 'n': 4}])
        url = task_path(task[0])
        code, _, _ = self.client.post(url, json_body={'state': 'done', 'nodes': [{'$ID': n['$ID'], 'n': 9, '$updateID': n['$updateID']}]})
        self.assertEqual(code, 409)
        self.assertEqual(self.counter(job), 4)
        n = self.node(job)
        code, _, _ = self.client.post(url, json_body={'state': 'done', 'nodes': [{'$ID': n['$ID'], 'n': 9, '$updateID': n['$updateID']}]})
        self.assertEqual(code, 200)                                # the refused post left the task open
        self.assertEqual(self.counter(job), 9)


class Test_Race(Base):
    """N clients each add one to a counter M times with a read-modify-write loop; no increment may be lost."""
    N, M = 6, 15

    def run_workers(self, job, step):
        retries = []
        errors = []

        def work():
            c = Client(sockpath=self.sock, timeout=30)
            try:
                for _ in range(self.M):
                    retries.append(step(job, c))
            except BaseException as e:  # noqa: BLE001 - handed to the test thread
                errors.append(e)
            finally:
                c.close()
        threads = [threading.Thread(target=work) for _ in range(self.N)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(120)
        self.assertFalse(errors, errors)
        self.assertEqual(self.counter(job), self.N * self.M)
        return sum(retries)

    def test_entity_level(self):
        def step(job, c):
            tries = 0
            while True:
                _, found = self.read(job, client=c)
                n = found[0][0]
                code, _, _ = self.write(job, [{'$ID': n['$ID'], 'n': n['n'] + 1, '$updateID': n['$updateID']}], client=c)
                if code == 200:
                    return tries
                self.assertEqual(code, 409)
                tries += 1
        self.assertGreater(self.run_workers(self.make(), step), 0, 'no contention was seen, so the test proves nothing')

    def test_job_level(self):
        def step(job, c):
            tries = 0
            while True:
                pos, found = self.read(job, client=c)
                n = found[0][0]
                code, _, _ = self.write(job, [{'$ID': n['$ID'], 'n': n['n'] + 1}], client=c, if_pos=pos)
                if code == 200:
                    return tries
                self.assertEqual(code, 409)
                tries += 1
        self.assertGreater(self.run_workers(self.make(), step), 0, 'no contention was seen, so the test proves nothing')

    def test_create_if_absent_has_one_winner(self):
        job = self.make()
        wins = []

        def grab(who):
            c = Client(sockpath=self.sock, timeout=30)
            try:
                code, _, _ = self.write(job, [{'type': 'lock', 'value': 'L', 'owner': who, '$updateID': 0}], client=c)
                if code == 200:
                    wins.append(who)
                else:
                    assert code == 409, code
            finally:
                c.close()
        threads = [threading.Thread(target=grab, args=(i,)) for i in range(self.N)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(60)
        self.assertEqual(len(wins), 1)
        self.assertEqual(self.read(job, query="n(type='lock')")[1][0][0]['owner'], wins[0])
