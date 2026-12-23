import random
import sys
import time
import unittest

from lgclient import rows
from lgserver import ServerCase, Surface, SEED, TPS


class Test_Depth(ServerCase):
    def test_depth(self):
        client = self.client
        code, headers, data = client.post(Surface.create, json_body={'config': {'enabled': True}, 'meta': {'seed': 1, 'depth': 2, 'cost': 3}})
        self.assertEqual(code, 201)
        job = headers['location']

        N0 = {'type': 'foo', 'value': 'foo'}
        N1 = {'type': 'foo', 'value': 'bar'}
        N2 = {'type': 'foo', 'value': 'baz'}
        E0 = {'type': 'foo', '$src': N0, '$tgt': N1, '$cost': 1}
        E1 = {'type': 'foo', '$src': N1, '$tgt': N2, '$cost': 2}

        client.post(job.replace('/lg/job/', '/lg/manage/job/'), json_body={'nodes': [N0, N1, N2], 'edges': [E0, E1]})

        code, headers, data = client.get(job)
        for i in 0, 1, 2:
            self.assertNotIn('$depth', data['nodes'][i])

        # giving the first node depth 0 and cascades along edge costs
        client.post(job.replace('/lg/job/', '/lg/manage/job/'), json_body={'nodes': [dict(N0, **{'$depth': 0})]})

        code, headers, data = client.get(job)
        self.assertEqual([n['$depth'] for n in data['nodes']], [0, 1, 3])


class Test_LgLite(ServerCase):
    def test_adapter_loop(self):
        rnd = random.Random(SEED)

        def foo(task, records):
            return {'nodes': [{'$ID': n['$ID'], 'foo': True} for n, in records]}

        def bar(task, records):
            chains = []
            for n, in records:
                self.assertIn('foo', n)
                for _ in range(3):
                    chains.append([{'$ID': n['$ID']},
                                   {'type': '%s_bar' % n['type']},
                                   {'type': 'bar', 'value': 'bar%d' % rnd.randint(0, 99999)}])
            return {'chains': chains}

        def baz(task, records):
            chains = []
            for n1, e, n2 in records:
                if rnd.random() < 0.2:
                    chains.append([{'$ID': n2['$ID']}, {'type': 'baz'}, {'$ID': n1['$ID']}])
                if rnd.random() < 0.1:
                    chains.append([{'$ID': n1['$ID']}, {'type': 'baz', 'value': '%.2f' % rnd.random()}, {'$ID': n1['$ID']}])
            return {'chains': chains}

        handlers = {'FOO': foo, 'BAR': bar, 'BAZ': baz}
        configs = {'FOO': {'query': 'n()'},
                   'BAR': {'query': 'n(foo)', 'filter': '1(depth<3)'},
                   'BAZ': {'query': 'n()->e()->n()'}}

        client = self.client
        code, headers, data = client.post(Surface.create, json_body={
            'adapters': configs,
            'config': {'enabled': True},
            'nodes': [{'type': 'foo', 'value': str(i), '$depth': 0} for i in range(10)],
        })
        self.assertEqual(code, 201)
        job_id = data['job']

        code, headers, work = client.get('/lg/adapter')
        self.assertEqual(code, 200)
        progress = True
        deadline = time.time() + 120
        while work:
            self.assertLess(time.time(), deadline, 'adapter loop did not finish: %r' % (work,))
            if progress is False:
                now = time.time() * TPS
                time.sleep((1 - now + int(now)) / TPS)
            progress = False
            for adapter in work:
                code, headers, data = client.request(Surface.claim, '/lg/adapter/%s' % adapter,
                                                     params={'timeout': 1.0 / TPS})
                if code == 204:
                    continue
                self.assertEqual(code, 200)
                task = headers['location']

                try:
                    r = rnd.random()
                    if r < .20:
                        raise Exception('fake error')
                    elif r < .40:
                        continue  # simulated loss: the server must replay the task
                    result = handlers[adapter](*_records(data))
                    if result is None:
                        result = {}
                    progress = True
                except AssertionError:
                    raise
                except Exception as e:
                    result = {'state': 'error', 'details': str(e)}

                code, headers, _ = client.post(task, json_body=result)
                self.assertIn(code, (200, 204))

                # mark errored tasks for immediate retry
                code, headers, _ = client.post('/lg/job/%s/tasks' % job_id,
                                               json_body={'state': 'error', 'update': {'state': 'retry'}})
                self.assertEqual(code, 200)
            code, headers, work = client.get('/lg/adapter')
            self.assertEqual(code, 200)

        code, headers, tasks = client.get('/lg/job/%s/tasks' % job_id)
        tasks = rows(tasks)
        self.assertEqual(code, 200)
        self.assertTrue(tasks)
        self.assertTrue(all(t['state'] == 'done' for t in tasks))

        code, headers, _ = client.delete('/lg/manage/job/%s/tasks/%s' % (job_id, tasks[0]['task']))
        self.assertIn(code, (200, 204))

        code, headers, _ = client.delete('/lg/manage/job/%s/tasks' % job_id, params={'state': 'done'})
        self.assertEqual(code, 200)

        code, headers, _ = client.get(Surface.status(job_id))
        self.assertEqual(code, 200)

        code, headers, _ = client.delete(Surface.manage(job_id))
        self.assertEqual(code, 204)


def _records(data):
    """Claim body is [task, record0, ... recordN]; the handlers take (task, records)."""
    it = iter(data)
    return next(it), it


if __name__ == '__main__':
    unittest.main()
