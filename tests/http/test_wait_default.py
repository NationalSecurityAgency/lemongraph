"""Long polling: what a request that says nothing about `wait` does, under the default, a lower cap and no cap. The harness
starts every server with --max-wait 0, so a suite that does not ask for waiting never holds a request.

Only upper bounds on time are asserted (a held request answers well inside the cap, an answer that needs no wait comes back
at once); how long a wait really lasted is never checked from below, so a slow machine cannot fail these."""
import time

from lgwait import CAP, QUICK, Base


class Test_WaitDefault(Base):
    extra_more = ' --max-wait 15'   # a request that says nothing about wait holds for 5 s

    def test_an_empty_claim_holds_and_a_new_task_wakes_it(self):
        job = self.make({'FOO': {'query': "n(type='b')"}})
        got = self.waiter('POST', '/lg/adapter/FOO', params={'timeout': 60})
        join = self.later(lambda: self.write(job, 'match', type='b'))
        code, _, data, took = got()
        join()
        self.assertEqual((code, data[0]['adapter']), (200, 'FOO'))
        self.assertLess(took, 4)

    def test_an_empty_claim_gives_up_after_the_default(self):
        self.make({'FOO': {'query': "n(type='b')"}})
        code, headers, _, took = self.waiter('POST', '/lg/adapter/FOO')()
        self.assertEqual(code, 204)
        self.assertNotIn('retry-after', headers)
        self.assertLess(took, 5 + 3)

    def test_a_delta_at_the_end_holds_and_a_write_wakes_it(self):
        job = self.make()
        end = self.pos(job)
        got = self.waiter('GET', '/lg/job/%s/delta' % job, params={'pos': end})
        join = self.later(lambda: self.write(job, 'new'))
        code, _, data, took = got()
        join()
        self.assertEqual((code, len(data)), (200, 2))
        self.assertLess(took, 4)

    def test_wait_zero_answers_at_once(self):
        job = self.make({'FOO': {'query': "n(type='b')"}})
        t0 = time.time()
        self.assertEqual(self.client.post('/lg/adapter/FOO', params={'wait': 0})[0], 204)
        self.assertEqual(self.client.post('/lg/adapter/FOO', json_body={'wait': False})[0], 204)
        code, _, data = self.client.get('/lg/job/%s/delta' % job, params={'pos': self.pos(job), 'wait': 0})
        self.assertEqual((code, len(data)), (200, 1))
        self.assertLess(time.time() - t0, QUICK)


class Test_WaitDefaultUnderLowCap(Base):
    extra_more = ' --max-wait 1'   # lower than the 5 s default, so the cap wins

    def test_the_default_is_clamped_to_the_cap(self):
        self.make({'FOO': {'query': "n(type='b')"}})
        code, _, _, took = self.waiter('POST', '/lg/adapter/FOO')()
        self.assertEqual(code, 204)
        self.assertLess(took, 4)


class Test_WaitOff(Base):
    extra_more = ' --max-wait 0'

    def test_wait_is_ignored(self):
        self.assertEqual(self.client.post('/lg/adapter/FOO', params={'wait': 'true'})[0], 204)   # true is the cap, which is none
        self.make({'FOO': {'query': "n(type='b')"}})
        self.assertEqual(self.client.get('/lg/status')[2]['limits']['max_wait'], 0)
        job = self.make()
        for call in (lambda: self.client.post('/lg/adapter/FOO', params={'wait': CAP})[0],
                     lambda: self.client.post('/lg/adapter/FOO')[0],
                     lambda: self.client.get('/lg/job/%s/delta' % job, params={'pos': self.pos(job), 'wait': CAP})[0],
                     lambda: self.client.get('/lg/job/%s/delta' % job, params={'pos': self.pos(job)})[0]):
            t0 = time.time()
            self.assertIn(call(), (200, 204))
            self.assertLess(time.time() - t0, QUICK)
