"""Long polling: `wait=` on a delta, and a full connection pool shedding a waiter. The suite runs with --max-wait 3 (the
pool-pressure class with 30). The harness starts every server with --max-wait 0, so a suite that does not ask for waiting
never holds a request.

Only upper bounds on time are asserted (a held request answers well inside the cap, an answer that needs no wait comes back
at once); how long a wait really lasted is never checked from below, so a slow machine cannot fail these."""
import time

from lgclient import shed_answer
from lgserver import wait_until
from lgwait import CAP, QUICK, Base


class Test_WaitDelta(Base):
    def test_a_write_wakes_it(self):
        job = self.make()
        end = self.pos(job)
        got = self.waiter('GET', '/lg/job/%s/delta' % job, params={'pos': end, 'wait': CAP})
        join = self.later(lambda: self.write(job, 'new'))
        code, headers, data, took = got()
        join()
        self.assertEqual(code, 200)
        self.assertLess(took, CAP + 2)
        self.assertEqual(len(data), 2, 'the new node is in the answer')
        self.assertGreater(data[0]['pos'], end)
        self.assertNotIn('retry-after', headers)

    def test_post_form_and_body_parameter(self):
        job = self.make()
        got = self.waiter('POST', '/lg/job/%s/delta' % job, json_body={'pos': self.pos(job), 'wait': CAP})
        join = self.later(lambda: self.write(job, 'new'))
        code, _, data, _ = got()
        join()
        self.assertEqual((code, len(data)), (200, 2))

    def test_times_out_with_the_empty_answer(self):
        job = self.make()
        end = self.pos(job)
        code, headers, data = self.client.get('/lg/job/%s/delta' % job, params={'pos': end, 'wait': 1})
        self.assertEqual(code, 200)
        self.assertEqual((len(data), data[0]['pos']), (1, end))
        self.assertNotIn('retry-after', headers)

    def test_data_or_a_position_ahead_answers_at_once(self):
        job = self.make()
        for pos in (1, self.pos(job) + 50):
            t0 = time.time()
            code, _, data = self.client.get('/lg/job/%s/delta' % job, params={'pos': pos, 'wait': CAP})
            self.assertEqual(code, 200)
            self.assertLess(time.time() - t0, QUICK, pos)
        self.assertEqual(len(data), 1)

    def test_true_waits_the_cap_and_false_does_not(self):
        job = self.make()
        end = self.pos(job)
        got = self.waiter('GET', '/lg/job/%s/delta' % job, params={'pos': end, 'wait': 'true'})
        join = self.later(lambda: self.write(job, 'new'))
        code, _, data, took = got()
        join()
        self.assertEqual((code, len(data)), (200, 2))
        self.assertLess(took, CAP + 2)
        t0 = time.time()
        code, _, data = self.client.get('/lg/job/%s/delta' % job, params={'pos': self.pos(job), 'wait': 'false'})
        self.assertEqual((code, len(data)), (200, 1))
        self.assertLess(time.time() - t0, QUICK)
        got = self.waiter('POST', '/lg/job/%s/delta' % job, json_body={'pos': self.pos(job), 'wait': True})
        join = self.later(lambda: self.write(job, 'newer'))
        self.assertEqual((got()[0], join()), (200, None))

    def test_missing_job_is_404_at_once(self):
        t0 = time.time()
        code, _, _ = self.client.get('/lg/job/00000000-0000-4000-8000-000000000000/delta', params={'pos': 1, 'wait': CAP})
        self.assertEqual(code, 404)
        self.assertLess(time.time() - t0, QUICK)

    def test_bad_wait_is_400(self):
        job = self.make()
        for bad in ('-1', 'soon', '1e9', 'nan', 'maybe'):
            code, _, err = self.client.get('/lg/job/%s/delta' % job, params={'wait': bad})
            self.assertEqual((code, err['error']), (400, 'BAD_ARG'), bad)


class Test_WaitPressure(Base):
    """A shed must end the wait, so the waiter asks for far longer than the steps that fill the pool can take on a loaded
    machine: with the suite's 3 s cap the wait could run out first and answer as a plain timeout."""
    LONG = 30
    extra_more = ' --conns 2 --max-wait %d' % LONG

    def refused(self):
        """True when a new connection is turned away."""
        answer = shed_answer(self.sock, 1)
        return answer is not None and answer[0] == 503

    def test_a_full_pool_sheds_the_waiter_first(self):
        self.make({'FOO': {'query': "n(type='b')"}})
        got = self.waiter('POST', '/lg/adapter/FOO', params={'wait': self.LONG})
        self.held()
        self.assertEqual(self.client.get('/lg/status')[0], 200)   # this connection went idle after the waiter did
        self.assertTrue(self.refused(), 'both slots are taken')
        code, headers, _, took = got()
        self.assertEqual(code, 204)
        self.assertEqual(headers.get('retry-after'), '3')
        self.assertEqual(headers.get('connection'), 'close')
        self.assertLess(took, self.LONG, 'the shed ended the wait, not the cap')
        self.assertEqual(self.client.get('/lg/status')[0], 200, 'the waiter, not the idle client, was the one shed')
        wait_until(lambda: not self.refused(), 5, 'the slot to be free for a new connection')

    def test_a_wait_that_times_out_has_no_retry_after(self):
        self.make({'FOO': {'query': "n(type='b')"}})
        code, headers, _ = self.client.post('/lg/adapter/FOO', params={'wait': 1})
        self.assertEqual((code, headers.get('retry-after')), (204, None))
