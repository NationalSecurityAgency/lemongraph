"""Long polling: `wait=` on an adapter claim. The suite runs with --max-wait 3. The harness starts every server with
--max-wait 0, so a suite that does not ask for waiting never holds a request.

Only upper bounds on time are asserted (a held request answers well inside the cap, an answer that needs no wait comes back
at once); how long a wait really lasted is never checked from below, so a slow machine cannot fail these."""
import socket
import time

from lgclient import Client
from lgserver import alive, descendants, wait_until
from lgwait import CAP, QUICK, Base


class Test_WaitClaim(Base):
    def claim(self, **params):
        return self.waiter('POST', '/lg/adapter/FOO', params={'timeout': 60, 'wait': CAP, **params})

    def test_status_reports_the_cap(self):
        self.assertEqual(self.client.get('/lg/status')[2]['limits']['max_wait'], CAP)

    def test_a_new_job_wakes_it(self):
        got = self.claim()
        join = self.later(lambda: self.make({'FOO': {'query': 'n()'}}))
        code, _, data, took = got()
        join()
        self.assertEqual(code, 200)
        self.assertLess(took, CAP + 2)
        self.assertEqual(data[0]['adapter'], 'FOO')

    def test_a_matching_write_wakes_it(self):
        job = self.make({'FOO': {'query': "n(type='b')"}})
        self.assertEqual(self.client.post('/lg/adapter/FOO', params={'wait': 0})[0], 204)
        got = self.claim()
        join = self.later(lambda: (self.write(job, 'other'), self.write(job, 'match', type='b')))
        code, _, data, _ = got()
        join()
        self.assertEqual(code, 200)
        self.assertEqual(data[0]['length'], 1)

    def test_enabling_the_job_wakes_it(self):
        job = self.make({'FOO': {'query': 'n()'}}, enabled=False)
        got = self.claim()
        join = self.later(lambda: self.assertEqual(self.client.post('/lg/manage/job/%s/config' % job, json_body={'enabled': True})[0], 200))
        code, _, data, _ = got()
        join()
        self.assertEqual(code, 200)
        self.assertEqual(data[0]['adapter'], 'FOO')

    def test_a_task_timing_out_wakes_it(self):
        self.make({'FOO': {'query': 'n()'}})
        code, _, first = self.client.post('/lg/adapter/FOO', params={'timeout': 0.3})
        self.assertEqual(code, 200)
        got = self.claim()
        code, _, again, took = got()
        self.assertEqual(code, 200, 'the lapsed task is handed out again')
        self.assertEqual((again[0]['task'], again[0]['retries']), (first[0]['task'], 1))
        self.assertLess(took, CAP + 2)

    def test_nothing_to_claim_times_out_with_204(self):
        self.make({'FOO': {'query': "n(type='b')"}})
        code, headers, data = self.client.post('/lg/adapter/FOO', params={'wait': 1})
        self.assertEqual(code, 204)
        self.assertNotIn('retry-after', headers)

    def test_idle_polling_does_not_wake_it(self):
        # an empty claim must not look like news to the waiters: a claim every 50 ms for a while, then a real write
        job = self.make({'FOO': {'query': "n(type='b')"}})
        got = self.claim()
        poller = Client(sockpath=self.sock)
        self.addCleanup(poller.close)
        for _ in range(10):
            self.assertEqual(poller.post('/lg/adapter/BAR', params={'wait': 0})[0], 204)
            time.sleep(0.05)
        self.write(job, 'match', type='b')
        code, _, data, took = got()
        self.assertEqual(code, 200)
        self.assertLess(took, CAP)

    def test_wait_over_the_cap_is_clamped(self):
        self.make({'FOO': {'query': "n(type='b')"}})
        t0 = time.time()
        code, _, _ = self.client.post('/lg/adapter/FOO', params={'wait': 100000})
        self.assertEqual(code, 204)
        self.assertLess(time.time() - t0, CAP + 5)

    def test_bad_wait_is_400(self):
        for bad in ('-1', 'soon', '1e9', 'maybe'):
            code, _, err = self.client.post('/lg/adapter/FOO', params={'wait': bad})
            self.assertEqual((code, err['error']), (400, 'BAD_ARG'), bad)
        code, _, err = self.client.post('/lg/adapter/FOO', json_body={'wait': 'soon'})
        self.assertEqual(code, 400)

    def test_boolean_wait(self):
        t0 = time.time()
        code, _, _ = self.client.post('/lg/adapter/FOO', params={'wait': 'false'})
        self.assertEqual(code, 204)
        self.assertLess(time.time() - t0, QUICK)
        self.make({'FOO': {'query': "n(type='b')"}})
        t0 = time.time()
        code, _, _ = self.client.post('/lg/adapter/FOO', json_body={'wait': True})
        self.assertEqual(code, 204)
        self.assertLess(time.time() - t0, CAP + 5)
        got = self.waiter('POST', '/lg/adapter/FOO', params={'wait': 'true'})
        join = self.later(lambda: self.make({'FOO': {'query': 'n()'}}))
        self.assertEqual(got()[0], 200)
        join()
        code, _, err = self.client.post('/lg/adapter/FOO', json_body={'wait': 'true'})
        self.assertEqual((code, err['error']), (400, 'BAD_ARG'))

    def test_wait_in_the_body(self):
        got = self.waiter('POST', '/lg/adapter/FOO', json_body={'wait': CAP, 'timeout': 60})
        join = self.later(lambda: self.make({'FOO': {'query': 'n()'}}))
        code, _, _, _ = got()
        join()
        self.assertEqual(code, 200)

    def test_a_dropped_client_frees_its_child(self):
        self.make({'FOO': {'query': "n(type='b')"}})
        live = lambda: len([p for p in descendants(self.proc.pid) if alive(p)])  # noqa: E731
        before = live()
        s = socket.socket(socket.AF_UNIX)
        s.connect(self.sock)
        s.sendall(('POST /lg/adapter/FOO?wait=%d HTTP/1.1\r\nHost: x\r\nContent-Length: 0\r\n\r\n' % CAP).encode())
        wait_until(lambda: live() == before + 1, 5, 'the held request to take a child')
        s.close()
        wait_until(lambda: live() == before, CAP, 'the child of the dropped client to exit', 0.05)

    def test_shutdown_answers_waiters_promptly(self):
        self.make({'FOO': {'query': "n(type='b')"}})
        got = self.claim()
        self.held()
        self.shutdown_server(timeout=CAP - 1)
        code, headers, _, took = got()
        self.assertEqual(code, 204)
        self.assertEqual(headers.get('retry-after'), '3')
        self.assertEqual(headers.get('connection'), 'close')
        self.assertLess(took, CAP)
