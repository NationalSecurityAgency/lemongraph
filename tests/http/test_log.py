"""Logging. A request
is logged at info level; a 5xx logs its cause at error level, which the response (only a name and message) does not
carry; each subsystem has its own level."""
import os
import socket
import subprocess
import time
import unittest

from lgserver import ServerCase, wait_until, LIMITS


class LogCase(ServerCase):
    def found(self, text):
        # a line is only whole once its newline is there; the server may be mid-write
        return [l for l in self.log_text().splitlines(True) if l.endswith('\n') and text in l]

    def lines(self, text):
        """the log lines containing text, once there is one"""
        return wait_until(lambda: self.found(text), 5, 'a log line with %r' % text)


class Test_RequestLog(LogCase):
    flags = '--log info'

    def test_each_request_is_logged_without_its_query_string(self):
        job = self.make_job()
        code, _, _ = self.client.get('/lg/job/%s/tasks?state=done' % job)
        self.assertEqual(code, 200)
        line = self.lines('GET /lg/job/%s/tasks -> 200' % job)
        self.assertEqual(len(line), 1)
        self.assertNotIn('state=done', line[0])
        self.assertTrue(self.lines('POST /lg/manage/job -> 201'))
        code, _, _ = self.client.get('/lg/job/%s/nope' % job)
        self.assertEqual(code, 404)
        self.assertTrue(self.lines('/nope -> 404'))

    def test_a_server_error_logs_its_cause(self):
        job = self.make_job()
        with open(os.path.join(self.dir, 'data', job + '.db'), 'wb') as fh:
            fh.write(os.urandom(4096))
        code, _, body = self.client.get('/lg/job/%s/tasks' % job)
        self.assertEqual(code, 500)
        self.assertEqual(body['message'], 'read tasks')
        cause = self.lines('request failed: CORRUPT')
        self.assertEqual(len(cause), 1)
        self.assertRegex(cause[0], r'^\S+Z error http\[\d+\]: ')
        self.assertTrue(self.lines('/tasks -> 500'))

    def test_an_unreadable_request_is_logged_as_a_warning(self):
        with socket.socket(socket.AF_UNIX) as s:
            s.connect(os.path.join(self.dir, 'socket'))
            s.sendall(b'NOT AN HTTP REQUEST\r\n\r\n')
            s.recv(100)
        line = self.lines('unreadable request -> 400')
        self.assertEqual(len(line), 1)
        self.assertRegex(line[0], r'^\S+Z warn  http\[\d+\]: ')


class Test_LimitReports(LogCase):
    """A request that hits a limit logs one warning (at the default level) naming the limit and what to change."""
    flags = LIMITS
    extra_more = ' --max-job-size 2097152'

    def job(self, n):
        # a hub joined to n nodes: a search seeded at the hub reads them all before it can finish its one seed
        return self.make_job({'nodes': [{'type': 'h', 'value': 'h'}] + [{'type': 'a', 'value': str(i)} for i in range(n)],
                              'edges': [{'type': 'e', '$src': {'type': 'h', 'value': 'h'}, '$tgt': {'type': 'a', 'value': str(i)}}
                                        for i in range(n)]})

    HUB = "n(type='h',value='h')->e()->n(value='nope')"

    def raw(self, request):
        with socket.socket(socket.AF_UNIX) as s:
            s.settimeout(10)
            s.connect(os.path.join(self.dir, 'socket'))
            s.sendall(request)
            return s.recv(200).split(b' ', 2)[1].decode()

    def test_the_query_budget_names_the_flag_and_both_fixes(self):
        job = self.job(400)
        code, _, err = self.query(job, self.HUB)                      # one seed whose search outruns the budget
        self.assertEqual((code, err['error']), (422, 'LIMIT'))
        line = self.lines('limit reached')
        self.assertEqual(len(line), 1)
        self.assertRegex(line[0], r'^\S+Z warn  http\[\d+\]: limit reached: GET /lg/job/%s/query -> 422: ' % job)
        self.assertIn('--query-budget', line[0])
        self.assertIn('client: ', line[0])
        self.assertIn('operator: ', line[0])
        self.assertNotIn('query=', line[0])

    def test_a_repeated_limit_is_reported_once_per_window_per_connection(self):
        job = self.job(400)
        for _ in range(5):
            self.assertEqual(self.query(job, self.HUB)[0], 422)
        self.lines('limit reached')
        self.client.get('/lg/status')   # the connection's child logs the fifth answer before it reads this request
        self.assertEqual(len(self.found('limit reached')), 1)

    def test_body_depth_and_url_limits(self):
        h = {'Content-Type': 'application/json'}
        self.assertEqual(self.client.request('POST', '/lg/manage/job', body='{"meta":{"x":"%s"}}' % ('a' * 70000), headers=h)[0], 413)
        self.assertIn('--max-body', self.lines('-> 413')[0])
        nested = '{"meta":{"x":%s}}' % ('{"a":' * 30 + '{}' + '}' * 30)
        self.assertEqual(self.client.request('POST', '/lg/manage/job', body=nested, headers=h)[0], 422)
        self.assertIn('--max-depth', self.lines('limit reached: POST /lg/manage/job -> 422')[0])
        self.assertEqual(self.raw(b'GET /' + b'a' * 8300 + b' HTTP/1.1\r\nHost: x\r\n\r\n'), '414')
        self.assertIn('HTTP_MAX_URL', self.lines('-> 414')[0])

    def test_header_limits(self):
        self.assertEqual(self.raw(b'GET / HTTP/1.1\r\nX: ' + b'a' * 16500 + b'\r\n\r\n'), '431')
        self.assertIn('HTTP_MAX_HEADER_BYTES', self.lines('-> 431')[0])
        self.assertEqual(self.raw(b'GET / HTTP/1.1\r\n' + b''.join(b'X%d: 1\r\n' % i for i in range(110)) + b'\r\n'), '431')
        self.assertTrue([l for l in self.lines('-> 431') if 'HTTP_MAX_HEADERS' in l])
        self.assertFalse(self.found('unreadable request'))

    def test_a_job_file_at_its_cap_reports_the_engine_limit(self):
        job = self.job(1)
        code = 200
        for i in range(400):
            code, _, err = self.client.post('/lg/manage/job/' + job, json_body={'nodes': [{'type': 'b', 'value': '%d-%s' % (i, 'x' * 30000)}]})
            if code != 200:
                break
        self.assertEqual(code, 507)
        self.assertIn('--max-job-size', self.lines('limit reached')[0])


class Test_SubsystemLevels(LogCase):
    flags = '--log warn,http=debug,index=info --sync-delay 50 --sync-max 100'

    def test_each_subsystem_has_its_own_level(self):
        self.make_job()
        code, _, _ = self.client.get('/lg/job/%s/tasks' % '01a20abc-ab79-74bb-9f3c-005c392964f9')
        self.assertEqual(code, 404)
        # http=debug: the request line and the cause of a client error
        self.assertTrue(self.lines(' http['))
        self.assertTrue(self.lines('request failed: NOT_FOUND'))
        # index=info: the index helper synced the job index at boot
        self.assertTrue(self.lines('index['))
        self.assertTrue(self.lines('job index synced'))
        # sync stays at the warn of the default: neither its start line (info) nor any flush (debug)
        time.sleep(0.3)  # several flush cycles of the job made above at --sync-delay 50
        self.assertFalse(self.found(' sync['))

    def test_a_bad_log_setting_is_refused(self):
        lgd = os.environ['LG_TEST_LGD']
        for spec in ('loud', 'http=', 'nosuch=info', 'info,,warn', ''):
            r = subprocess.run([lgd, '--dir', self.dir, '--log', spec], capture_output=True, text=True, timeout=10)
            self.assertEqual(r.returncode, 2, spec)
            self.assertIn('bad value for --log', r.stderr)


if __name__ == '__main__':
    unittest.main()
