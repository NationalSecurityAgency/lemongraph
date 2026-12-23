"""Error mapping (new surface). Assumed body: {"error": NAME, "message": str[, "offset": int]}."""
import unittest
import uuid

from lgserver import ServerCase


class Test_Errors(ServerCase):
    def expect(self, got, status, name=None):
        code, headers, body = got
        self.assertEqual(code, status, body)
        self.assertIsInstance(body, dict)
        self.assertIn('message', body)
        if name:
            self.assertEqual(body['error'], name)
        return headers, body

    def job(self, **kw):
        return self.make_job(kw)

    def test_unparsable_json_reports_offset(self):
        job = self.job()
        _, body = self.expect(self.client.request('POST', '/lg/manage/job/%s' % job, body='{"nodes": [}',
                              headers={'Content-Type': 'application/json'}), 400, 'PARSE')
        self.assertIsInstance(body['offset'], int)

    def test_bad_argument(self):
        job = self.job()
        self.expect(self.client.get('/lg/job/%s' % job, params={'limit': 'many'}), 400, 'BAD_ARG')

    def test_reserved_key(self):
        job = self.job()
        self.expect(self.client.post('/lg/manage/job/%s' % job, json_body={
            'nodes': [{'type': 'a', 'value': '1', '$secret': 1}]}), 400, 'RESERVED_KEY')

    def test_not_found_and_forbidden(self):
        self.expect(self.client.get('/lg/job/%s' % uuid.uuid4()), 404, 'NOT_FOUND')
        job = self.job(config={'roles': {'alice': 'reader'}})
        self.expect(self.client.get('/lg/job/%s' % job, params={'user': 'mallory'}), 404)

    def test_missing_task_is_not_a_missing_job(self):
        job = self.job()
        tid = '0' * 32
        for method, url in (('GET', '/lg/job/%s/tasks/%s'), ('POST', '/lg/adapter/FOO/%s/%s'), ('GET', '/lg/adapter/FOO/%s/%s'),
                            ('DELETE', '/lg/manage/job/%s/tasks/%s')):
            _, body = self.expect(self.client.request(method, url % (job, tid),
                                  body='{}' if method == 'POST' else None,
                                  headers={'Content-Type': 'application/json'}), 404, 'NOT_FOUND')
            self.assertEqual(body['message'], 'no such task', method)
        # a job the caller cannot see keeps the generic text, whatever the task id
        _, body = self.expect(self.client.get('/lg/job/%s/tasks/%s' % (uuid.uuid4(), tid)), 404, 'NOT_FOUND')
        self.assertEqual(body['message'], 'no such job')

    def test_exists(self):
        job = str(uuid.uuid4())
        self.assertEqual(self.client.request('PUT', '/lg/manage/job/%s' % job, json_body={})[0], 201)
        self.expect(self.client.request('PUT', '/lg/manage/job/%s' % job, json_body={}), 409, 'EXISTS')

    def test_too_large(self):
        # The server rejects Content-Length at the headers, before reading a body. Sending 64 MiB anyway races its
        # close and sometimes gives the client BrokenPipeError instead of the response this test is checking.
        self.expect(self.client.request('POST', '/lg/manage/job',
                    headers={'Content-Length': str((64 << 20) + 1), 'Content-Type': 'application/json'}),
                    413, 'TOO_LARGE')

    def test_request_content_encoding_unsupported(self):
        self.expect(self.client.request('POST', '/lg/manage/job', body=b'\x1f\x8b',
                    headers={'Content-Encoding': 'br', 'Content-Type': 'application/json'}), 415)

    def test_limit_exceeded_is_422(self):
        job = self.job()
        deep = '[' * 200 + ']' * 200
        self.expect(self.client.request('POST', '/lg/manage/job/%s' % job,
                    body='{"nodes":[{"type":"a","value":"1","properties":{"p":%s}}]}' % deep,
                    headers={'Content-Type': 'application/json'}), 422, 'LIMIT')

    def test_method_not_allowed_has_allow(self):
        headers, _ = self.expect(self.client.request('PATCH', '/lg/job'), 405)
        self.assertIn('allow', headers)

    def test_error_content_type_is_json(self):
        code, headers, _ = self.client.get('/lg/job/%s' % uuid.uuid4())
        self.assertIn('application/json', headers['content-type'])

    def test_unknown_route(self):
        _, body = self.expect(self.client.get('/nope'), 404)
        self.assertIn('GET /', body['message'])

    def test_unknown_parameter_lists_the_valid_ones(self):
        job = self.job()
        _, body = self.expect(self.client.get('/lg/job/%s/query?query=n()&bogus=1' % job), 400, 'BAD_ARG')
        self.assertIn("'bogus'", body['message'])
        for name in ('query', 'limit', 'start'):
            self.assertIn(name, body['message'])

    def test_control_characters_in_an_echoed_name_are_escaped(self):
        _, body = self.expect(self.client.get('/lg/job?bad%0Aname%09x=1'), 400, 'BAD_ARG')
        self.assertIn("'bad\nname\tx'", body['message'])

    def test_missing_query_says_what_to_give(self):
        job = self.job()
        _, body = self.expect(self.client.get('/lg/job/%s/query' % job), 400, 'BAD_ARG')
        self.assertIn('query=', body['message'])


if __name__ == '__main__':
    unittest.main()
