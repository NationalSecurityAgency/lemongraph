"""CORS (new surface). Runs against a server started with an allowlist of https://ok.example."""
import unittest
import uuid

from lgserver import ServerCase

OK, BAD = 'https://ok.example', 'https://evil.example'


class Test_Cors(ServerCase):
    flags = '--cors-origin https://ok.example'

    def preflight(self, path, origin=OK, method='POST'):
        return self.client.request('OPTIONS', path, headers={
            'Origin': origin, 'Access-Control-Request-Method': method,
            'Access-Control-Request-Headers': 'content-type'})

    def test_preflight_allowed_origin(self):
        code, h, _ = self.preflight('/lg/manage/job')
        self.assertEqual(code, 204)
        self.assertEqual(h['access-control-allow-origin'], OK)
        self.assertIn('POST', h['access-control-allow-methods'])
        self.assertIn('origin', h['vary'].lower())

    def test_preflight_denied_origin_gets_no_allow_header(self):
        code, h, _ = self.preflight('/lg/job', origin=BAD)
        self.assertNotIn('access-control-allow-origin', h)

    def test_preflight_opens_no_job_and_checks_no_user(self):
        code, h, _ = self.preflight('/lg/job/%s' % uuid.uuid4())
        self.assertEqual(code, 204)
        self.assertEqual(h['access-control-allow-origin'], OK)

    def test_simple_response_carries_headers_and_exposes_ours(self):
        code, h, _ = self.client.post('/lg/manage/job', json_body={}, headers={'Origin': OK})
        self.assertEqual(code, 201)
        self.assertEqual(h['access-control-allow-origin'], OK)
        exposed = h['access-control-expose-headers'].lower()
        for name in ('location', 'x-lg-job', 'x-lg-more', 'retry-after'):
            self.assertIn(name, exposed)

    def test_error_responses_carry_headers(self):
        code, h, _ = self.client.get('/lg/job/%s' % uuid.uuid4(), headers={'Origin': OK})
        self.assertEqual(code, 404)
        self.assertEqual(h['access-control-allow-origin'], OK)
        code, h, _ = self.client.request('POST', '/lg/manage/job', body='{bad json', headers={
            'Origin': OK, 'Content-Type': 'application/json'})
        self.assertEqual(code, 400)
        self.assertEqual(h['access-control-allow-origin'], OK)

    def test_no_origin_no_cors_headers(self):
        code, h, _ = self.client.get('/lg/status')
        self.assertFalse([k for k in h if k.startswith('access-control-')])

    def test_denied_origin_simple_request_gets_no_allow_header(self):
        code, h, _ = self.client.get('/lg/status', headers={'Origin': BAD})
        self.assertNotIn('access-control-allow-origin', h)


class Test_CorsOffByDefault(ServerCase):
    def test_no_cors_headers_without_config(self):
        code, h, _ = self.client.request('OPTIONS', '/lg/job', headers={
            'Origin': OK, 'Access-Control-Request-Method': 'POST'})
        self.assertNotIn('access-control-allow-origin', h)


if __name__ == '__main__':
    unittest.main()
