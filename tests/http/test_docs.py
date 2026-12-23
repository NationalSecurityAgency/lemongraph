"""Interactive API docs (new surface): the OpenAPI document matches the registered routes, /docs/ serves the UI,
and --serve without docs removes both. Needs LG_TEST_LGD (path of the lgd binary) for the route diff."""
import json
import os
import re
import subprocess
import unittest

from lgserver import ServerCase

LGD = os.environ.get('LG_TEST_LGD')
METHODS = ('get', 'put', 'post', 'delete', 'head')


def norm(p):
    return re.sub(r'<([^>]+)>', r'{\1}', p)


class Test_Docs(ServerCase):
    def spec(self):
        code, h, data = self.client.get('/openapi.json')
        if code == 404:
            self.skipTest('server built without docs')
        self.assertEqual(code, 200)
        self.assertIn('application/json', h['content-type'])
        return data

    def test_spec_parses(self):
        d = self.spec()
        self.assertTrue(d['openapi'].startswith('3.'))
        self.assertTrue(d['paths'])

    def test_docs_page(self):
        self.spec()
        code, h, body = self.client.get('/docs/', raw=True)
        self.assertEqual(code, 200)
        self.assertIn('text/html', h['content-type'])
        self.assertIn(b'swagger', body.lower())
        code, h, _ = self.client.get('/docs', raw=True)
        self.assertEqual((code, h['location']), (308, '/docs/'))
        code, h, body = self.client.get('/docs/swagger-ui-bundle.js', raw=True, headers={'Accept-Encoding': 'identity'})
        self.assertEqual(code, 200)
        self.assertIn('javascript', h['content-type'])
        self.assertNotIn('content-encoding', h)

    @unittest.skipUnless(LGD, 'LG_TEST_LGD not set')
    def test_spec_matches_routes(self):
        d = self.spec()
        out = subprocess.run([LGD, '--dir', self.dir, '--print-routes'], capture_output=True, text=True, check=True).stdout
        routes = set()
        for line in out.splitlines():
            m, p = line.split(None, 1)
            p = norm(p)
            if p in ('/', '/favicon.ico') or p in ('/docs', '/inspect', '/admin', '/audit') or p.startswith(('/docs/', '/ui/', '/inspect/', '/admin/', '/audit/')):
                continue
            routes.add((m.lower(), p))
            if m == 'GET':
                routes.add(('head', p))
        documented = set()
        for p, ops in d['paths'].items():
            for m in ops:
                if m in METHODS:
                    documented.add((m, p))
                    if m == 'get':
                        documented.add(('head', p))
        self.assertEqual(sorted(routes - documented), [], 'routes missing from docs/openapi.json')
        self.assertEqual(sorted(documented - routes), [], 'documented operations with no route')


    @unittest.skipUnless(LGD, 'LG_TEST_LGD not set')
    def test_spec_matches_params(self):
        d = self.spec()
        out = subprocess.run([LGD, '--dir', self.dir, '--print-params'], capture_output=True, text=True, check=True).stdout
        kinds = {'integer': 'integer', 'boolean': 'boolean', 'number': 'number', 'string': 'string',
                 'time': 'string', 'list': 'array', 'bool_pairs': 'string', 'number_bool': 'string', 'object': 'object'}
        table = {}
        for line in out.splitlines():
            m, p, *fields = line.split()
            p = norm(p)
            if p in ('/', '/favicon.ico') or p in ('/docs', '/inspect', '/admin', '/audit') or p.startswith(('/docs/', '/ui/', '/inspect/', '/admin/', '/audit/')):
                continue
            body = 'body' in fields
            table[(m.lower(), p)] = ({f.split(':')[0]: kinds[f.split(':')[1]] for f in fields if ':' in f}, body, 'unscoped' in fields)
        for (m, p), (want, body, unscoped) in sorted(table.items()):
            op = d['paths'][p][m]
            def deref(x):
                while '$ref' in x:
                    node = d
                    for part in x['$ref'].lstrip('#/').split('/'):
                        node = node[part]
                    x = node
                return x
            ps = [deref(x) for x in op.get('parameters', []) + d['paths'][p].get('parameters', [])]
            scope = sorted(x['name'] for x in ps if x['in'] == 'query' and x['name'] in ('user', 'role'))
            self.assertEqual(scope, [] if unscoped else ['role', 'user'], '%s %s: user and role must be listed exactly when the route is scoped' % (m, p))
            got = {x['name']: x['schema'].get('type') for x in ps
                   if x['in'] == 'query' and x['name'] not in ('user', 'role')}
            self.assertEqual(got, {k: v for k, v in want.items() if v != 'object'}, '%s %s: query parameters differ from the table' % (m, p))
            if body:
                rb = op.get('requestBody')
                self.assertIsNotNone(rb, '%s %s: parameter body not documented' % (m, p))
                props = rb['content']['application/json']['schema']['properties']
                self.assertEqual(sorted(props), sorted(want), '%s %s: body fields differ from the table' % (m, p))

    def test_every_operation_has_audience(self):
        d = self.spec()
        for p, ops in d['paths'].items():
            for m, o in ops.items():
                if m in METHODS:
                    self.assertIn(o.get('x-lg-audience'), ('client', 'middleware', 'system'), '%s %s' % (m, p))


class Test_NoDocs(ServerCase):
    flags = '--serve none'

    def test_gone(self):
        for url in ('/', '/docs/', '/docs', '/openapi.json', '/docs/swagger-ui.css', '/inspect/', '/inspect', '/audit/', '/audit', '/ui/style.css'):
            self.assertEqual(self.client.get(url, raw=True)[0], 404, url)

    def test_favicon_stays(self):
        code, h, body = self.client.get('/favicon.ico', raw=True)
        self.assertEqual(code, 200)
        self.assertEqual(h['content-type'], 'image/png')
        self.assertEqual(body[:8], b'\x89PNG\r\n\x1a\n')
