"""Landing page and favicon (new surface): GET / lists only the interfaces that are enabled, as HTML or, for
Accept: application/json, as an object; /favicon.ico is served with a day of caching. Without docs there is no page."""
import json

from lgserver import ServerCase


class Test_Site(ServerCase):
    def has_ui(self):
        return self.client.get('/inspect/', raw=True)[0] == 200

    def has_docs(self):
        return self.client.get('/docs/', raw=True)[0] == 200

    def landing(self, accept=None):
        hdr = {'Accept': accept} if accept else None
        return self.client.get('/', raw=True, headers=hdr)

    def test_html_default(self):
        code, h, body = self.landing()
        if code == 404:
            self.skipTest('server built without docs')
        self.assertEqual(code, 200)
        self.assertIn('text/html', h['content-type'])
        self.assertEqual(h['cache-control'], 'no-cache')
        self.assertEqual(h['vary'], 'Accept')
        text = body.decode('utf-8')
        self.assertEqual('href="docs/"' in text, self.has_docs())
        self.assertEqual('href="openapi.json"' in text, self.has_docs())
        self.assertIn('href="favicon.ico"', text)
        self.assertIn('lgd (lg) lto=', text)
        self.assertEqual('href="inspect/"' in text, self.has_ui())
        if self.has_ui() and self.has_docs():
            self.assertLess(text.index('href="inspect/"'), text.index('href="docs/"'))

    def test_browser_accept_gets_html(self):
        code, h, _ = self.landing('text/html,application/xhtml+xml,application/json;q=0.9,*/*;q=0.8')
        if code == 404:
            self.skipTest('server built without docs')
        self.assertIn('text/html', h['content-type'])

    def test_json(self):
        code, h, body = self.landing('application/json')
        if code == 404:
            self.skipTest('server built without docs')
        self.assertEqual(code, 200)
        self.assertIn('application/json', h['content-type'])
        d = json.loads(body)
        self.assertEqual(d['name'], 'lg')
        self.assertTrue(d['version'].startswith('lgd '))
        ui, docs = self.has_ui(), self.has_docs()
        self.assertEqual([i['name'] for i in d['interfaces']], (['inspect', 'admin', 'audit'] if ui else []) + (['docs', 'openapi'] if docs else []))
        self.assertEqual([i['href'] for i in d['interfaces']], (['inspect/', 'admin/', 'audit/'] if ui else []) + (['docs/', 'openapi.json'] if docs else []))

    def test_request_data_not_reflected(self):
        code, _, body = self.client.get('/?x=%3Cscript%3E', raw=True)
        if code == 404:
            self.skipTest('server built without docs')
        self.assertNotIn(b'script', body.lower())

    def test_favicon(self):
        code, h, body = self.client.get('/favicon.ico', raw=True)
        self.assertEqual(code, 200)
        self.assertEqual(h['content-type'], 'image/png')
        self.assertEqual(h['cache-control'], 'public, max-age=86400')
        self.assertTrue(h['etag'])
        self.assertEqual(body[:8], b'\x89PNG\r\n\x1a\n')
        code, _, _ = self.client.get('/favicon.ico', raw=True, headers={'If-None-Match': h['etag']})
        self.assertEqual(code, 304)

    def test_other_methods(self):
        if self.landing()[0] == 404:
            self.skipTest('no landing page without docs and UI')
        self.assertEqual(self.client.post('/', raw=True)[0], 405)
