"""Web UI (new surface): the pages /inspect/, /admin/ and /audit/ and every embedded file under /ui/ are served with the right types and validators,
the page paths redirect, the pages are advertised on the landing page, and --serve with a page left out removes it. The UI is a client of the API, so nothing here
touches job data."""
import json
import re
from urllib.parse import urljoin

from lgserver import ServerCase

TYPES = {'.js': 'javascript', '.css': 'text/css', '.html': 'text/html'}


def ctype(path):
    return TYPES.get(path[path.rfind('.'):], '')


class Test_UI(ServerCase):
    def page(self):
        code, h, body = self.client.get('/inspect/', raw=True)
        if code == 404:
            self.skipTest('server built without the UI')
        return code, h, body.decode('utf-8')

    def test_index(self):
        code, h, text = self.page()
        self.assertEqual(code, 200)
        self.assertIn('text/html', h['content-type'])
        self.assertEqual(h['cache-control'], 'no-cache')
        self.assertTrue(h['etag'])
        self.assertIn('<canvas', text)

    def admin_page(self):
        self.page()
        code, h, body = self.client.get('/admin/', raw=True)
        self.assertEqual(code, 200)
        self.assertIn('text/html', h['content-type'])
        return body.decode('utf-8')

    def test_admin_view_is_its_own_page(self):
        text = self.admin_page()
        for marker in ('id="admin"', 'id="job-table"', 'id="adapter-charts"', 'id="jobs-link"', 'id="watch"', 'id="w-tiles"', 'id="w-delete"'):
            self.assertIn(marker, text)
        self.assertNotIn('<canvas id="canvas"', text)
        self.assertNotIn('id="admin"', self.page()[2])
        for name in ('admin-app.js', 'admin.js', 'watch.js', 'charts.js', 'stats.js'):
            code, h, _ = self.client.get('/ui/' + name, raw=True)
            self.assertEqual(code, 200, name)
            self.assertIn('javascript', h['content-type'])
        code, _, body = self.client.get('/lg/manage/usage', raw=True)
        self.assertEqual(code, 200)    # the endpoint the admin view polls

    def audit_page(self):
        self.page()
        code, h, body = self.client.get('/audit/', raw=True)
        self.assertEqual(code, 200)
        self.assertIn('text/html', h['content-type'])
        return body.decode('utf-8')

    def test_audit_view_is_its_own_page(self):
        text = self.audit_page()
        for marker in ('id="audit"', 'id="a-form"', 'id="a-table"', 'id="a-job"', 'id="a-more"', 'id="inspect-link"', 'id="admin-link"'):
            self.assertIn(marker, text)
        self.assertNotIn('<canvas', text)
        for name in ('audit-app.js', 'audit.js', 'api.js', 'panel.js'):
            code, h, _ = self.client.get('/ui/' + name, raw=True)
            self.assertEqual(code, 200, name)
            self.assertIn('javascript', h['content-type'])

    def test_redirect(self):
        self.page()
        for path in ('/inspect', '/admin', '/audit'):
            code, h, _ = self.client.get(path, raw=True)
            self.assertEqual((code, h['location']), (308, path + '/'))

    def test_relative_urls_only(self):
        for text in (self.page()[2], self.admin_page(), self.audit_page()):
            self.relative_only(text)

    def test_logo_link_cannot_be_dragged(self):
        # Chrome turned a click on a draggable link into a link drag; the logo must stay a plain click
        for text in (self.page()[2], self.admin_page(), self.audit_page()):
            m = re.search(r'<a class="brand"[^>]*>.*?</a>', text)
            self.assertTrue(m)
            self.assertEqual(m.group(0).count('draggable="false"'), 2, m.group(0))

    def relative_only(self, text):
        for m in re.finditer(r'(?:src|href)="([^"]*)"', text):
            self.assertFalse(m.group(1).startswith(('/', 'http:', 'https:', '//')), m.group(1))

    def test_every_referenced_asset(self):
        pages = (('/inspect/', self.page()[2], '../ui/style.css'), ('/admin/', self.admin_page(), '../ui/style.css'))
        for base, text, css in pages:
            refs = set(re.findall(r'(?:src|href)="([^"#]+)"', text))
            self.assertIn(css, refs)
            seen = set()
            todo = [urljoin(base, r) for r in refs]
            while todo:
                r = todo.pop()
                if r in seen:
                    continue
                seen.add(r)
                code, h, body = self.client.get(r, raw=True, headers={'Accept-Encoding': 'identity'})
                self.assertEqual(code, 200, r)
                want = ctype(r) or ('image/' if 'favicon' in r else 'text/html')
                self.assertIn(want, h['content-type'], r)
                if r == '/':    # the landing page is generated, not an embedded asset
                    continue
                self.assertTrue(h['etag'], r)
                code, _, _ = self.client.get(r, raw=True, headers={'If-None-Match': h['etag']})
                self.assertEqual(code, 304, r)
                if r.endswith('.js'):
                    for m in re.finditer(r"""(?:from\s+|import\s*\(\s*|importScripts\()\s*['"](\./[^'"]+)['"]""", body.decode('utf-8')):
                        todo.append(urljoin(r, m.group(1)))

    def test_layout_worker_and_kernel_served(self):
        self.page()
        got = {}
        for n in ('layout-worker', 'force'):
            code, h, got[n] = self.client.get('/ui/%s.js' % n, raw=True, headers={'Accept-Encoding': 'identity'})
            self.assertEqual(code, 200, n)
            self.assertIn('javascript', h['content-type'])
        self.assertIn(b"importScripts('force.js')", got['layout-worker'])
        self.assertIn(b'var LgForce', got['force'])

    def test_unknown_asset_and_methods(self):
        self.page()
        self.assertEqual(self.client.get('/ui/nope.js', raw=True)[0], 404)
        self.assertEqual(self.client.post('/inspect/', raw=True)[0], 405)
        self.assertEqual(self.client.get('/ui/', raw=True)[0], 404)    # /ui/ holds the shared files, not a page

    def test_listed_on_landing(self):
        self.page()
        code, _, body = self.client.get('/', raw=True, headers={'Accept': 'application/json'})
        self.assertEqual(code, 200)
        d = json.loads(body)
        self.assertEqual(d['interfaces'][:3], [{'name': 'inspect', 'href': 'inspect/'}, {'name': 'admin', 'href': 'admin/'}, {'name': 'audit', 'href': 'audit/'}])


class Test_NoInspect(ServerCase):
    flags = '--serve admin,audit,docs'

    def test_job_view_gone_admin_remains(self):
        for url in ('/inspect/', '/inspect', '/inspect/nope.js'):
            self.assertEqual(self.client.get(url, raw=True)[0], 404, url)
        code, h, body = self.client.get('/admin/', raw=True)
        if code == 404:
            self.skipTest('server built without the UI')
        self.assertEqual(code, 200)
        self.assertIn('text/html', h['content-type'])
        for src in re.findall(r'(?:src|href)="([^"]+\.(?:js|css))"', body.decode('utf-8')):
            code = self.client.get(urljoin('/admin/', src), raw=True)[0]
            self.assertEqual(code, 200, src)

    def test_listing(self):
        code, _, body = self.client.get('/', raw=True, headers={'Accept': 'application/json'})
        if code == 404:
            self.skipTest('server built without docs or UI')
        names = [i['name'] for i in json.loads(body)['interfaces']]
        self.assertNotIn('inspect', names)
        if self.client.get('/admin/', raw=True)[0] == 404:
            self.skipTest('server built without the UI')
        self.assertIn('admin', names)


class Test_NoAdmin(ServerCase):
    flags = '--serve inspect,audit,docs'

    def test_admin_gone_job_view_remains(self):
        for url in ('/admin/', '/admin'):
            self.assertEqual(self.client.get(url, raw=True)[0], 404, url)
        code, _, body = self.client.get('/inspect/', raw=True)
        if code == 404:
            self.skipTest('server built without the UI')
        self.assertEqual(code, 200)
        self.assertEqual(self.client.get('/ui/inspect-app.js', raw=True)[0], 200)
        code, _, body = self.client.get('/', raw=True, headers={'Accept': 'application/json'})
        names = [i['name'] for i in json.loads(body)['interfaces']]
        self.assertIn('inspect', names)
        self.assertNotIn('admin', names)


class Test_NoAudit(ServerCase):
    flags = '--serve inspect,admin,docs'

    def test_audit_gone_other_pages_remain(self):
        for url in ('/audit/', '/audit', '/audit/nope.js'):
            self.assertEqual(self.client.get(url, raw=True)[0], 404, url)
        code, _, _ = self.client.get('/admin/', raw=True)
        if code == 404:
            self.skipTest('server built without the UI')
        self.assertEqual(code, 200)
        self.assertEqual(self.client.get('/inspect/', raw=True)[0], 200)
        self.assertEqual(self.client.get('/ui/audit-app.js', raw=True)[0], 200)    # the files are shared; only the page goes
        code, _, body = self.client.get('/', raw=True, headers={'Accept': 'application/json'})
        names = [i['name'] for i in json.loads(body)['interfaces']]
        self.assertIn('admin', names)
        self.assertNotIn('audit', names)
