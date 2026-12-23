"""lgd's options: short switches, LGD_* environment variables (the command line wins), boolean values and the grouped
--help. Needs LG_TEST_LGD (path of the lgd binary)."""
import json
import os
import pty
import re
import select
import shutil
import signal
import subprocess
import tempfile
import unittest

from lgclient import Client, shed_answer
from lgserver import alive, descendants, terminate, wait_ready, wait_until

LGD = os.environ.get('LG_TEST_LGD')


@unittest.skipUnless(LGD, 'LG_TEST_LGD not set')
class Test_Options(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.dir, True)
        self.data = os.path.join(self.dir, 'data')
        os.mkdir(self.data)
        self.sock = os.path.join(self.dir, 'socket')

    def run_lgd(self, args, env=None):
        full = dict(os.environ, **(env or {}))
        for k in [k for k in full if k.startswith('LGD_')]:
            if not env or k not in env:
                del full[k]
        return subprocess.run([LGD] + args, capture_output=True, text=True, timeout=10, env=full, cwd=self.dir)

    def serve(self, args, env=None, log=None):
        """A running lgd on the socket; its Client. Its stderr goes to the file log, if given."""
        full = dict(os.environ, **(env or {}))
        for k in [k for k in full if k.startswith('LGD_')]:
            if not env or k not in env:
                del full[k]
        err = open(log, 'wb') if log else subprocess.DEVNULL
        proc = subprocess.Popen([LGD] + args, env=full, cwd=self.dir, start_new_session=True, stdin=subprocess.DEVNULL,
                                stdout=subprocess.DEVNULL, stderr=err)
        if log:
            err.close()

        def stop():
            client.close()
            terminate(proc)
        client = Client(sockpath=self.sock)
        self.addCleanup(stop)
        wait_ready(client, proc, 10)
        return client

    def test_help_is_grouped_and_names_the_environment(self):
        r = self.run_lgd(['--help'])
        self.assertEqual(r.returncode, 0)
        for text in ('Listening and connections:', 'Limits:', 'Responses:', 'Durability:', 'Surface:', 'Diagnostics:', 'Introspection:',
                     '-d, --dir DIR', '-s, --sync MODE', '[LGD_SYNC_DELAY]', '--serve LIST', '[LGD_SERVE]'):
            self.assertIn(text, r.stdout)
        self.assertEqual(r.stderr, '')

    def test_every_option_is_in_the_operations_table(self):
        with open(os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', '..', 'docs', 'OPERATIONS.md')) as f:
            docs = f.read()
        names = set(re.findall(r'^\s+(?:-\w, )?(--[a-z][a-z-]*)', self.run_lgd(['--help']).stdout, re.M))
        self.assertGreater(len(names), 30)
        for name in sorted(names):
            self.assertIn('`' + name, docs, name + ' is not in the flags table of docs/OPERATIONS.md')

    def test_short_switches(self):
        client = self.serve(['-d', self.data, '-l', 'unix:' + self.sock, '-s', 'commit', '-L', 'error', '-c', '8'])
        self.assertEqual(client.get('/lg/status')[0], 200)
        r = self.run_lgd(['-V'])
        self.assertEqual((r.returncode, r.stdout.startswith('lgd')), (0, True))

    def test_environment_sets_options(self):
        client = self.serve([], {'LGD_DIR': self.data, 'LGD_LISTEN': 'unix:' + self.sock, 'LGD_SERVE': 'inspect'})
        self.assertEqual(client.get('/lg/status')[0], 200)
        self.assertEqual(client.get('/openapi.json')[0], 404)

    def test_the_command_line_wins_over_the_environment(self):
        client = self.serve(['--serve', 'all', '-d', self.data], {'LGD_DIR': '/nonexistent', 'LGD_SERVE': 'none',
                                                               'LGD_LISTEN': 'unix:' + self.sock})
        if client.get('/docs/', raw=True)[0] == 404:
            self.skipTest('server built without docs')
        self.assertEqual(client.get('/openapi.json')[0], 200)

    def test_a_repeatable_option_takes_a_comma_separated_list(self):
        client = self.serve(['-d', self.data, '-l', 'unix:' + self.sock],
                            {'LGD_CORS_ORIGIN': 'https://a.example,https://b.example'})
        for origin in ('https://a.example', 'https://b.example'):
            code, h, _ = client.request('OPTIONS', '/lg/job', headers={
                'Origin': origin, 'Access-Control-Request-Method': 'POST'})
            self.assertEqual(h.get('access-control-allow-origin'), origin)
        code, h, _ = client.request('OPTIONS', '/lg/job', headers={
            'Origin': 'https://c.example', 'Access-Control-Request-Method': 'POST'})
        self.assertNotIn('access-control-allow-origin', h)

    def test_bad_values_are_refused_and_name_their_source(self):
        r = self.run_lgd(['-d', self.data], {'LGD_CONNS': 'many'})
        self.assertEqual(r.returncode, 2)
        self.assertIn('bad value for LGD_CONNS: many', r.stderr)
        r = self.run_lgd(['-d', self.data, '--conns', 'many'])
        self.assertEqual(r.returncode, 2)
        self.assertIn('bad value for --conns: many', r.stderr)
        r = self.run_lgd(['-d', self.data], {'LGD_SERVE': 'inspect,maybe'})
        self.assertEqual(r.returncode, 2)
        self.assertIn('bad value for LGD_SERVE: maybe', r.stderr)

    def test_booleans_need_a_value_and_the_negative_spellings_are_gone(self):
        for args in (['--serve'], ['--compress'], ['--cors-credentials'], ['--no-compress']):
            r = self.run_lgd(['-d', self.data] + args)
            self.assertEqual(r.returncode, 2, args)

    def test_options_that_became_build_settings_or_pages_are_gone(self):
        for args in (['--inspect', 'off'], ['--admin', 'off'], ['--audit', 'off'], ['--docs', 'off'], ['--max-url', '100'],
                     ['--max-headers', '10'], ['--max-header-bytes', '2048'], ['--compress-min', '10'],
                     ['--compress-level', '3'], ['--cors-max-age', '60']):
            r = self.run_lgd(['-d', self.data] + args)
            self.assertEqual(r.returncode, 2, args)

    def banner(self, args):
        """What lgd prints on a terminal at startup (stderr is a pty), up to the blank line that ends it (a pty writes CRLF)."""
        master, slave = pty.openpty()
        proc = subprocess.Popen([LGD, '--listen', '127.0.0.1:0', '-d', self.data] + args, cwd=self.dir, start_new_session=True,
                                stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=slave)
        os.close(slave)
        out = b''
        try:
            while b'\r\n\r\n' not in out.split(b'serving', 1)[-1]:
                if not select.select([master], [], [], 5)[0]:
                    break
                try:
                    out += os.read(master, 4096)
                except OSError:
                    break
        finally:
            os.killpg(proc.pid, signal.SIGTERM)
            proc.wait(10)
            os.close(master)
        return out.decode()

    def test_startup_banner_lists_the_pages_that_are_on(self):
        b = self.banner([])
        self.assertIn('lgd is serving http://127.0.0.1:0/', b)
        if '/inspect/' not in b:
            self.skipTest('server built without the UI')
        self.assertIn('/admin/', b)
        self.assertIn('/audit/', b)
        self.assertNotIn('curl', b)
        b = self.banner(['--serve', 'inspect,audit'])
        self.assertIn('/inspect/', b)
        self.assertNotIn('/admin/', b)
        b = self.banner(['--serve', 'admin,audit'])
        self.assertNotIn('/inspect/', b)
        self.assertIn('/admin/', b)
        b = self.banner(['--serve', 'inspect,admin'])
        self.assertNotIn('/audit/', b)
        self.assertIn('/admin/', b)
        b = self.banner(['--serve', 'none'])
        self.assertNotIn('/admin/', b)

    def test_no_options_uses_a_default_directory_made_on_demand(self):
        self.serve(['--listen', 'unix:' + self.sock])
        self.assertTrue(os.path.isdir(os.path.join(self.dir, 'lg-data')))

    def test_default_directory_is_group_writable_at_most_and_follows_the_umask(self):
        for umask, mode in ((0o077, 0o700), (0o022, 0o750), (0o002, 0o770)):
            with self.subTest(umask=oct(umask)):
                self.addCleanup(os.umask, os.umask(umask))
                d = tempfile.mkdtemp(dir=self.dir)
                r = subprocess.run([LGD, '--print-routes'], capture_output=True, cwd=d, timeout=10)
                self.assertEqual(r.returncode, 0)
                self.assertFalse(os.path.exists(os.path.join(d, 'lg-data')))
                sock = os.path.join(d, 's')
                p = subprocess.Popen([LGD, '--listen', 'unix:' + sock], cwd=d, start_new_session=True,
                                     stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
                self.addCleanup(terminate, p)
                wait_ready(Client(sockpath=sock), p, 10)
                self.assertEqual(os.stat(os.path.join(d, 'lg-data')).st_mode & 0o777, mode)

    def test_print_flags_do_not_create_the_default_directory(self):
        for flag in ('--print-routes', '--print-params'):
            r = self.run_lgd([flag])
            self.assertEqual(r.returncode, 0, r.stderr)
            self.assertTrue(r.stdout)
            self.assertFalse(os.path.exists(os.path.join(self.dir, 'lg-data')), flag)

    def test_idle_zero_means_one_second_not_the_default(self):
        client = self.serve(['-d', self.data, '-l', 'unix:' + self.sock, '--idle', '0'])
        self.assertEqual(client.get('/lg/status')[0], 200)
        wait_until(lambda: self.hung_up(client), 10, 'the idle connection to be closed')

    def hung_up(self, client):
        client.conn.sock.settimeout(0.1)
        try:
            return client.conn.sock.recv(1) == b''
        except OSError:
            return False

    def test_an_explicit_directory_must_exist(self):
        r = self.run_lgd(['-d', os.path.join(self.dir, 'nope')])
        self.assertNotEqual(r.returncode, 0)
        self.assertFalse(os.path.exists(os.path.join(self.dir, 'nope')))
        self.assertFalse(os.path.exists(os.path.join(self.dir, 'lg-data')))

    def test_socket_without_a_mode_follows_the_umask(self):
        self.addCleanup(os.umask, os.umask(0o077))
        self.serve(['-d', self.data, '-l', 'unix:' + self.sock])
        self.assertEqual(os.stat(self.sock).st_mode & 0o777, 0o700)

    def test_socket_mode_overrides_the_umask_at_creation(self):
        self.addCleanup(os.umask, os.umask(0o077))
        self.serve(['-d', self.data, '-l', 'unix:' + self.sock, '--socket-mode', '666'])
        self.assertEqual(os.stat(self.sock).st_mode & 0o777, 0o666)

    def test_every_valued_option_is_accepted(self):
        client = self.serve([
            '-d', self.data, '-l', 'unix:' + self.sock, '--socket-mode', '660', '--allow-uid', str(os.getuid()),
            '--allow-gid', str(os.getgid()), '--spool-at', '1024', '--header-timeout', '0', '--idle', '5',
            '--cors-origin', 'https://a.example', '--cors-credentials', 'on', '--sync-threads', '2', '--serve', 'docs,admin'])
        self.assertEqual(client.get('/lg/status')[0], 200)
        self.assertEqual(os.stat(self.sock).st_mode & 0o777, 0o660)
        code, h, _ = client.request('OPTIONS', '/lg/job', headers={
            'Origin': 'https://a.example', 'Access-Control-Request-Method': 'POST'})
        self.assertEqual((h.get('access-control-allow-credentials'), h.get('access-control-max-age')), ('true', None))

    def test_out_of_range_and_malformed_values_are_refused(self):
        for args, bad in ((['--socket-mode', '9'], '--socket-mode: 9'), (['--socket-mode', '10000'], '--socket-mode: 10000'),
                          (['--allow-uid', '-1'], '--allow-uid: -1'), (['--allow-gid', 'root'], '--allow-gid: root'),
                          (['--spool-at', 'x'], '--spool-at: x'), (['--header-timeout', '1.5'], '--header-timeout: 1.5'),
                          (['--idle', ''], '--idle: '),
                          (['--sync-threads', '100000'], '--sync-threads: 100000'),
                          (['--max-depth', '129'], '--max-depth: 129')):
            r = self.run_lgd(['-d', self.data] + args)
            self.assertEqual(r.returncode, 2, args)
            self.assertIn('bad value for ' + bad, r.stderr)

    def test_bad_enumerated_and_boolean_values_are_refused(self):
        for args, text in ((['--cors-credentials', 'maybe'], 'bad value for --cors-credentials: maybe (on or off)'),
                           (['--sync', 'sometimes'], 'bad value for --sync: sometimes (lazy, commit or none)'),
                           (['--compress', 'maybe'], 'bad value for --compress: maybe (on or off)'),
                           (['--serve', 'inspect,wiki'], 'bad value for --serve: wiki'),
                           (['--serve', ''], 'bad value for --serve: empty')):
            r = self.run_lgd(['-d', self.data] + args)
            self.assertEqual(r.returncode, 2, args)
            self.assertIn(text, r.stderr)
        r = self.run_lgd(['-d', self.data], {'LGD_SYNC': 'sometimes'})
        self.assertEqual(r.returncode, 2)
        self.assertIn('bad value for LGD_SYNC: sometimes', r.stderr)

    def test_a_stray_argument_prints_usage(self):
        r = self.run_lgd(['-d', self.data, 'stray'])
        self.assertEqual(r.returncode, 2)
        self.assertIn('usage: lgd', r.stderr)

    def test_a_default_directory_that_cannot_be_made_is_refused(self):
        os.chmod(self.dir, 0o500)
        self.addCleanup(os.chmod, self.dir, 0o700)
        if os.access(self.dir, os.W_OK):
            self.skipTest('directory permissions are not enforced')
        r = self.run_lgd([])
        self.assertEqual(r.returncode, 2)
        self.assertIn('cannot create lg-data', r.stderr)
        self.assertIn('--dir', r.stderr)

    def test_an_address_that_cannot_be_served_exits_1(self):
        r = self.run_lgd(['-d', self.data, '-l', 'unix:' + os.path.join(self.dir, 'no', 'such', 'dir', 'sock')])
        self.assertEqual(r.returncode, 1)
        self.assertIn('lgd: cannot serve on unix:', r.stderr)

    def test_a_body_that_cannot_be_spooled_is_a_500(self):
        client = self.serve(['-d', self.data, '-l', 'unix:' + self.sock, '--spool-at', '16'],
                            {'TMPDIR': os.path.join(self.dir, 'no-such-tmp')})
        code, _, err = client.post('/lg/manage/job', json_body={'meta': {'x': 'a' * 64}})
        self.assertEqual((code, err['error'], err['message']), (500, 'IO', 'cannot spool request body'))
        self.assertEqual(client.post('/lg/manage/job', json_body={'meta': {}})[0], 201)

    def test_connections_over_the_cap_get_a_503_with_retry_after(self):
        held = self.serve(['-d', self.data, '-l', 'unix:' + self.sock, '--conns', '1'])
        self.assertEqual(held.get('/lg/status')[0], 200)  # this connection keeps the only slot
        answer = shed_answer(self.sock, 10)
        self.assertIsNotNone(answer, 'the second connection was accepted')
        status, headers, body = answer
        err = json.loads(body)
        self.assertEqual((status, err['error'], err['message']), (503, 'BUSY', 'too many connections'))
        self.assertIn('retry-after', headers)
        self.assertEqual(headers.get('cache-control'), 'no-store')

    @staticmethod
    def text(path):
        with open(path) as f:
            return f.read()

    def test_a_job_index_that_is_already_being_built_is_left_to_the_other_process(self):
        import fcntl
        log = os.path.join(self.dir, 'lgd.log')
        with open(os.path.join(self.data, '.index.lock'), 'w') as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            client = self.serve(['-d', self.data, '-l', 'unix:' + self.sock, '--log', 'index=info'], log=log)
            wait_until(lambda: 'already being built by another process' in self.text(log), what='the index note')
        self.assertEqual(client.get('/lg/status')[0], 200)

    def test_a_job_index_that_cannot_be_built_is_reported_and_requests_still_work(self):
        os.chmod(self.data, 0o500)
        self.addCleanup(os.chmod, self.data, 0o700)
        if os.access(self.data, os.W_OK):
            self.skipTest('directory permissions are not enforced')
        log = os.path.join(self.dir, 'lgd.log')
        client = self.serve(['-d', self.data, '-l', 'unix:' + self.sock, '--log', 'warn'], log=log)
        wait_until(lambda: 'the job index helper ended abnormally' in self.text(log), what='the helper warning')
        self.assertIn('job index build failed', self.text(log))
        self.assertEqual(client.get('/lg/status')[0], 200)

    def test_keyboard_interrupt_is_a_graceful_exit(self):
        """Ctrl-C sends SIGINT to every process of the foreground group, the helper and the connection children included."""
        for name, send in (('the master', lambda p: os.kill(p.pid, signal.SIGINT)), ('the whole group', lambda p: os.killpg(p.pid, signal.SIGINT))):
            with self.subTest(name):
                proc = subprocess.Popen([LGD, '-d', self.data, '-l', 'unix:' + self.sock], cwd=self.dir, start_new_session=True,
                                        stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
                client = Client(sockpath=self.sock)
                try:
                    wait_ready(client, proc, 10)
                    tree = descendants(proc.pid)
                    send(proc)
                    self.assertEqual(proc.wait(10), 0)
                    wait_until(lambda: not any(alive(p) for p in tree), 10, 'the server processes to exit')
                finally:
                    client.close()
                    if proc.poll() is None:
                        proc.kill()
                        proc.wait()


if __name__ == '__main__':
    unittest.main()
