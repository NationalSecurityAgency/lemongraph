"""Server fixture and surface selection for the black-box tests.

LG_TEST_SERVER   shell command template; {sock} and {dir} are substituted. Required.
                 old server, from a lemongraph checkout with a built environment:
                   cd /path/to/lemongraph && /path/to/venv/bin/python -m LemonGraph.server \
                       -s -i {sock} -l warning -w 1 {dir}
{extra}         in the template is the suite's own `flags` (class attribute of the ServerCase), after the harness's --max-wait 0.
LG_TEST_TPS      adapter task tick rate of the server (default 10).
LG_TEST_SEED     seed for the randomized adapter faults (default 1).
A server that never answers on start is aborted so it leaves a core file; the cores are moved to the directory the tests run in
                 (tests/http) and named in the failure. Investigate them and delete them; the gates refuse to pass with core.* files around.
"""
import os
import shutil
import sys
import signal
import subprocess
import tempfile
import time
import unittest

from lgclient import Client

TPS = int(os.environ.get('LG_TEST_TPS', '10'))
SEED = int(os.environ.get('LG_TEST_SEED', '1'))


def descendants(root):
    out = subprocess.run(['ps', '-A', '-o', 'pid=', '-o', 'ppid='], capture_output=True, text=True).stdout
    kids = {}
    for line in out.splitlines():
        pid, ppid = map(int, line.split())
        kids.setdefault(ppid, []).append(pid)
    found, todo = [root], [root]
    while todo:
        for k in kids.get(todo.pop(), ()):
            found.append(k)
            todo.append(k)
    return found


def proc_info(pid):
    """(ppid, command basename, stat) from ps on Linux, macOS and FreeBSD; None if the pid is gone."""
    out = subprocess.run(['ps', '-o', 'ppid=', '-o', 'stat=', '-o', 'comm=', '-p', str(pid)], capture_output=True, text=True).stdout.split(None, 2)
    if len(out) < 3:
        return None
    return int(out[0]), os.path.basename(out[2].strip()), out[1]


def alive(pid):
    info = proc_info(pid)
    return info is not None and not info[2].startswith('Z')


def wait_until(pred, timeout=10, what='the condition', interval=0.02):
    """Polls pred() until it returns something truthy, which is returned; fails with a clear message after timeout seconds."""
    end = time.time() + timeout
    while True:
        got = pred()
        if got:
            return got
        if time.time() >= end:
            raise AssertionError('timed out after %gs waiting for %s' % (timeout, what))
        time.sleep(interval)


def start_command(template, sock, data, extra, cwd, log):
    """Starts the server from the LG_TEST_SERVER template, output to the file log; returns the Popen (own session).
    Long polling is off unless the suite's flags turn it on (later flags win): a claim or delta that says nothing about
    wait would otherwise hold for the default 5 s whenever it finds nothing."""
    with open(log, 'wb') as logfh:
        return subprocess.Popen(template.format(sock=sock, dir=data, extra='--max-wait 0 ' + extra), shell=True, cwd=cwd,
                                start_new_session=True, stdin=subprocess.DEVNULL, stdout=logfh, stderr=subprocess.STDOUT)


def wait_ready(client, proc, timeout=30):
    """Waits until the server process answers /lg/status on the client's socket; fails if it exits first."""
    def answers():
        if proc.poll() is not None:
            raise AssertionError('server exited early: %s' % proc.returncode)
        if os.path.exists(client.sockpath):
            try:
                client.get('/lg/status')
                return True
            except OSError:
                client.close()
        return False
    wait_until(answers, timeout, 'the server to answer', 0.05)


def hung_report(root, sock=None):
    """What a server that never answered was doing: whether its socket file exists, and for each of its processes the state,
    wait channel, current syscall, open descriptors and file locks held (Linux). For the failure message only."""
    pids = descendants(root)
    out = []
    if sock:
        out.append('socket file: %s' % ('present' if os.path.exists(sock) else 'missing'))
    for pid in pids:
        ps = subprocess.run(['ps', '-o', 'pid=', '-o', 'stat=', '-o', 'wchan=', '-o', 'args=', '-p', str(pid)], capture_output=True, text=True).stdout.strip()
        if not ps:
            continue
        out.append(ps)
        try:
            with open('/proc/%d/syscall' % pid) as fh:
                out.append('  syscall: ' + fh.read().strip())
        except OSError:
            pass
        try:
            fds = sorted(os.listdir('/proc/%d/fd' % pid), key=int)
            out.append('  fds: ' + ', '.join('%s=%s' % (fd, os.readlink('/proc/%d/fd/%s' % (pid, fd))) for fd in fds))
        except OSError:
            pass
    try:
        with open('/proc/locks') as fh:
            out += ['lock: ' + l.strip() for l in fh if any(' %d ' % p in l for p in pids)]
    except OSError:
        pass
    return '\n'.join(out)


def abort_for_core(root, workdir):
    """A server that never answered is aborted (SIGABRT) so it leaves a core file to investigate: the cores written in
    workdir (the server's working directory, deleted with the test) are moved to the runner's directory. Returns a line
    for the failure message saying where they went. Needs a core size limit above 0 and a core pattern that writes to the
    working directory."""
    pids = [p for p in descendants(root) if p != root]
    for pid in pids:
        try:
            os.kill(pid, signal.SIGABRT)
        except ProcessLookupError:
            pass
    deadline = time.time() + 20
    while any(alive(p) for p in pids) and time.time() < deadline:
        time.sleep(0.05)
    moved = []
    for name in sorted(os.listdir(workdir)):
        if name.startswith('core'):
            dest = '%s.%d' % (name, int(time.time() * 1000))
            shutil.move(os.path.join(workdir, name), dest)
            moved.append(os.path.abspath(dest))
    if moved:
        return 'core files kept (binary: %s): %s' % (os.environ.get('LG_TEST_SERVER', '').split()[0], ', '.join(moved))
    return 'no core file was written (check ulimit -c and /proc/sys/kernel/core_pattern)'


def terminate(proc, timeout=10):
    """SIGTERM to the server's process group and wait for it to exit: the shell that started it and everything under it. The
    shell dies at once, while the server is still shutting down (and removes its socket file as it goes), so waiting for
    the shell alone lets a restart bind the path and have the old server unlink it."""
    tree = descendants(proc.pid)
    try:
        os.killpg(proc.pid, signal.SIGTERM)
    except ProcessLookupError:
        pass
    proc.wait(timeout)
    wait_until(lambda: not any(alive(p) for p in tree), timeout, 'the server processes to exit')


# small limits, so the tests that cross them stay small
LIMITS = '--max-body 65536 --max-restore 262144 --max-depth 16 --query-budget 300'


class Surface:
    """Job routes and the claim verb, in one place."""
    create = '/lg/manage/job'
    claim = 'POST'

    @staticmethod
    def job(job_id): return '/lg/job/%s' % job_id
    @staticmethod
    def manage(job_id): return '/lg/manage/job/%s' % job_id   # the middleware-only routes of a job

    @classmethod
    def status(cls, job_id): return cls.job(job_id) + '/status'


class ServerCase(unittest.TestCase):
    flags = ''         # server flags this suite needs
    extra_more = ''    # appended after the flags (later flags win)

    def setUp(self):
        template = os.environ.get('LG_TEST_SERVER')
        if not template:
            self.skipTest('LG_TEST_SERVER not set')
        self.extra = self.flags + self.extra_more
        self.dir = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.dir, True)
        self.sock = os.path.join(self.dir, 'socket')
        self.data = os.path.join(self.dir, 'data')
        os.mkdir(self.data)
        self.client = Client(sockpath=self.sock)
        self.starts = 0
        # a registered cleanup also runs when a subclass's setUp fails after this point, so no server is orphaned
        self.addCleanup(self.stop_server)
        self.start_server()

    def start_server(self):
        """(Re)starts the server on the same socket and data dir and waits until it answers. Server output goes to a
        file (server.log, then server2.log...): workers outlive the shell briefly and would otherwise hold the test
        runner's stdout pipe open."""
        self.starts += 1
        self.log = os.path.join(self.dir, 'server.log' if self.starts == 1 else 'server%d.log' % self.starts)
        self.proc = start_command(os.environ['LG_TEST_SERVER'], self.sock, self.data, self.extra, self.dir, self.log)
        try:
            wait_ready(self.client, self.proc)
        except AssertionError as e:
            report = hung_report(self.proc.pid, self.sock)
            cores = abort_for_core(self.proc.pid, self.dir)
            raise AssertionError('%s\n%s\n--- server log ---\n%s\n%s' % (e, report, self.log_text()[-2000:], cores)) from None

    def shutdown_server(self, timeout=20):
        """A graceful stop (SIGTERM, then wait), leaving the socket path free for start_server."""
        self.client.close()
        terminate(self.proc, timeout)
        try:
            os.unlink(self.sock)
        except FileNotFoundError:   # the server's own exit may remove it at any moment
            pass

    def restart_server(self):
        self.shutdown_server()
        self.start_server()

    def make_job(self, body=None, **fields):
        """Creates a job from the body dict and/or keyword fields (POST /lg/job, which must answer 201); returns its id."""
        code, _, data = self.client.post(Surface.create, json_body=dict(body or {}, **fields))
        self.assertEqual(code, 201, data)
        return data['job']

    @staticmethod
    def job_url(job, *tail):
        """/lg/job/<job>, with the path segments in tail appended: job_url(job, 'adapters') -> /lg/job/<job>/adapters"""
        return '/'.join(('/lg/job', job) + tail)

    @staticmethod
    def manage_url(job, *tail):
        """/lg/manage/job/<job> with tail appended: where the middleware-only methods of the job's resources are."""
        return '/'.join(('/lg/manage/job', job) + tail)

    def query(self, job, query, **params):
        """GET the job's query route with the query text (and any other parameters); returns the client's (status, headers, data)."""
        return self.client.get(self.job_url(job, 'query'), params={'query': query, **params})

    def log_text(self):
        with open(self.log, errors='replace') as fh:
            return fh.read()

    def wait_log(self, needle, timeout=5):
        """The log text once it contains needle; fails (showing the log) if it never does."""
        def seen():
            text = self.log_text()
            return text if needle in text else None
        try:
            return wait_until(seen, timeout, 'log text %r' % needle)
        except AssertionError as e:
            raise AssertionError('%s\n%s' % (e, self.log_text()[-2000:])) from None

    def tearDown(self):
        pass

    def stop_server(self):
        self.client.close()
        if not self._outcome.success:
            with open(self.log, errors='replace') as fh:
                sys.stderr.write('--- server log ---\n' + fh.read()[-2000:])
        tree = descendants(self.proc.pid)
        try:
            os.killpg(self.proc.pid, signal.SIGTERM)
        except ProcessLookupError:
            pass
        try:
            self.proc.wait(5)
        except subprocess.TimeoutExpired:
            pass
        # servers put workers in their own sessions; make sure nothing outlives the test
        deadline = time.time() + 5
        while any(alive(p) for p in tree) and time.time() < deadline:
            time.sleep(0.05)
        for p in tree:
            if alive(p):
                try:
                    os.kill(p, signal.SIGKILL)
                except ProcessLookupError:
                    pass
        self.proc.wait(5)
