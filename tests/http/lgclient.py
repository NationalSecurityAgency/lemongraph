"""Minimal stdlib-only JSON HTTP client over a unix socket (or TCP)."""
import http.client
import json
import os
import socket
from urllib.parse import quote

CONTRACT = os.environ.get('LG_TEST_CONTRACT', '1') != '0'


class UnixConnection(http.client.HTTPConnection):
    def __init__(self, path, timeout=None):
        super().__init__('localhost', timeout=timeout)
        self.path = path

    def connect(self):
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.settimeout(self.timeout)
        self.sock.connect(self.path)


def shed_answer(sockpath, timeout):
    """Opens a new connection and returns the (status, headers, body) the server sends on accept when it is over its connection
    cap (the 503 needs no request, and sending one races the server's close); None when the connection was accepted and the
    server waits for a request. Not a Client: the contract check does not know this answer."""
    conn = UnixConnection(sockpath, timeout)
    try:
        conn.connect()
        res = http.client.HTTPResponse(conn.sock, method='GET')
        res.begin()
        return res.status, {k.lower(): v for k, v in res.getheaders()}, res.read()
    except socket.timeout:  # TimeoutError only from Python 3.10
        return None
    finally:
        conn.close()


class Client:
    def __init__(self, sockpath=None, host='127.0.0.1', port=8000, timeout=20):
        self.sockpath, self.host, self.port, self.timeout = sockpath, host, port, timeout
        self.conn = None

    def close(self):
        if self.conn is not None:
            self.conn.close()
            self.conn = None

    def request(self, method, url, json_body=None, params=None, headers=None, body=None, raw=False):
        h = dict(headers or {})
        if json_body is not None:
            body = json.dumps(json_body, separators=(',', ':'))
            h['Content-Type'] = 'application/json'
        if params:
            url += '?' + '&'.join('%s=%s' % (quote(k), quote(str(x))) for k, v in params.items() for x in (v if isinstance(v, list) else [v]))
        for attempt in (0, 1):
            if self.conn is None:
                self.conn = UnixConnection(self.sockpath, self.timeout) if self.sockpath else http.client.HTTPConnection(self.host, self.port, timeout=self.timeout)
            try:
                self.conn.request(method, url, body=body, headers=h)
                res = self.conn.getresponse()
                break
            except (BrokenPipeError, ConnectionResetError, http.client.HTTPException):
                self.close()
                if attempt or method not in ('GET', 'HEAD'):  # a reused connection may have idled out; never replay a write
                    raise
        data = res.read()
        headers = {k.lower(): v for k, v in res.getheaders()}
        if not raw and 'application/json' in headers.get('content-type', '') and data:
            data = json.loads(data)
        if headers.get('connection', '').lower() == 'close':
            self.close()
        if CONTRACT:
            import contract
            contract.verify(method, url, res.status, headers, data)
        return res.status, headers, data

    def get(self, url, **kw):
        return self.request('GET', url, **kw)

    def post(self, url, **kw):
        return self.request('POST', url, **kw)

    def delete(self, url, **kw):
        return self.request('DELETE', url, **kw)

    def task_url(self, job, task):
        """Where an adapter reports on a task (the claim's Location), built from the task's identifiers."""
        code, _, data = self.get('/lg/job/%s/tasks/%s' % (job, task))
        assert code == 200, (code, data)
        return task_path(data[0])


def task_path(t):
    """The URL of a claimed task, from the identifiers in its header element: what the claim's Location names."""
    return '/lg/adapter/%s/%s/%s' % (t['adapter'], t['job'], t['task'])


def chains(answer):
    """The chains of a single-job query answer: its arrays, between the header record and the trailer (asserted whole)."""
    assert isinstance(answer[0], dict) and answer[0]['pos'] >= 1, answer[:1]
    trailer(answer)
    return [x for x in answer[1:-1] if isinstance(x, list)]


def trailer(answer):
    """The end record of a single-job query answer, asserted present: chains, and more or error when they apply."""
    assert len(answer) >= 2 and isinstance(answer[-1], dict) and 'end' in answer[-1], answer[-1:]
    return answer[-1]['end']


def checkpoints(answer):
    """The checkpoint positions of a streaming query answer, in order."""
    return [x['pos'] for x in answer[1:-1] if isinstance(x, dict)]


class RawStream:
    """A GET over a connection of its own, read by hand: for answers a test reads slowly, cuts off, or expects to end early.
    Not a Client: the contract check does not see it. head is the status line and headers; body grows as read() is called."""
    def __init__(self, sockpath, path, params, timeout=30):
        self.sock = socket.socket(socket.AF_UNIX)
        self.sock.settimeout(timeout)
        self.sock.connect(sockpath)
        qs = '&'.join('%s=%s' % (k, quote(str(v), safe='')) for k, v in params.items())
        self.sock.sendall(('GET %s?%s HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n' % (path, qs)).encode())
        self.raw = b''
        while b'\r\n\r\n' not in self.raw and self.read(65536):
            pass
        self.head, _, self.body = self.raw.partition(b'\r\n\r\n')

    def read(self, n=1 << 20):
        """Reads up to n bytes more; returns how many came (0 at the end)."""
        chunk = self.sock.recv(n)
        self.raw += chunk
        if b'\r\n\r\n' in self.raw:
            self.head, _, self.body = self.raw.partition(b'\r\n\r\n')
        return len(chunk)

    def read_all(self, at_least=None):
        """Reads to the end of the connection, or until the body holds at_least bytes."""
        while (at_least is None or len(self.body) < at_least) and self.read():
            pass
        return self

    def close(self):
        self.sock.close()

    def status(self):
        return int(self.head.split(b' ', 2)[1])

    def records(self):
        """The whole records of a chunked line-per-record answer read so far (a cut-off last line is left out), and whether
        the closing bracket arrived."""
        data, rest = b'', self.body
        while rest:
            size, sep, rest = rest.partition(b'\r\n')
            if not sep:
                break
            n = int(size, 16)
            if n == 0:
                break
            data += rest[:n]
            rest = rest[n + 2:]
        lines = data.split(b'\n')
        assert lines[0] == b'[', lines[:1]
        out, closed = [], False
        for line in lines[1:-1]:            # the last piece is not known to be whole
            if line == b']':
                closed = True
                break
            out.append(json.loads(line.rstrip(b',')))
        return out, closed


def rows(answer):
    """The items of a list answer (job summaries, tasks): everything after its header element."""
    assert isinstance(answer[0], dict) and 'task' not in answer[0] and 'job' not in answer[0], answer[:1]
    return answer[1:]


def head(answer):
    """The header element of an answer: pos (query), total (job summaries), and more and cursor when they apply."""
    return answer[0]


def written(answer):
    """A write's answer less its pos (asserted present): what is left is skipped, when any."""
    assert answer['pos'] >= 1, answer
    return {k: v for k, v in answer.items() if k != 'pos'}
