"""The base of the long-polling suites (test_wait*.py): a server with --max-wait 3 and helpers to build jobs and to hold a
request on its own connection."""
import threading
import time

from lgclient import Client
from lgserver import ServerCase, wait_until

CAP = 3          # the --max-wait the suite runs with
QUICK = 1.5      # an answer that needs no waiting is back inside this


class Base(ServerCase):
    flags = '--max-wait 3 --log http=debug'

    def held(self, n=1):
        """Waits until n requests are parked: the server logs a debug line once a hold has registered for news."""
        wait_until(lambda: self.log_text().count('holding for up to') >= n, 5, '%d held request(s)' % n)

    def make(self, adapters=None, nodes=1, **config):
        body = {'config': config, 'adapters': adapters or {}, 'nodes': [{'type': 'a', 'value': 'n%d' % i} for i in range(nodes)]}
        return self.make_job(body)

    def write(self, job, value, type='a'):
        code, _, _ = self.client.post('/lg/manage/job/%s' % job, json_body={'nodes': [{'type': type, 'value': value}]})
        self.assertEqual(code, 200)

    def pos(self, job):
        return self.client.get('/lg/job/%s/delta' % job)[2][0]['pos']

    def later(self, fn, delay=0.3):
        """Runs fn on another thread after delay seconds; the returned function joins it and re-raises what it raised."""
        err = []

        def run():
            time.sleep(delay)
            try:
                fn()
            except BaseException as e:  # noqa: BLE001 - handed to the joining thread
                err.append(e)
        t = threading.Thread(target=run)
        t.start()

        def join():
            t.join(30)
            if err:
                raise err[0]
        return join

    def waiter(self, method, url, **kw):
        """Starts a request on its own connection; the returned function waits for it and gives (status, headers, data, seconds)."""
        out = []
        c = Client(sockpath=self.sock, timeout=30)
        self.addCleanup(c.close)

        def run():
            t0 = time.time()
            try:
                out.append(c.request(method, url, **kw) + (time.time() - t0,))
            except BaseException as e:  # noqa: BLE001
                out.append(e)
        t = threading.Thread(target=run)
        t.start()

        def result():
            t.join(30)
            self.assertFalse(t.is_alive(), 'the held request never answered')
            if isinstance(out[0], BaseException):
                raise out[0]
            return out[0]
        return result
