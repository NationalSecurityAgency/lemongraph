"""Durability modes (new surface). The sync helper logs "flushed <id>" at debug level each time it flushes a job; that line is what these tests wait for."""
import os
import signal
import unittest

from lgserver import ServerCase, descendants, proc_info, wait_until


class SyncCase(ServerCase):
    flags = '--sync-delay 100 --sync-max 400 --log sync=debug'

    def master_children(self):
        """pids of lgd's direct children (the template runs it under a shell)"""
        info = {p: proc_info(p) for p in descendants(self.proc.pid)}
        lgds = [p for p, i in info.items() if i and i[1] == 'lgd' and not i[2].startswith('Z')]
        master = [p for p in lgds if info[p][0] not in lgds]
        self.assertEqual(len(master), 1)
        return [p for p in lgds if info[p][0] == master[0]]

    def flushes(self, job_id):
        with open(self.log, errors='replace') as fh:
            return sum(1 for line in fh if 'flushed %s' % job_id in line and ' sync[' in line)

    def wait_flushes(self, job_id, atleast, timeout=20):
        wait_until(lambda: self.flushes(job_id) >= atleast, timeout, '%d flush(es) of %s' % (atleast, job_id))

    def create(self, headers=None):
        code, hdr, body = self.client.post('/lg/manage/job', json_body={}, headers=headers)
        self.assertEqual(code, 201)
        return body['job']


class Test_LazySync(SyncCase):
    def test_write_is_flushed_after_the_quiet_delay(self):
        job = self.create()
        self.wait_flushes(job, 1)
        n = self.flushes(job)
        code, _, _ = self.client.post('/lg/manage/job/%s' % job, json_body={'nodes': [{'type': 'a', 'value': 'b'}]})
        self.assertIn(code, (200, 201, 204))
        self.wait_flushes(job, n + 1)

    def test_x_lg_sync_write_succeeds_and_is_not_a_noop_on_errors(self):
        h = {'X-lg-sync': '1'}
        job = self.create(h)
        code, _, _ = self.client.post('/lg/manage/job/%s' % job, json_body={'nodes': [{'type': 'a', 'value': 'c'}]}, headers=h)
        self.assertIn(code, (200, 201, 204))
        code, _, _ = self.client.post('/lg/manage/job/00000000-0000-4000-8000-000000000000', json_body={}, headers=h)
        self.assertEqual(code, 404)

    def test_delete_does_not_fail_the_helper(self):
        job = self.create()
        code, _, _ = self.client.delete('/lg/manage/job/%s' % job)
        self.assertIn(code, (200, 204))
        code, _, _ = self.client.get('/lg/job/%s' % job)
        self.assertEqual(code, 404)

    def test_helper_restarts_when_killed(self):
        kids = self.master_children()
        helper = min(kids)  # forked before the server accepted anything; the rest are connection children
        os.kill(helper, signal.SIGKILL)
        wait_until(lambda: [p for p in self.master_children() if p != helper], 20, 'the helper to be restarted', 0.05)
        job = self.create()
        self.wait_flushes(job, 1)


class Test_LazyStalled(SyncCase):
    def logged(self, text):
        with open(self.log, errors='replace') as fh:
            return text in fh.read()

    def test_a_helper_that_stops_reading_fills_the_pipe_and_writes_still_succeed(self):
        helper = min(self.master_children())
        made = []
        os.kill(helper, signal.SIGSTOP)
        try:
            for _ in range(20000):  # a pipe holds 64 KiB, an 18-byte notice per job
                made.append(self.create())
                if len(made) % 500 == 0 and self.logged('cannot notify syncd of'):
                    break
            self.assertTrue(self.logged('cannot notify syncd of'), 'the pipe never filled')
            self.assertEqual(self.client.get('/lg/job/%s' % made[-1])[0], 200)
        finally:
            os.kill(helper, signal.SIGCONT)
        self.wait_flushes(made[0], 1)


class Test_LazyDrain(SyncCase):
    extra_more = ' --sync-delay 3600000 --sync-max 3600000'

    def test_shutdown_flushes_what_is_queued(self):
        job = self.create()
        self.assertEqual(self.flushes(job), 0, 'the delay is an hour: nothing flushes before shutdown')
        self.shutdown_server()
        self.wait_flushes(job, 1, 5)


class Test_SyncModes(SyncCase):
    extra_more = ' --sync commit'

    def test_commit_mode_has_no_helper(self):
        job = self.create()
        code, _, _ = self.client.post('/lg/manage/job/%s' % job, json_body={'nodes': [{'type': 'a', 'value': 'b'}]})
        self.assertIn(code, (200, 201, 204))
        self.assertEqual(len(self.master_children()), 1, 'only the client connection: no helper')
        self.client.close()
        wait_until(lambda: not self.master_children(), 10, 'the connection children to leave', 0.05)  # they leave once the client does


class Test_SyncNone(SyncCase):
    extra_more = ' --sync none'

    def test_none_mode_still_honors_x_lg_sync(self):
        h = {'X-lg-sync': '1'}
        job = self.create(h)
        code, _, _ = self.client.post('/lg/manage/job/%s' % job, json_body={'nodes': [{'type': 'a', 'value': 'b'}]}, headers=h)
        self.assertIn(code, (200, 201, 204))


if __name__ == '__main__':
    unittest.main()
