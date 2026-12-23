"""The job index is synced by a helper process at boot, which also drops the rows of jobs whose files are gone."""
import os
import re

from lgserver import ServerCase


class Test_IndexBoot(ServerCase):
    flags = '--log warn,http=debug,index=info'

    def test_boot_sync_drops_rows_of_deleted_jobs(self):
        ids = [self.make_job() for _ in range(3)]
        os.unlink(os.path.join(self.dir, 'data', ids[0] + '.db'))
        self.restart_server()
        text = self.wait_log('job index synced')
        m = re.search(r'index\[(\d+)\]: job index synced: 2 jobs, 1 stale rows dropped', text)
        self.assertTrue(m, text)
        # a helper of its own, not the master or a request child
        self.assertNotEqual(int(m.group(1)), self.proc.pid)
        code, _, usage = self.client.get('/lg/manage/usage')
        self.assertEqual(code, 200)
        self.assertEqual(usage['storage']['jobs'], 2)
        self.assertEqual(self.client.get('/lg/job/%s/status' % ids[1])[0], 200)
        self.assertEqual(self.client.get('/lg/job/%s/status' % ids[0])[0], 404)
