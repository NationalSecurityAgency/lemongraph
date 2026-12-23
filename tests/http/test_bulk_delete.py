"""Bulk delete by age: DELETE /lg/manage/job with created/modified filters (new surface).

Assumed response shape (to confirm when implemented): JSON {"deleted": [ids], "count": n, "more": bool}.
Dates are epoch seconds or ISO 8601 UTC; they use internal timestamps, never the UUID."""
import time
import unittest

from lgserver import ServerCase

FUTURE = 4102444800   # 2100-01-01
PAST = 946684800      # 2000-01-01


def next_second():
    """job timestamps have one-second resolution: wait for the next whole second (<= 1s) instead of a fixed 1.1s"""
    time.sleep(1.02 - (time.time() % 1))


class Test_BulkDelete(ServerCase):
    def make(self, n=1, user='alice'):
        ids = []
        for _ in range(n):
            ids.append(self.make_job(config={'roles': {user: 'reader'}}))
        return ids

    def exists(self, job):
        return self.client.get('/lg/job/%s' % job)[0] == 200

    def test_requires_a_filter(self):
        (job,) = self.make()
        code, _, body = self.client.delete('/lg/manage/job')
        self.assertEqual(code, 400)
        self.assertTrue(self.exists(job))

    def test_dry_run_lists_without_deleting(self):
        jobs = self.make(3)
        code, _, body = self.client.delete('/lg/manage/job', params={'created_before': FUTURE, 'dry_run': 1})
        self.assertEqual(code, 200)
        self.assertEqual(sorted(body['deleted']), sorted(jobs))
        self.assertEqual(body['count'], 3)
        self.assertTrue(all(self.exists(j) for j in jobs))

    def test_created_window(self):
        jobs = self.make(2)
        code, _, body = self.client.delete('/lg/manage/job', params={'created_after': FUTURE})
        self.assertEqual((code, body['count']), (200, 0))
        code, _, body = self.client.delete('/lg/manage/job', params={'created_before': PAST})
        self.assertEqual((code, body['count']), (200, 0))
        self.assertTrue(all(self.exists(j) for j in jobs))
        code, _, body = self.client.delete('/lg/manage/job', params={'created_after': PAST, 'created_before': FUTURE})
        self.assertEqual(sorted(body['deleted']), sorted(jobs))
        self.assertFalse(any(self.exists(j) for j in jobs))

    def test_scoped_to_caller(self):
        mine, = self.make(1, user='alice')
        theirs, = self.make(1, user='bob')
        code, _, body = self.client.delete('/lg/manage/job', params={'created_before': FUTURE, 'user': 'alice'})
        self.assertEqual(body['deleted'], [mine])
        self.assertFalse(self.exists(mine))
        self.assertTrue(self.exists(theirs))

    def test_limit_and_more_make_it_resumable(self):
        jobs = self.make(5)
        gone = []
        for _ in range(10):
            code, _, body = self.client.delete('/lg/manage/job', params={'created_before': FUTURE, 'limit': 2})
            self.assertEqual(code, 200)
            self.assertLessEqual(body['count'], 2)
            gone += body['deleted']
            if not body['more']:
                break
        self.assertEqual(sorted(gone), sorted(jobs))
        code, _, body = self.client.delete('/lg/manage/job', params={'created_before': FUTURE})   # idempotent
        self.assertEqual(body['count'], 0)

    def test_modified_tracks_any_write(self):
        quiet, busy = self.make(2)
        next_second()
        cutoff = time.time()
        next_second()
        self.client.post('/lg/manage/job/%s' % busy, json_body={'nodes': [{'type': 'a', 'value': '1'}]})
        code, _, body = self.client.delete('/lg/manage/job', params={'modified_after': cutoff, 'dry_run': 1})
        self.assertEqual(body['deleted'], [busy])
        code, _, body = self.client.delete('/lg/manage/job', params={'modified_before': cutoff, 'dry_run': 1})
        self.assertEqual(body['deleted'], [quiet])

    def test_task_touch_counts_as_activity(self):
        c = self.client
        job = self.make_job({
            'config': {'enabled': True}, 'adapters': {'FOO': {'query': 'n()'}}, 'nodes': [{'type': 'a', 'value': '1'}]})
        next_second()
        cutoff = time.time()
        next_second()
        code, headers, _ = c.post('/lg/adapter/FOO')
        self.assertEqual(code, 200)
        self.assertEqual(c.post(headers['location'], json_body={'state': ['active']})[0], 200)    # the keepalive
        code, _, body = c.delete('/lg/manage/job', params={'modified_after': cutoff, 'dry_run': 1})
        self.assertIn(job, body['deleted'])


if __name__ == '__main__':
    unittest.main()
