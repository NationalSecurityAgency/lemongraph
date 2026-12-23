"""Claim order: highest job priority first, jobs at one priority take turns, changes apply on the next claim."""

from lgserver import ServerCase


class Test_ClaimPriority(ServerCase):
    def make(self, priority=None, **config):
        if priority is not None:
            config['priority'] = priority
        config['enabled'] = True
        body = {'config': config, 'adapters': {'FOO': {'query': 'n()', 'limit': 1}}, 'nodes': [{'type': 'a', 'value': '0'}]}
        return self.make_job(body)

    def refill(self, job, n=1):
        for _ in range(n):
            self.serial = getattr(self, 'serial', 0) + 1
            code, _, _ = self.client.post('/lg/manage/job/%s' % job, json_body={
                'nodes': [{'type': 'a', 'value': 'r%d' % self.serial}]})
            self.assertEqual(code, 200)

    def claim(self):
        """claims for FOO and completes the task; returns the job, or None when there is nothing"""
        code, headers, _ = self.client.post('/lg/adapter/FOO')
        if code == 204:
            return None
        self.assertEqual(code, 200)
        loc = headers['location']
        self.assertEqual(self.client.post(loc, json_body={})[0] in (200, 204), True)
        return loc.split('/')[4]                                        # /lg/adapter/NAME/JOB/TASK

    def drain(self):
        while self.claim():
            pass

    def test_higher_priority_first_and_lower_only_when_idle(self):
        low, mid, high = self.make(10), self.make(), self.make(200)
        self.assertEqual([self.claim() for _ in range(3)], [high, mid, low])
        self.assertIsNone(self.claim())
        self.refill(low)
        self.refill(mid)
        self.assertEqual(self.claim(), mid)
        self.refill(high)
        self.assertEqual(self.claim(), high)
        self.assertEqual(self.claim(), low)

    def test_equal_priorities_take_turns(self):
        jobs = [self.make() for _ in range(3)]
        self.drain()
        order = []
        for _ in range(2):
            for j in jobs:
                self.refill(j)
            order.append([self.claim() for _ in range(3)])
            self.drain()
        self.assertEqual(sorted(order[0]), sorted(jobs))
        self.assertEqual(sorted(order[1]), sorted(jobs))
        # a busy job does not keep the turn: with work always waiting, claims cycle through all three
        for j in jobs:
            self.refill(j, 4)
        seq = []
        for _ in range(9):
            seq.append(self.claim())
        self.assertEqual(seq[:3], seq[3:6])
        self.assertEqual(seq[3:6], seq[6:9])
        self.assertEqual(sorted(seq[:3]), sorted(jobs))

    def test_priority_change_applies_to_the_next_claim(self):
        a, b, c = self.make(), self.make(), self.make()
        self.drain()
        for j in (a, b, c):
            self.refill(j)
        code, _, _ = self.client.post('/lg/manage/job/%s/config' % c, json_body={'priority': 255})
        self.assertEqual(code, 200)
        self.assertEqual(self.claim(), c)
        self.client.post('/lg/manage/job/%s/config' % a, json_body={'priority': 0})
        self.assertEqual(self.claim(), b)
        self.assertEqual(self.claim(), a)
        self.assertIsNone(self.claim())

    def test_disabled_jobs_are_not_claimed(self):
        a, b = self.make(), self.make()
        self.drain()
        self.refill(a)
        self.refill(b)
        self.assertEqual(self.client.post('/lg/manage/job/%s/config' % a, json_body={'enabled': False})[0], 200)
        self.assertEqual(self.claim(), b)
        self.assertIsNone(self.claim())
        self.assertEqual(self.client.post('/lg/manage/job/%s/config' % a, json_body={'enabled': True})[0], 200)
        self.assertEqual(self.claim(), a)

    def test_default_priority_is_100(self):
        a, b = self.make(), self.make(100)
        self.drain()
        for j in (a, b):
            self.refill(j)
        self.assertEqual(sorted([self.claim(), self.claim()]), sorted([a, b]))
        self.refill(a)
        self.refill(b)
        self.assertEqual(self.client.post('/lg/manage/job/%s/config' % a, json_body={'priority': 99})[0], 200)
        self.assertEqual(self.claim(), b)
        self.assertEqual(self.claim(), a)

    def test_deleted_job_is_skipped(self):
        jobs = [self.make() for _ in range(3)]
        self.drain()
        for j in jobs:
            self.refill(j)
        first = self.claim()
        self.assertEqual(self.client.delete('/lg/manage/job/%s' % first)[0], 204)
        rest = [self.claim(), self.claim()]
        self.assertEqual(sorted(rest), sorted(j for j in jobs if j != first))
        self.assertIsNone(self.claim())
