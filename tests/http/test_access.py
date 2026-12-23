"""Access controls (new surface). Jobs hold `config.roles`; requests carry `user` and repeated `role` params.
A mismatch is a 404 (existence is not leaked); a request with no user is unscoped (trusted middleware)."""
import unittest
import uuid

from lgserver import ServerCase

ROLES = {'alice': 'reader writer', 'bob': {'reader': True, 'writer': False}}


class Test_Access(ServerCase):
    def setUp(self):
        super().setUp()
        self.job = self.make_job({
            'config': {'roles': ROLES, 'enabled': True}, 'nodes': [{'type': 'a', 'value': '1'}]})

    def status_for(self, path, **params):
        return self.client.get(path % self.job, params=params)[0]

    def test_unscoped_request_is_trusted(self):
        self.assertEqual(self.status_for('/lg/job/%s'), 200)

    def test_user_membership(self):
        self.assertEqual(self.status_for('/lg/job/%s', user='alice'), 200)
        self.assertEqual(self.status_for('/lg/job/%s', user='bob'), 200)
        self.assertEqual(self.status_for('/lg/job/%s', user='carol'), 404)

    def test_role_requires_any_requested_role(self):
        self.assertEqual(self.status_for('/lg/job/%s', user='bob', role='reader'), 200)
        self.assertEqual(self.status_for('/lg/job/%s', user='bob', role='writer'), 404)   # false => not held
        self.assertEqual(self.status_for('/lg/job/%s', user='alice', role='admin'), 404)
        # repeated role params: any one match is enough
        code, _, _ = self.client.get('/lg/job/%s?user=alice&role=admin&role=writer' % self.job)
        self.assertEqual(code, 200)

    def test_an_empty_or_repeated_user_is_a_bad_request(self):
        for q, text in (('user=', 'empty user'), ('user=alice&user=bob', "'user' given more than once")):
            code, _, err = self.client.get('/lg/job/%s?' % self.job + q)
            self.assertEqual(code, 400, q)
            self.assertIn(text, err['message'])

    def test_forbidden_looks_like_unknown(self):
        c = self.client
        code1, _, body1 = c.get('/lg/job/%s' % self.job, params={'user': 'carol'})
        code2, _, body2 = c.get('/lg/job/%s' % uuid.uuid4(), params={'user': 'carol'})
        self.assertEqual((code1, code2), (404, 404))
        self.assertEqual(body1, body2)

    def test_enforced_on_every_job_route(self):
        for path in ('/lg/job/%s', '/lg/job/%s/status', '/lg/job/%s/delta', '/lg/job/%s/tasks', '/lg/job/%s/audit', '/lg/job/%s/claims', '/lg/job/%s/writes', '/lg/job/%s/adapters'):
            self.assertEqual(self.status_for(path, user='carol'), 404, path)
            self.assertEqual(self.status_for(path, user='alice'), 200, path)

    def test_enforced_on_provenance(self):
        url = '/lg/job/%s/provenance' % self.job
        node = self.client.get('/lg/job/%s' % self.job)[2]['nodes'][0]['$ID']
        self.assertEqual(self.client.get(url, params={'user': 'carol', 'record': node, 'path': '["a"]'})[0], 404)
        self.assertEqual(self.client.get(url, params={'user': 'alice', 'record': node, 'path': '["a"]'})[0], 200)

    def test_denied_write_changes_nothing(self):
        c = self.client
        code, _, _ = c.post('/lg/manage/job/%s' % self.job, params={'user': 'carol'},
                            json_body={'nodes': [{'type': 'a', 'value': 'evil'}]})
        self.assertEqual(code, 404)
        code, _, _ = c.delete('/lg/manage/job/%s' % self.job, params={'user': 'carol'})
        self.assertEqual(code, 404)
        code, _, body = c.get('/lg/job/%s' % self.job)
        self.assertEqual([n['value'] for n in body['nodes']], ['1'])

    def test_listing_scoped_by_user_and_role(self):
        c = self.client

        def ids(**params):
            code, _, listing = c.get('/lg/job', params=params)
            self.assertEqual(code, 200)
            return [j if isinstance(j, str) else j.get('job') for j in listing]

        self.assertIn(self.job, ids(user='alice'))
        self.assertNotIn(self.job, ids(user='carol'))
        self.assertIn(self.job, ids(user='bob', role='reader'))
        self.assertNotIn(self.job, ids(user='bob', role='writer'))

    def test_enabled_filter(self):
        c = self.client
        off = self.make_job({'config': {'enabled': False}})
        code, _, listing = c.get('/lg/job', params={'enabled': 1})
        found = [j if isinstance(j, str) else j.get('job') for j in listing]
        self.assertIn(self.job, found)
        self.assertNotIn(off, found)


class Test_ConfigDelete(ServerCase):
    """A config $delete list takes roles away and removes settings; access is checked when a request opens the job, so the next
    open fails. The config's own $updateID makes a write conditional."""

    def setUp(self):
        super().setUp()
        self.job = self.make_job({
            'config': {'roles': {'alice': ['reader', 'writer'], 'bob': ['reader'], 'carol': ['reader']}, 'knob': {'x': 1, 'y': 2}},
            'nodes': [{'type': 'a', 'value': '1'}]})

    def get_as(self, user, **params):
        return self.client.get('/lg/job/%s' % self.job, params=dict(params, user=user))[0]

    def delete(self, *paths):
        return self.client.post('/lg/manage/job/%s/config' % self.job, json_body={'$delete': list(paths)})[0]

    def config(self):
        return self.client.get('/lg/manage/job/%s/config' % self.job)[2]

    def test_one_role_keeps_the_rest(self):
        self.assertEqual(self.delete(['roles', 'alice', 'writer']), 200)
        self.assertEqual(self.get_as('alice', role='writer'), 404)
        self.assertEqual(self.get_as('alice', role='reader'), 200)
        self.assertEqual(self.get_as('alice'), 200)

    def test_all_of_a_user(self):
        self.assertEqual(self.delete(['roles', 'alice']), 200)
        self.assertEqual(self.get_as('alice'), 404)
        self.assertEqual(self.get_as('bob'), 200)
        code, _, listing = self.client.get('/lg/job', params={'user': 'alice'})
        self.assertEqual(code, 200)
        self.assertNotIn(self.job, [j if isinstance(j, str) else j.get('job') for j in listing])

    def test_everyone(self):
        self.assertEqual(self.delete('roles'), 200)
        for user in ('alice', 'bob', 'carol'):
            self.assertEqual(self.get_as(user), 404, user)
        self.assertEqual(self.config()['roles'], {})                          # an emptied container stays

    def test_last_role_removed_drops_the_user(self):
        self.assertEqual(self.delete(['roles', 'bob', 'reader']), 200)
        self.assertEqual(self.get_as('bob'), 404)
        self.assertEqual(self.get_as('carol'), 200)

    def test_idempotent_and_absent_names_skipped(self):
        for _ in range(2):
            self.assertEqual(self.delete(['roles', 'bob'], ['roles', 'nobody', 'x'], ['roles', 'alice', 'admin'], ['nothing']), 200)
        self.assertEqual(self.get_as('bob'), 404)
        self.assertEqual(self.get_as('alice'), 200)

    def test_via_job_post_body(self):
        code, _, _ = self.client.post('/lg/manage/job/%s' % self.job, json_body={'config': {'$delete': [['roles', 'carol']]}})
        self.assertEqual(code, 200)
        self.assertEqual(self.get_as('carol'), 404)

    def test_grant_and_delete_of_one_member_is_refused(self):
        code, _, _ = self.client.post('/lg/manage/job/%s/config' % self.job, json_body={
            'roles': {'dave': ['reader']}, '$delete': [['roles', 'bob']]})
        self.assertEqual(code, 400)
        self.assertEqual((self.get_as('dave'), self.get_as('bob')), (404, 200))      # nothing written

    def test_regrant_after_delete(self):
        self.delete(['roles', 'bob'])
        code, _, _ = self.client.post('/lg/manage/job/%s/config' % self.job, json_body={'roles': {'bob': ['reader']}})
        self.assertEqual(code, 200)
        self.assertEqual(self.get_as('bob'), 200)

    def test_settings(self):
        self.assertEqual(self.delete(['knob', 'x']), 200)
        self.assertEqual(self.config()['knob'], {'y': 2})
        self.assertEqual(self.delete('knob'), 200)
        self.assertNotIn('knob', self.config())

    def test_switches_cannot_be_deleted(self):
        for name in ('enabled', 'priority', 'paused'):
            self.assertEqual(self.delete(name), 400, name)

    def test_bad_shapes_rejected_and_change_nothing(self):
        for body in ('roles', {'alice': None}, 1):
            code, _, _ = self.client.post('/lg/manage/job/%s/config' % self.job, json_body={'$delete': body})
            self.assertEqual(code, 400, body)
        for entry in (1, [], [{'x': 1}], ['roles', ['alice']]):
            self.assertEqual(self.delete(entry), 400, entry)
        self.assertEqual(self.get_as('alice', role='writer'), 200)

    def test_dollar_names_are_lgs(self):
        code, _, err = self.client.post('/lg/manage/job/%s/config' % self.job, json_body={'$priority': 0})
        self.assertEqual((code, err['error']), (400, 'RESERVED_KEY'))
        self.assertEqual(self.client.post('/lg/manage/job/%s/config' % self.job, json_body={'knob': {'$z': 3}})[0], 200)
        self.assertEqual(self.config()['knob'], {'x': 1, 'y': 2, '$z': 3})

    def test_update_id(self):
        cfg = self.config()
        u = cfg['$updateID']
        self.assertTrue(u and cfg['$last_modified'])
        self.assertEqual(self.client.post('/lg/manage/job/%s/meta' % self.job, json_body={'m': 1})[0], 200)
        self.assertEqual(self.config()['$updateID'], u)                      # a meta write does not move it
        cfg['priority'] = 7                                                   # read, modify, post back whole
        code, _, data = self.client.post('/lg/manage/job/%s/config' % self.job, json_body=cfg)
        self.assertEqual(code, 200, data)
        self.assertGreater(self.config()['$updateID'], u)
        code, _, _ = self.client.post('/lg/manage/job/%s/config' % self.job, json_body={'$updateID': u, 'priority': 8})
        self.assertEqual(code, 409)
        self.assertEqual(self.config()['priority'], 7)
        self.assertEqual(self.client.post('/lg/job/%s/paused' % self.job, json_body={'paused': True})[0], 200)
        self.assertGreater(self.config()['$updateID'], u)                     # the user's pause is part of the config

    def test_unknown_job_is_404(self):
        code, _, _ = self.client.post('/lg/manage/job/%s/config' % uuid.uuid4(), json_body={'$delete': [['roles', 'bob']]})
        self.assertEqual(code, 404)


if __name__ == '__main__':
    unittest.main()
