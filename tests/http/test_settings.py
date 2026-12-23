"""Job meta, config, data-only writes, opt-in meta/config in delta and job GET, and claim muxing (new surface)."""

from lgserver import ServerCase

ROLES = {'alice': ['reader']}



def plain(meta):
    """A meta or config as read, less the version fields lg adds ($updateID, $last_modified)."""
    return {k: v for k, v in meta.items() if k not in ('$updateID', '$last_modified')}


def changes(answer):
    """The meta change items of a delta answer, less the version fields."""
    return [dict(it[1], meta=plain(it[1]['meta'])) for it in answer[1:] if it[0] == 0]

class Test_Settings(ServerCase):
    def make(self, **extra):
        body = {'config': {'enabled': True}, 'nodes': [{'type': 'a', 'value': '1'}]}
        body.update(extra)
        body['config'] = dict({'enabled': True}, **extra.get('config', {}))
        return self.make_job(body)

    def test_role_holder_cannot_use_data_route_to_change_access(self):
        job = self.make(config={'roles': ROLES})
        c = self.client
        for body in ({'config': {'roles': {'mallory': ['admin']}}}, {'meta': {'x': 1}}, {'adapters': {}},
                     {'config': {'enabled': True}, 'nodes': []}):
            code, _, _ = c.post('/lg/manage/job/%s/data' % job, params={'user': 'alice'}, json_body=body)
            self.assertEqual(code, 400, body)
        code, _, _ = c.post('/lg/manage/job/%s/data' % job, params={'user': 'alice'},
                            json_body={'nodes': [{'type': 'a', 'value': '2'}]})
        self.assertEqual(code, 200)
        code, _, cfg = c.get('/lg/manage/job/%s/config' % job)
        self.assertEqual(cfg['roles'], ROLES)
        code, _, _ = c.post('/lg/manage/job/%s/data' % job, params={'user': 'carol'}, json_body={'nodes': []})
        self.assertEqual(code, 404)

    def test_dollar_names_in_meta_and_config(self):
        job = self.make(config={'roles': ROLES, 'priority': 9})
        c = self.client
        # a top-level '$' name in meta is lg's: one it does not know is refused; deeper down it is data
        code, _, err = c.post('/lg/manage/job/%s/meta' % job, json_body={'$roles': {'mallory': ['admin']}})
        self.assertEqual((code, err['error']), (400, 'RESERVED_KEY'))
        code, _, _ = c.post('/lg/manage/job/%s/meta' % job, json_body={'o': {'$roles': {'mallory': ['admin']}, '$enabled': False}})
        self.assertEqual(code, 200)
        code, _, err = c.post('/lg/manage/job/%s/config' % job, json_body={'$roles': 1, '$priority': 0})
        self.assertEqual((code, err['error']), (400, 'RESERVED_KEY'))
        code, _, _ = c.post('/lg/manage/job/%s/config' % job, json_body={'knob': {'$roles': 1, '$priority': 0}})
        self.assertEqual(code, 200)
        code, _, meta = c.get('/lg/job/%s/meta' % job)
        self.assertEqual(plain(meta), {'o': {'$roles': {'mallory': ['admin']}, '$enabled': False}})
        code, _, cfg = c.get('/lg/manage/job/%s/config' % job)
        self.assertEqual((cfg['roles'], cfg['enabled'], cfg['priority']), (ROLES, True, 9))
        code, _, _ = c.get('/lg/job/%s/meta' % job, params={'user': 'mallory'})
        self.assertEqual(code, 404)
        code, _, _ = c.get('/lg/job/%s/meta' % job, params={'user': 'alice'})
        self.assertEqual(code, 200)

    def test_meta_and_config_do_not_collide(self):
        job = self.make(meta={'enabled': 'm', 'tags': ['a']}, config={'enabled': True, 'knob': {'x': 1}})
        c = self.client
        c.post('/lg/manage/job/%s/meta' % job, json_body={'tags': ['b']})
        code, _, meta = c.get('/lg/job/%s/meta' % job)
        self.assertEqual((code, plain(meta)), (200, {'enabled': 'm', 'tags': ['a', 'b']}))
        c.post('/lg/manage/job/%s/config' % job, json_body={'knob': {'y': 2}, 'priority': 7})
        code, _, cfg = c.get('/lg/manage/job/%s/config' % job)
        self.assertEqual(plain(cfg), {'enabled': True, 'priority': 7, 'paused': False, 'audit': True, 'knob': {'x': 1, 'y': 2}})

    def test_config_validation(self):
        job = self.make()
        for body in ({'enabled': 1}, {'priority': 256}, {'priority': -1}, {'priority': 1.5}, {'roles': {'x': 5}}, []):
            code, _, _ = self.client.post('/lg/manage/job/%s/config' % job, json_body=body)
            self.assertEqual(code, 400, body)
        code, _, cfg = self.client.get('/lg/manage/job/%s/config' % job)
        self.assertEqual(plain(cfg), {'enabled': True, 'priority': 100, 'paused': False, 'audit': True})
        code, _, _ = self.client.post('/lg/manage/job/%s/meta' % job, json_body=[1])
        self.assertEqual(code, 400)

    def test_delta_and_get_carry_meta_never_config(self):
        job = self.make(meta={'title': 't'}, config={'roles': ROLES, 'priority': 3, 'enabled': False})
        c = self.client
        code, _, body = c.get('/lg/job/%s/delta' % job)
        self.assertEqual((body[0]['enabled'], body[0]['priority']), (False, 3))
        self.assertEqual(changes(body), [{'meta': {'title': 't'}, 'remove': []}])   # a first read: the whole meta
        self.assertNotIn('alice', repr(body))                                    # the config is never in a delta
        code, _, dump = c.get('/lg/job/%s' % job)
        self.assertEqual(plain(dump['meta']), {'title': 't'})
        self.assertEqual(dump['meta']['$updateID'], body[1][1]['meta']['$updateID'])
        self.assertNotIn('config', dump)
        for path in ('/lg/job/%s', '/lg/job/%s/delta'):                  # neither can be asked for: the parameters are gone
            for name in ('config', 'meta'):
                self.assertEqual(c.get(path % job, params={name: 1})[0], 400)
        self.assertEqual(c.get('/lg/manage/job/%s/config' % job)[2]['roles'], ROLES)

    def test_delta_sends_the_change_to_meta(self):
        job = self.make(meta={'tags': ['a'], 'o': {'x': 1}})
        c = self.client
        delta = lambda **p: c.get('/lg/job/%s/delta' % job, params=p if 'stop' in p else dict(p, wait=0))[2]   # stop takes no wait
        pos = delta(pos=0)[0]['pos']
        self.assertEqual(c.post('/lg/manage/job/%s/meta' % job, json_body={'tags': ['b'], 'o': {'y': 2}})[0], 200)
        body = delta(pos=pos)
        self.assertEqual(changes(body), [{'meta': {'tags': ['b'], 'o': {'y': 2}}, 'remove': []}])     # only what changed
        now = body[0]['pos']
        self.assertEqual(body[1][1]['meta']['$updateID'], now - 1)              # and the meta's new version
        back = delta(pos=now, stop=pos - 1)                                    # going back takes it away again
        self.assertEqual(changes(back), [{'meta': {}, 'remove': [['tags', 'b'], ['o', 'y']]}])
        self.assertEqual(back[1][1]['meta']['$updateID'], pos - 1)
        self.assertEqual(c.post('/lg/manage/job/%s/config' % job, json_body={'priority': 9})[0], 200)
        self.assertEqual(delta(pos=now)[1:], [])                               # a config change is no meta item

    def test_meta_delete(self):
        job = self.make(meta={'tags': ['a', 'b'], 'o': {'x': 1, 'y': 2}, 'n': 1, 'k': 0})
        c = self.client
        meta = lambda: plain(c.get('/lg/job/%s/meta' % job)[2])
        pos = c.get('/lg/job/%s/delta' % job, params={'wait': 0})[2][0]['pos']
        # names and paths, as on a node; what is not there is left alone; members it does not name are set as usual
        body = {'$delete': ['n', ['tags', 'a'], ['o', 'y'], ['missing'], ['tags', 'zz']], 'k': 1}
        self.assertEqual(c.post('/lg/manage/job/%s/meta' % job, json_body=body)[0], 200)
        self.assertEqual(meta(), {'tags': ['b'], 'o': {'x': 1}, 'k': 1})
        delta = c.get('/lg/job/%s/delta' % job, params={'pos': pos, 'wait': 0})[2]
        self.assertEqual(changes(delta), [{'meta': {'k': 1}, 'remove': [['tags', 'a'], ['o', 'y'], ['n']]}])
        # refused, and nothing written: a member both set and named, a list of the wrong shape
        for bad in ({'k': 2, '$delete': ['k']}, {'k': 2, '$delete': [['k', 'x']]}, {'k': 2, '$delete': 'o'},
                    {'k': 2, '$delete': [5]}, {'k': 2, '$delete': [[]]}, {'k': 2, '$delete': [['o', {'x': 1}]]}):
            self.assertEqual(c.post('/lg/manage/job/%s/meta' % job, json_body=bad)[0], 400, bad)
        self.assertEqual(meta(), {'tags': ['b'], 'o': {'x': 1}, 'k': 1})
        # the full job post takes it too; a $delete deeper down is the caller's data
        body = {'meta': {'$delete': ['o'], 'd': {'$delete': ['x']}}}
        self.assertEqual(c.post('/lg/manage/job/%s' % job, json_body=body)[0], 200)
        self.assertEqual(meta(), {'tags': ['b'], 'k': 1, 'd': {'$delete': ['x']}})

    def test_claim_muxes_requested_keys(self):
        job = self.make(adapters={'FOO': {'query': 'n()'}}, meta={'foo': {'a': 1}, 'other': 2},
                        config={'FOO': {'token': 'x'}, 'roles': ROLES, 'note': 'n'})
        c = self.client
        code, headers, data = c.post('/lg/adapter/FOO?meta=foo&meta=missing&config=FOO&config=roles')
        self.assertEqual(code, 200)
        self.assertEqual(headers['location'], '/lg/adapter/FOO/%s/%s' % (job, data[0]['task']))
        self.assertEqual(plain(data[0]['meta']), {'foo': {'a': 1}})
        self.assertEqual(plain(data[0]['config']), {'FOO': {'token': 'x'}})
        code, _, data = c.post('/lg/adapter/FOO')
        self.assertIn(code, (200, 204))
        if code == 200:
            self.assertNotIn('meta', data[0])
            self.assertNotIn('config', data[0])

    def test_old_paths_are_gone(self):
        job = self.make()
        for path in ('/lg/delta/%s', '/lg/config/%s', '/lg/task/%s'):
            self.assertEqual(self.client.get(path % job)[0], 404, path)
