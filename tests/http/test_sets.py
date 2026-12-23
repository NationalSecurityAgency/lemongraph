"""Property values: arrays hold scalars only (400 otherwise, nothing written); a repeated object key keeps the last value."""
import json
import unittest

from lgserver import ServerCase

MSG = 'arrays may hold only scalars'



def plain(meta):
    """A meta as read, less the version fields lg adds ($updateID, $last_modified)."""
    return {k: v for k, v in meta.items() if k not in ('$updateID', '$last_modified')}

class Test_Sets(ServerCase):
    def make(self):
        return self.make_job({'config': {'enabled': True}, 'meta': {'tags': ['b']},
                              'nodes': [{'type': 'a', 'value': '1', 'k': ['x']}]})

    def dump(self, job):
        code, _, d = self.client.get('/lg/job/%s' % job)
        self.assertEqual(code, 200)
        return d

    def bad(self, url, body, path):
        code, _, err = self.client.post(url, json_body=body)
        self.assertEqual(code, 400, body)
        self.assertEqual(err['error'], 'BAD_ARG')
        self.assertEqual(err['message'], '%s: %s' % (MSG, path))

    def test_refused_on_every_write_route(self):
        job = self.make()
        before = self.dump(job)
        c = '/lg/manage/job/%s' % job          # the middleware-only writes; /data is the client's
        self.bad(c, {'nodes': [{'type': 'n', 'value': 'new', 'tags': ['a', {'b': 1}]}]}, 'tags[1]')
        self.bad(c, {'nodes': [{'type': 'a', 'value': '1', 'o': {'deep': [[1]]}}]}, 'o.deep[0]')
        self.bad(c, {'edges': [{'type': 'e', '$src': {'type': 'a', 'value': '1'}, '$tgt': {'type': 'a', 'value': '2'}, 'w': [{}]}]}, 'w[0]')
        self.bad('/lg/manage/job/%s/data' % job, {'nodes': [{'type': 'n', 'value': 'new', 'k': [[]]}]}, 'k[0]')
        self.bad(c + '/meta', {'tags': ['a', {'x': 1}]}, 'meta.tags[1]')
        self.bad(c + '/config', {'adapter': {'list': [[1]]}}, 'config.adapter.list[0]')
        self.assertEqual(self.dump(job), before)
        code, _, err = self.client.post('/lg/manage/job', json_body={'nodes': [{'type': 'n', 'value': 'v', 'k': [{'a': 1}]}]})
        self.assertEqual((code, err['error']), (400, 'BAD_ARG'))
        self.assertEqual(err['message'], '%s: k[0]' % MSG)

    def test_scalar_sets_still_merge(self):
        job = self.make()
        code, _, _ = self.client.post('/lg/manage/job/%s/meta' % job, json_body={'tags': ['a', 'b', 'a'], 'n': {'x': [3, 1]}})
        self.assertEqual(code, 200)
        code, _, meta = self.client.get('/lg/job/%s/meta' % job)
        meta = plain(meta)
        self.assertEqual(meta, {'tags': ['a', 'b'], 'n': {'x': [1, 3]}})
        code, _, _ = self.client.post('/lg/manage/job/%s/meta' % job, json_body={'n': {'x': [2, 3]}})
        code, _, meta = self.client.get('/lg/job/%s/meta' % job)
        meta = plain(meta)
        self.assertEqual(meta['n'], {'x': [1, 2, 3]})
        code, _, _ = self.client.post('/lg/manage/job/%s/meta' % job, json_body={'tags': {'now': 'an object'}})
        code, _, meta = self.client.get('/lg/job/%s/meta' % job)
        meta = plain(meta)
        self.assertEqual(meta['tags'], {'now': 'an object'})

    def test_repeated_keys_last_wins(self):
        job = self.make()
        raw = '{"title":"a","title":"b","k":{"x":1,"x":2},"s":["p"],"s":["q"]}'
        code, _, _ = self.client.post('/lg/manage/job/%s/meta' % job, body=raw, headers={'Content-Type': 'application/json'})
        self.assertEqual(code, 200)
        code, _, meta = self.client.get('/lg/job/%s/meta' % job)
        meta = plain(meta)
        self.assertEqual(meta, {'tags': ['b'], 'title': 'b', 'k': {'x': 2}, 's': ['q']})
        raw = '{"nodes":[{"type":"a","value":"1","k":["y"],"o":{"p":1},"k":["z"],"o":{"q":2}}]}'
        code, _, _ = self.client.post('/lg/manage/job/%s' % job, body=raw, headers={'Content-Type': 'application/json'})
        self.assertEqual(code, 200)
        nodes = [n for n in json.loads(json.dumps(self.dump(job)))['nodes'] if n['value'] == '1']
        self.assertEqual((nodes[0]['k'], nodes[0]['o']), (['x', 'z'], {'q': 2}))


if __name__ == '__main__':
    unittest.main()
