"""Input rules for records: lg's own `$` names (identity input, client-settable, ignored, refused)."""
import unittest

from lgserver import ServerCase


class Test_Input(ServerCase):
    def setUp(self):
        super().setUp()
        job = self.make_job({
            'nodes': [{'type': 't', 'value': 'a'}, {'type': 't', 'value': 'b'}],
            'edges': [{'type': 'e', '$src': {'type': 't', 'value': 'a'}, '$tgt': {'type': 't', 'value': 'b'}}]})
        self.url = self.job_url(job)
        self.graph = self.client.get(self.url)[2]
        self.a, self.b = self.graph['nodes']
        self.e = self.graph['edges'][0]

    def post(self, body):
        return self.client.post(self.manage_url(self.url.rsplit('/', 1)[1]), json_body=body)

    def current(self):
        g = self.client.get(self.url)[2]
        return {n['value']: n for n in g['nodes']}, g['edges'][0]

    def refused(self, body, name='BAD_ARG', what=None):
        code, _, err = self.post(body)
        self.assertEqual((code, err['error']), (400, name), body)
        if what:
            self.assertIn(what, err['message'])

    def test_id_alone_addresses_the_entity(self):
        self.assertEqual(self.post({'nodes': [{'$ID': self.a['$ID'], 'note': 'x'}]})[0], 200)
        self.assertEqual(self.current()[0]['a']['note'], 'x')
        self.assertEqual(self.post({'edges': [{'$ID': self.e['$ID'], 'w': 2}]})[0], 200)
        self.assertEqual(self.current()[1]['w'], 2)

    def test_id_with_its_key_must_agree(self):
        self.assertEqual(self.post({'nodes': [{'$ID': self.a['$ID'], 'type': 't', 'value': 'a', 'n': 1}]})[0], 200)
        self.assertEqual(self.post({'edges': [{'$ID': self.e['$ID'], 'type': 'e', 'n': 1}]})[0], 200)
        self.refused({'nodes': [{'$ID': self.a['$ID'], 'type': 't', 'value': 'b', 'n': 2}]}, what='does not match')
        self.refused({'nodes': [{'$ID': self.a['$ID'], 'type': 't', 'n': 2}]}, what='incomplete')
        self.refused({'edges': [{'$ID': self.e['$ID'], 'type': 'other'}]}, what='does not match')
        self.assertEqual(self.current()[0]['a']['n'], 1)

    def test_unknown_id_is_an_error(self):
        self.refused({'nodes': [{'$ID': 99999, 'k': 1}]}, what='no such node')
        self.refused({'edges': [{'$ID': 99999, 'k': 1}]}, what='no such edge')
        self.refused({'nodes': [{'$ID': self.e['$ID'], 'k': 1}]}, what='no such node')
        self.refused({'edges': [{'$ID': self.a['$ID'], 'k': 1}]}, what='no such edge')

    def test_partial_key_without_id_is_an_error(self):
        self.refused({'nodes': [{'type': 't', 'k': 1}]})

    def test_lazy_and_generated_names_are_ignored(self):
        rec = dict(self.a, **{'$edge_count': 5, '$neighbors': {}, '$inboundIDs': [1]})
        self.assertEqual(self.post({'nodes': [rec]})[0], 200)
        edge = dict(self.e, **{'$last_modified': 'x'})
        self.assertEqual(self.post({'edges': [edge]})[0], 200)
        n, e = self.current()
        self.assertNotIn('$edge_count', n['a'])
        self.assertNotEqual(e['$last_modified'], 'x')

    def test_other_dollar_names_are_refused(self):
        self.refused({'nodes': [{'type': 't', 'value': 'a', '$secret': 1}]}, 'RESERVED_KEY')
        self.refused({'edges': [{'$ID': self.e['$ID'], '$secret': 1}]}, 'RESERVED_KEY')

    def test_depth_and_cost_are_non_negative_numbers(self):
        self.assertEqual(self.post({'nodes': [{'type': 't', 'value': 'a', '$depth': 4}]})[0], 200)
        self.assertEqual(self.post({'edges': [{'$ID': self.e['$ID'], '$cost': 0.5}]})[0], 200)
        n, e = self.current()
        self.assertEqual((n['a']['$depth'], e['$cost']), (4, 0.5))
        for bad in (-1, '3', None, True, [1], {'x': 1}):
            self.refused({'nodes': [{'type': 't', 'value': 'a', '$depth': bad}]}, what='$depth must be')
            self.refused({'edges': [{'$ID': self.e['$ID'], '$cost': bad}]}, what='$cost must be')

    def test_depth_is_for_nodes_and_cost_for_edges(self):
        self.refused({'nodes': [{'type': 't', 'value': 'a', '$cost': 1}]}, what='$cost belongs on edges')
        self.refused({'edges': [{'$ID': self.e['$ID'], '$depth': 1}]}, what='$depth belongs on nodes')

    def test_depth_cost_relaxation(self):
        # a --e--> b; an edge without a cost carries nothing
        self.assertEqual(self.post({'nodes': [{'type': 't', 'value': 'a', '$depth': 0}]})[0], 200)
        self.assertNotIn('$depth', self.current()[0]['b'])
        # a cost relaxes the far end; later a higher cost or depth never raises it back
        self.assertEqual(self.post({'edges': [{'$ID': self.e['$ID'], '$cost': 2}]})[0], 200)
        self.assertEqual(self.current()[0]['b']['$depth'], 2)
        self.assertEqual(self.post({'edges': [{'$ID': self.e['$ID'], '$cost': 7}]})[0], 200)
        self.assertEqual(self.current()[0]['b']['$depth'], 2)
        # a client may overwrite a depth directly; the neighbors only ever go down
        self.assertEqual(self.post({'nodes': [{'type': 't', 'value': 'b', '$depth': 9}]})[0], 200)
        self.assertEqual(self.current()[0]['b']['$depth'], 9)
        self.assertEqual(self.post({'edges': [{'$ID': self.e['$ID'], '$cost': 1}]})[0], 200)
        self.assertEqual(self.current()[0]['a']['$depth'], 0)
        self.assertEqual(self.current()[0]['b']['$depth'], 1)


if __name__ == '__main__':
    unittest.main()
