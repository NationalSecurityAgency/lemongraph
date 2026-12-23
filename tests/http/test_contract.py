"""Contract checks that need several requests. Per-response checks live in contract.py and run on every request the
client makes (new surface only). Needs jsonschema: pip install -r tests/requirements.txt"""

import contract  # noqa: F401  (fails loudly with a pip hint when jsonschema is missing)
from lgclient import checkpoints
from lgserver import ServerCase


class Test_Contract(ServerCase):
    def test_a_stream_ends_where_the_delta_feed_stands(self):
        c = self.client
        job = self.make_job(nodes=[{'type': 'h', 'value': v} for v in 'abcde'])
        self.assertEqual(c.post('/lg/manage/job/%s' % job, json_body={'nodes': [{'type': 'h', 'value': 'f'}]})[0], 200)
        code, h, got = c.get(self.job_url(job, 'query'), params={'query': 'n()', 'start': 0})
        self.assertEqual(code, 200)
        # checkpoints rise to the header's pos (contract.py checks that on every answer); two txns end at 3, where the
        # delta feed stands too
        self.assertEqual((checkpoints(got), int(h['x-lg-pos'])), ([2, 3], 3))
        self.assertEqual(c.get(self.job_url(job, 'delta'), params={'pos': 0})[2][0]['pos'], 3)

    def test_every_operation_declares_a_success_response(self):
        spec = contract.contract().spec
        for path, ops in spec['paths'].items():
            for method, op in ops.items():
                if isinstance(op, dict) and 'responses' in op:
                    self.assertTrue(any(k.startswith('2') for k in op['responses']), (method, path))
