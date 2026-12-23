"""Offline tests for advisory reporting; no network and no modifications."""
from pathlib import Path
import sys
import unittest
from unittest.mock import patch
import urllib.error

TOOLS = Path(__file__).resolve().parents[2] / 'tools'
sys.path.insert(0, str(TOOLS))
import deps_audit as audit
from deps_update import PINS, pin_row


class TestDepsAudit(unittest.TestCase):
    def setUp(self):
        self.pins = PINS.read_text()

    def test_strict_npm_ranges_only(self):
        self.assertFalse(audit.numeric_range('5.36.0', '<= 4.1.2'))
        self.assertTrue(audit.numeric_range('4.1.2', '>= 4.0.0, <= 4.1.2'))
        self.assertIsNone(audit.numeric_range('5.36.0', '^4.0.0'))
        self.assertIsNone(audit.numeric_range('5.36.0-rc.1', '>= 5.0.0'))

    def test_historical_swagger_advisory_does_not_block_current_pin(self):
        pins = pin_row('swagger-ui', self.pins, 'version `5.36.0`')
        old = {'ghsa_id': 'GHSA-old', 'state': 'published', 'html_url': 'https://example.invalid/old',
               'summary': 'Old Swagger issue', 'vulnerabilities': [
                   {'package': {'ecosystem': 'npm', 'name': 'swagger-ui-dist'},
                    'vulnerable_version_range': '<= 4.1.2'}]}
        lines = []
        with patch.object(audit, 'osv_query', return_value=[]), patch.object(audit, 'github_advisories', return_value=[old]):
            self.assertEqual(audit.audit_one('swagger-ui', pins, lines.append), 0)
        self.assertIn('OLDER RANGE GHSA-old', '\n'.join(lines))

    def test_known_match_stays_failure_even_if_second_source_fails(self):
        lines = []
        with patch.object(audit, 'osv_query', return_value=[{'id': 'GHSA-affected'}]), \
                patch.object(audit, 'github_advisories', side_effect=urllib.error.URLError('offline')):
            self.assertEqual(audit.audit_one('miniz', self.pins, lines.append), 1)
        self.assertIn('MATCH GHSA-affected', '\n'.join(lines))
        self.assertIn('UNAVAILABLE', '\n'.join(lines))

    def test_source_failure_never_looks_clean(self):
        lines = []
        with patch.object(audit, 'osv_query', side_effect=urllib.error.URLError('offline')), \
                patch.object(audit, 'github_advisories', return_value=[]):
            self.assertEqual(audit.audit_one('jsb', self.pins, lines.append), 2)
        self.assertIn('OSV UNAVAILABLE', '\n'.join(lines))

    def test_ambiguous_package_or_range_requires_review(self):
        advisory = {'ghsa_id': 'GHSA-unclear', 'state': 'published', 'vulnerabilities': [
            {'package': {'ecosystem': 'npm', 'name': 'swagger-ui'}, 'vulnerable_version_range': '< 5.0.0'}]}
        lines = []
        with patch.object(audit, 'osv_query', return_value=[]), \
                patch.object(audit, 'github_advisories', return_value=[advisory]):
            self.assertEqual(audit.audit_one('swagger-ui', self.pins, lines.append), 2)
        self.assertIn('REVIEW GHSA-unclear', '\n'.join(lines))

    def test_osv_follows_pages_and_rejects_bad_tokens(self):
        pages = [({'vulns': [{'id': 'A'}], 'next_page_token': 'next'}, ''),
                 ({'vulns': [{'id': 'B'}]}, '')]
        with patch.object(audit, 'request_json', side_effect=pages) as fetch:
            self.assertEqual([v['id'] for v in audit.osv_query('swagger-ui', '5.36.0')], ['A', 'B'])
            self.assertEqual(fetch.call_args_list[1].args[1]['page_token'], 'next')
        with patch.object(audit, 'request_json', return_value=({'next_page_token': 'same'}, '')):
            with self.assertRaisesRegex(audit.AuditError, 'pagination'):
                audit.osv_query('jsb', 'a' * 40)

    def test_github_rejects_external_pagination(self):
        with patch.object(audit, 'request_json', return_value=([], '<https://example.invalid/>; rel="next"')):
            with self.assertRaisesRegex(audit.AuditError, 'pagination'):
                audit.github_advisories('nwpierce/jsb')


if __name__ == '__main__':
    unittest.main()
