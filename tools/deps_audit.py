#!/usr/bin/env python3
"""Collect advisory evidence for pinned vendored dependencies; never claim an audit is complete."""
import argparse
from datetime import datetime, timezone
import json
import re
import sys
import urllib.error
import urllib.request

from deps_update import PINS, UpdateError, pin, row

REPOS = {
    'jsb': 'nwpierce/jsb',
    'lmdb': 'LMDB/lmdb',
    'xxhash': 'Cyan4973/xxHash',
    'miniz': 'richgel999/miniz',
    'monocypher': 'LoupVaillant/Monocypher',
    'swagger-ui': 'swagger-api/swagger-ui',
}
MAX_REPLY = 16 << 20


class AuditError(Exception):
    pass


def request_json(url, body=None):
    headers = {'User-Agent': 'lg-deps-audit', 'Accept': 'application/json'}
    if body is not None:
        headers['Content-Type'] = 'application/json'
        body = json.dumps(body).encode()
    req = urllib.request.Request(url, data=body, headers=headers)
    with urllib.request.urlopen(req, timeout=20) as response:
        raw = response.read(MAX_REPLY + 1)
        links = response.headers.get('Link', '')
    if len(raw) > MAX_REPLY:
        raise AuditError('advisory response too large: ' + url)
    return json.loads(raw), links


def osv_query(dep, identifier):
    # OSV accepts npm versions and Git commit hashes, but its Git-index coverage is incomplete.
    body = ({'package': {'name': 'swagger-ui-dist', 'ecosystem': 'npm'}, 'version': identifier}
            if dep == 'swagger-ui' else {'commit': identifier})
    results = []
    seen = set()
    for _ in range(10):
        data, _ = request_json('https://api.osv.dev/v1/query', body)
        if not isinstance(data, dict) or not isinstance(data.get('vulns', []), list):
            raise AuditError('malformed OSV response')
        results.extend(data.get('vulns', []))
        token = data.get('next_page_token')
        if not token:
            return results
        if not isinstance(token, str) or token in seen:
            raise AuditError('invalid OSV pagination token')
        seen.add(token)
        body['page_token'] = token
    raise AuditError('OSV results exceed ten pages; review manually')


def github_advisories(repo):
    base = 'https://api.github.com/repos/%s/security-advisories' % repo
    url = base + '?per_page=100'
    results = []
    seen = set()
    while url and len(seen) < 10:
        if url in seen or not (url == base or url.startswith(base + '?')):
            raise AuditError('invalid GitHub advisory pagination URL')
        seen.add(url)
        data, links = request_json(url)
        if not isinstance(data, list):
            raise AuditError('malformed GitHub advisory response')
        results.extend(data)
        match = re.search(r'<([^>]+)>;\s*rel="next"', links)
        url = match.group(1) if match else None
    if url:
        raise AuditError('GitHub advisories exceed ten pages; review manually')
    if any(not isinstance(a, dict) for a in results):
        raise AuditError('malformed GitHub advisory')
    return [a for a in results if a.get('state') == 'published' and not a.get('withdrawn_at')]


def numeric_range(version, expression):
    """True/False for simple numeric npm ranges; None rather than guess on other syntax."""
    if not re.fullmatch(r'\d+\.\d+\.\d+', version or ''):
        return None
    clauses = expression.split(',') if isinstance(expression, str) else []
    if not clauses:
        return None
    target = tuple(map(int, version.split('.')))
    checks = {'<': lambda a, b: a < b, '<=': lambda a, b: a <= b,
              '>': lambda a, b: a > b, '>=': lambda a, b: a >= b, '=': lambda a, b: a == b}
    matched = []
    for clause in clauses:
        m = re.fullmatch(r'\s*(<=|>=|<|>|=)\s*(\d+\.\d+\.\d+)\s*', clause)
        if not m:
            return None
        matched.append(checks[m.group(1)](target, tuple(map(int, m.group(2).split('.')))))
    return all(matched)


def github_applicability(dep, version, advisory):
    # A repository advisory is not necessarily an advisory about the files we vendor.
    # OSV does the pinned-version match. This narrower check avoids flagging old
    # swagger-ui-dist ranges as unknown, but never guesses about other packages.
    if dep != 'swagger-ui':
        return None
    entries = [v for v in advisory.get('vulnerabilities', [])
               if isinstance(v, dict) and isinstance(v.get('package'), dict)
               and v['package'].get('ecosystem') == 'npm'
               and v['package'].get('name') == 'swagger-ui-dist']
    if not entries:
        return None
    results = [numeric_range(version, v.get('vulnerable_version_range')) for v in entries]
    if any(x is True for x in results):
        return True
    return None if any(x is None for x in results) else False


def identifier(dep, text):
    if dep == 'miniz':
        m = re.search(r'commit `([0-9a-f]{40})`', row(dep, text)[2][3])
        if not m:
            raise AuditError('miniz tag has no pinned commit')
        return m.group(1)
    return pin(dep, text)


def audit_one(dep, text, emit=print):
    current = pin(dep, text)
    extra = ' (commit %s)' % identifier(dep, text) if dep == 'miniz' else ''
    emit('%s  %s%s  %s' % (dep, current, extra, REPOS[dep]))
    incomplete = False
    matched = False
    try:
        vulns = osv_query(dep, identifier(dep, text))
        kind = 'npm version' if dep == 'swagger-ui' else 'Git commit (coverage unknown)'
        emit('  OSV %s: %d pin match(es)' % (kind, len(vulns)))
        for v in vulns:
            if not isinstance(v, dict) or not v.get('id'):
                raise AuditError('malformed OSV advisory')
            matched = True
            emit('    MATCH %s %s' % (v['id'], 'https://osv.dev/vulnerability/' + v['id']))
    except (AuditError, OSError, ValueError, urllib.error.URLError, KeyError, TypeError, AttributeError) as e:
        emit('  OSV UNAVAILABLE: %s' % e)
        incomplete = True
    try:
        advisories = github_advisories(REPOS[dep])
        emit('  GitHub: %d published repo advisory/advisories https://github.com/%s/security/advisories' % (len(advisories), REPOS[dep]))
        for a in advisories:
            if not isinstance(a, dict) or not a.get('ghsa_id'):
                raise AuditError('malformed GitHub advisory')
            applies = github_applicability(dep, current, a)
            label = 'MATCH' if applies is True else 'OLDER RANGE' if applies is False else 'REVIEW'
            if applies is True:
                matched = True
            if applies is None:
                incomplete = True
            emit('    %s %s %s %s' % (label, a['ghsa_id'], a.get('html_url', ''), a.get('summary', '').replace('\n', ' ')[:150]))
    except (AuditError, OSError, ValueError, urllib.error.URLError, KeyError, TypeError, AttributeError) as e:
        emit('  GitHub UNAVAILABLE: %s' % e)
        incomplete = True
    return 1 if matched else 2 if incomplete else 0


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--dep', choices=REPOS, help='check one dependency (default: all six)')
    a = ap.parse_args()
    try:
        text = PINS.read_text()
        when = datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')
        print('Advisory lookup %s (not a security clearance)' % when)
        deps = (a.dep,) if a.dep else REPOS
        results = [audit_one(dep, text) for dep in deps]
    except (AuditError, UpdateError, OSError, ValueError, KeyError) as e:
        print('deps-audit: %s' % e, file=sys.stderr)
        return 2
    code = 1 if 1 in results else 2 if 2 in results else 0
    label = ('known affected pin; investigate before release' if code == 1 else
             'source unavailable or advisory needs review' if code == 2 else
             'no known pin match in queried sources')
    print('Result: %s (exit %d)' % (label, code))
    print('Manual review still required: coverage of vendored C and bundled JavaScript is incomplete.')
    return code


if __name__ == '__main__':
    sys.exit(main())
