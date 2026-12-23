"""Response contract checks: every response seen by the test client is validated against docs/openapi.json.

Rules, per response:
  - the request path must match a spec path (paths outside the spec, such as removed routes, are skipped; OPTIONS is skipped)
  - a success status (< 400) must be listed explicitly for that operation; an error status uses its listed response or `default`
  - the body must match the response schema (JSON content type, no body where none is documented, always none for HEAD/204)
  - documented response headers must validate (and be present when marked required); an X-LG-*, Location or Retry-After
    header the spec does not list for that response is a mismatch

LG_TEST_CONTRACT   unset/1: raise on a mismatch (default); 0: off; collect: log mismatches to LG_TEST_CONTRACT_LOG (default: lg_contract.<pid>.log in the temp dir) and go on
LG_TEST_CONTRACT_SAMPLES  file that receives one JSON line per response (operation, status, body) for schema writing
"""
import gzip
import json
import os
import re
import tempfile
import zlib

try:
    import jsonschema
except ImportError as e:  # never skip silently: the contract is part of what this suite tests
    raise ImportError("the HTTP contract tests need jsonschema: pip install -r tests/requirements.txt") from e

SPEC_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', '..', 'docs', 'openapi.json')
MODE = os.environ.get('LG_TEST_CONTRACT', '1')
LOG = os.environ.get('LG_TEST_CONTRACT_LOG', os.path.join(tempfile.gettempdir(), 'lg_contract.%d.log' % os.getpid()))
SAMPLES = os.environ.get('LG_TEST_CONTRACT_SAMPLES')
METHODS = ('get', 'post', 'put', 'delete', 'head')
WATCHED = ('location', 'retry-after', 'cache-control')


def spec_version(schema):
    """The one header version docs/openapi.json documents for a document schema (DumpHeader, ExportHeader)."""
    with open(SPEC_PATH) as fh:
        (v,) = json.load(fh)['components']['schemas'][schema]['properties']['version']['enum']
    return v


class ContractError(AssertionError):
    pass


class Contract:
    def __init__(self, path=SPEC_PATH):
        with open(path) as fh:
            self.spec = json.load(fh)
        self.components = self.spec['components']
        self.paths = []
        for tmpl, ops in self.spec['paths'].items():
            rx = re.compile('^' + re.sub(r'\\\{[^/]+?\\\}', '[^/]+', re.escape(tmpl)) + '$')
            self.paths.append((rx, tmpl, ops))
        self.seen = set()

    def ref(self, obj):
        while isinstance(obj, dict) and '$ref' in obj:
            node = self.spec
            for part in obj['$ref'][2:].split('/'):
                node = node[part]
            obj = node
        return obj

    def find(self, path):
        for rx, tmpl, ops in self.paths:
            if rx.match(path):
                return tmpl, ops
        return None, None

    def schema_validator(self, schema):
        root = dict(schema)
        root['components'] = self.components
        return jsonschema.Draft4Validator(root)

    def check(self, method, target, status, headers, data):
        path = target.split('?', 1)[0]
        method = method.lower()
        if method == 'options':
            return []
        tmpl, ops = self.find(path)
        if tmpl is None:
            return []
        problems = []
        op = ops.get(method) or (ops.get('get') if method == 'head' else None)
        where = '%s %s -> %d' % (method.upper(), tmpl, status)
        responses = op['responses'] if op else {}
        if op is None:
            if status < 400:
                return ['%s: method is not in the spec but succeeded' % where]
            resp = self.ref(self.spec['paths'][tmpl].get('x-default', {})) or self.components['responses']['Error']
        elif str(status) in responses:
            resp = self.ref(responses[str(status)])
            self.seen.add((tmpl, method, str(status)))
        elif status >= 400 and 'default' in responses:
            resp = self.ref(responses['default'])
            self.seen.add((tmpl, method, 'default'))
        else:
            return ['%s: status is not documented for this operation' % where]
        problems += self.check_headers(where, resp, headers)
        problems += self.check_body(where, resp, method, status, headers, data)
        if not problems:
            problems += self.invariants(where, tmpl, method, target, status, headers, data)
        if SAMPLES:
            with open(SAMPLES, 'a') as fh:
                fh.write(json.dumps({'op': '%s %s' % (method.upper(), tmpl), 'status': status,
                                     'headers': {k: v for k, v in headers.items() if k.startswith('x-lg-') or k in WATCHED},
                                     'body': body_for_sample(data)}) + '\n')
        return problems

    def invariants(self, where, tmpl, method, target, status, headers, data):
        out = []
        if status != 200:
            return out
        if tmpl == '/lg/job/{id}/query' and isinstance(data, list):    # header record, chains (and checkpoints), trailer
            h = data[0] if data else None
            for name in ('x-lg-more', 'x-lg-cursor'):
                if name in headers:
                    out.append('%s: a job query answer has no %s' % (where, name))
            if not isinstance(h, dict) or not isinstance(h.get('pos'), int) or 'end' in h:
                out.append('%s: first element must be the header with a pos' % where)
            elif not (len(data) >= 2 and isinstance(data[-1], dict) and 'end' in data[-1]):
                out.append('%s: last element must be the trailer' % where)
            else:
                if headers.get('x-lg-pos') != str(h['pos']):
                    out.append('%s: X-LG-Pos %r is not the header pos %r' % (where, headers.get('x-lg-pos'), h['pos']))
                if 'meta' in h and not (isinstance(h['meta'], dict) and isinstance(h['meta'].get('$updateID'), int)):
                    out.append('%s: header meta must be an object with an integer $updateID' % where)
                body, end = data[1:-1], data[-1]['end']
                marks = [x['pos'] for x in body if isinstance(x, dict)]
                if any(not isinstance(x, dict) or set(x) != {'pos'} for x in body if not isinstance(x, list)):
                    out.append('%s: a record between header and trailer is a chain or a checkpoint' % where)
                if marks and not re.search(r'[?&]start=', target) and method.upper() == 'GET':
                    out.append('%s: an ad hoc answer has no checkpoints' % where)
                if marks != sorted(set(marks)) or (marks and marks[-1] > h['pos']):
                    out.append('%s: checkpoints must rise and stay within the window: %r (pos %r)' % (where, marks, h['pos']))
                if end.get('chains') != sum(isinstance(x, list) for x in body):
                    out.append('%s: trailer chains %r is not the chain count' % (where, end.get('chains')))
                if 'error' in end and 'more' in end:
                    out.append('%s: a trailer has more or error, not both' % where)
        if tmpl == '/lg/job/query' and isinstance(data, list):    # header first, then job markers each followed by that job's chains
            h = data[0] if data else None
            if not isinstance(h, dict) or not isinstance(h.get('jobs'), int):
                out.append('%s: first element must be the header with a jobs count' % where)
            else:
                if (headers.get('x-lg-more') == 'true') != bool(h.get('more')):
                    out.append('%s: X-LG-More %r is not the header more %r' % (where, headers.get('x-lg-more'), h.get('more')))
                if headers.get('x-lg-cursor') != h.get('cursor'):
                    out.append('%s: X-LG-Cursor %r is not the header cursor %r' % (where, headers.get('x-lg-cursor'), h.get('cursor')))
                if h.get('more') and not h.get('cursor'):
                    out.append('%s: more needs a cursor' % where)
                if data[1:2] and not isinstance(data[1], dict):
                    out.append('%s: chains must follow a job marker' % where)
                for m in (x for x in data[1:] if isinstance(x, dict)):
                    if 'meta' in m and not (isinstance(m['meta'], dict) and isinstance(m['meta'].get('$updateID'), int)):
                        out.append('%s: marker meta must be an object with an integer $updateID' % where)
        paged = (tmpl == '/lg/job' and 'summary=true' in target) or tmpl in ('/lg/job/{id}/tasks', '/lg/job/{id}/audit', '/lg/job/{id}/claims', '/lg/manage/job/{id}/changes')
        if paged and isinstance(data, list):    # same header-first shape; X-LG-* mirror the header element
            h = data[0] if data else None
            if not isinstance(h, dict):
                out.append('%s: first element must be the header' % where)
            else:
                if (headers.get('x-lg-more') == 'true') != bool(h.get('more')):
                    out.append('%s: X-LG-More %r is not the header more %r' % (where, headers.get('x-lg-more'), h.get('more')))
                if tmpl == '/lg/job':
                    if not isinstance(h.get('total'), int):
                        out.append('%s: summary header needs an int total' % where)
                    elif headers.get('x-lg-total') != str(h['total']):
                        out.append('%s: X-LG-Total %r is not the header total %r' % (where, headers.get('x-lg-total'), h['total']))
                else:
                    if headers.get('x-lg-cursor') != h.get('cursor'):
                        out.append('%s: X-LG-Cursor %r is not the header cursor %r' % (where, headers.get('x-lg-cursor'), h.get('cursor')))
        if tmpl == '/lg/adapter/{name}' and isinstance(data, list):
            if not headers.get('location', '').endswith('/%s/%s' % (data[0]['job'], data[0]['task'])):
                out.append('%s: Location %r does not name task %s' % (where, headers.get('location'), data[0]['task']))
        if tmpl.endswith('/delta') and isinstance(data, list):
            if not data or not isinstance(data[0], dict):
                out.append('%s: first element must be the header' % where)
            else:
                if any(not isinstance(it, list) for it in data[1:]):
                    out.append('%s: every element after the header must be [flags, entity]' % where)
                if data[0]['pos'] < 1:
                    out.append('%s: header pos %d is not a transaction id (they start at 1)' % (where, data[0]['pos']))
                # a cursor past the end is clamped back to the next txn; with items the cursor must not have moved back
                want = re.search(r'[?&]pos=([0-9]+)', target)
                stop = re.search(r'[?&]stop=([0-9]+)', target)
                if want and stop and 0 < int(stop.group(1)) + 1 < int(want.group(1)):   # going back: the cursor falls
                    if data[0]['pos'] >= int(want.group(1)) or data[0]['pos'] < int(stop.group(1)) + 1:
                        out.append('%s: header pos %d is not between stop + 1 and the requested %s' % (where, data[0]['pos'], want.group(1)))
                elif want and len(data) > 1 and data[0]['pos'] <= int(want.group(1)):
                    out.append('%s: header pos %d did not move past the requested %s' % (where, data[0]['pos'], want.group(1)))
        return out

    def check_headers(self, where, resp, headers):
        problems = []
        declared = {k.lower(): self.ref(v) for k, v in (resp.get('headers') or {}).items()}
        for name, h in declared.items():
            if name not in headers:
                if h.get('required'):
                    problems.append('%s: required header %s is missing' % (where, name))
                continue
            val = headers[name]
            sch = h.get('schema', {})
            if sch.get('type') == 'integer':
                if not re.fullmatch(r'[0-9]+', val):
                    problems.append('%s: header %s is not an integer: %r' % (where, name, val))
                continue
            try:
                self.schema_validator(sch).validate(val)
            except jsonschema.ValidationError as e:
                problems.append('%s: header %s %r: %s' % (where, name, val, e.message))
        for name in headers:
            if (name.startswith('x-lg-') or name in WATCHED) and name not in declared:
                problems.append('%s: header %s is not documented' % (where, name))
        return problems

    def check_body(self, where, resp, method, status, headers, data):
        content = resp.get('content')
        body = data
        if isinstance(body, (bytes, bytearray)):
            enc = headers.get('content-encoding', '')
            try:
                if enc == 'gzip':
                    body = gzip.decompress(body)
                elif enc == 'deflate':
                    body = zlib.decompress(body)
            except (OSError, zlib.error):
                return ['%s: body does not decode as %s' % (where, enc)]
            if headers.get('content-type', '').startswith('application/json') and body:
                try:
                    body = json.loads(body)
                except ValueError as e:
                    return ['%s: body is not JSON: %s' % (where, e)]
        empty = body in (b'', '', None)
        if method == 'head' or status == 204:
            return [] if empty else ['%s: no body expected' % where]
        if not content:
            return [] if empty else ['%s: the spec documents no body' % where]
        if 'application/json' not in content:
            return []
        ct = headers.get('content-type', '')
        if not ct.startswith('application/json'):
            return ['%s: content-type is %r, expected application/json' % (where, ct)]
        if isinstance(body, (bytes, bytearray)):
            return ['%s: body is not JSON' % where]
        schema = content['application/json'].get('schema')
        if not schema:
            return []
        v = self.schema_validator(schema)
        errs = sorted(v.iter_errors(body), key=lambda e: list(e.path))
        out = []
        for e in errs[:3]:
            out.append('%s: body%s: %s' % (where, ''.join('[%r]' % (p,) for p in e.path), e.message[:300]))
        return out


def body_for_sample(data):
    if isinstance(data, (bytes, bytearray)):
        return None
    return data if len(json.dumps(data)) < 4000 else None


_contract = None


def contract():
    global _contract
    if _contract is None:
        _contract = Contract()
    return _contract


def enabled():
    return MODE != '0'


def verify(method, target, status, headers, data):
    problems = contract().check(method, target, status, headers, data)
    if not problems:
        return
    if MODE == 'collect':
        with open(LOG, 'a') as fh:
            for p in problems:
                fh.write(p + '\n')
        return
    raise ContractError('; '.join(problems))
