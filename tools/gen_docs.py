#!/usr/bin/env python3
"""Regenerate the generated regions of the text docs from docs/openapi.json (the single source of truth).

A region is delimited by `<!-- BEGIN GENERATED: name -->` and `<!-- END GENERATED: name -->`. Everything between the
markers is rewritten; everything outside is hand-written and left alone.

  tools/gen_docs.py           rewrite the regions
  tools/gen_docs.py --check   exit 1 (one-line fix hint) when any region is stale; changes nothing

Standard library only.
"""
import json
import os
import re
import sys

ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), '..')
SPEC = os.path.join(ROOT, 'docs', 'openapi.json')
METHODS = ('get', 'put', 'post', 'delete', 'head')
AUDIENCES = (
    ('client', 'Reasonable to proxy to end users by default (still add `user`/`role`)'),
    ('middleware', 'Not proxied by default; the gateway or service in front decides per deployment'),
    ('system', 'Trusted adapters, directly or through an authenticated gateway; never forwarded to users'),
)


def load():
    with open(SPEC, encoding='utf-8') as fh:
        return json.load(fh)


def operations(spec):
    for path, item in spec['paths'].items():
        for method in METHODS:
            if method in item:
                yield method.upper(), path, item[method]


def ref(spec, obj):
    while isinstance(obj, dict) and '$ref' in obj:
        node = spec
        for part in obj['$ref'][2:].split('/'):
            node = node[part]
        obj = node
    return obj


def cell(text):
    return re.sub(r'\s+', ' ', str(text)).replace('|', '\\|').strip()


def table(head, rows):
    out = ['| ' + ' | '.join(head) + ' |', '|' + '---|' * len(head)]
    out += ['| ' + ' | '.join(cell(c) for c in r) + ' |' for r in rows]
    return out


def type_of(spec, schema):
    schema = schema or {}
    if '$ref' in schema:
        return schema['$ref'].split('/')[-1]
    t = schema.get('type', 'any')
    if t == 'array':
        return 'array of ' + type_of(spec, schema.get('items'))
    if 'enum' in schema:
        t += ' (' + ', '.join(str(e) for e in schema['enum']) + ')'
    return t


def route_list(ops):
    return ', '.join('`%s %s`' % (m, p) for m, p, _ in ops)


def gen_audience(spec):
    rows = []
    for aud, meaning in AUDIENCES:
        ops = [o for o in operations(spec) if o[2].get('x-lg-audience') == aud]
        rows.append(('`%s`' % aud, meaning, route_list(ops)))
    return table(['Audience', 'Meaning', 'Routes'], rows)


def gen_old_paths(spec):
    rows = []
    for m, p, op in operations(spec):
        rows.append((op.get('x-lg-old-path', '(new)'), '`%s %s`' % (m, p), op.get('summary', '')))
    return table(['Old', 'New', 'What it does'], rows)


def gen_routes(spec):
    out = []
    for m, p, op in operations(spec):
        out.append('### `%s %s`' % (m, p))
        out.append('')
        out.append('%s. Audience: `%s`. Operation ID: `%s`.' % (op.get('summary', '').rstrip('.'), op.get('x-lg-audience', '?'), op['operationId']))
        if 'x-lg-old-path' in op:
            out.append('Old route: %s.' % op['x-lg-old-path'])
        out.append('')
        if op.get('description'):
            out.append(op['description'])
            out.append('')
        params = [ref(spec, x) for x in op.get('parameters', [])]
        if params:
            rows = [(q['name'], q['in'], type_of(spec, q.get('schema')), 'yes' if q.get('required') else '', q.get('description', '')) for q in params]
            out += table(['Name', 'In', 'Type', 'Required', 'Description'], rows)
            out.append('')
        body = ref(spec, op.get('requestBody', {}))
        if body:
            for ctype, media in body.get('content', {}).items():
                out.append('Request body (`%s`): %s. %s' % (ctype, type_of(spec, media.get('schema')), body.get('description', '')))
            out.append('')
        rows = []
        for code, resp in op['responses'].items():
            resp = ref(spec, resp)
            media = (resp.get('content') or {}).get('application/json')
            heads = ', '.join('`%s`' % h for h in (resp.get('headers') or {}))
            rows.append((code, type_of(spec, media.get('schema')) if media else '(no body)', heads, resp.get('description', '')))
        out += table(['Status', 'Body', 'Headers', 'Description'], rows)
        out.append('')
    return out[:-1]


REGIONS = {
    'audience': ('docs/SECURITY.md', gen_audience),
    'old-paths': ('docs/MIGRATING.md', gen_old_paths),
    'routes': ('docs/API.md', gen_routes),
}


def render(text, name, lines, path):
    pat = re.compile(r'(<!-- BEGIN GENERATED: %s -->\n).*?(<!-- END GENERATED: %s -->)' % (name, name), re.S)
    if not pat.search(text):
        sys.exit('%s: missing "<!-- BEGIN GENERATED: %s -->" / "<!-- END GENERATED: %s -->" markers' % (path, name, name))
    return pat.sub(lambda m: m.group(1) + '\n'.join(lines) + '\n' + m.group(2), text, count=1)


def main(argv):
    check = '--check' in argv
    spec = load()
    stale = []
    files = {}
    for name, (path, fn) in REGIONS.items():
        full = os.path.join(ROOT, path)
        text = files.get(full)
        if text is None:
            with open(full, encoding='utf-8') as fh:
                text = fh.read()
        files[full] = render(text, name, fn(spec), path)
    for full, new in files.items():
        with open(full, encoding='utf-8') as fh:
            old = fh.read()
        if new != old:
            stale.append(os.path.relpath(full, ROOT))
            if not check:
                with open(full, 'w', encoding='utf-8') as fh:
                    fh.write(new)
    if check and stale:
        print('generated docs are stale (%s): run `make docs`' % ', '.join(stale), file=sys.stderr)
        return 1
    if stale:
        print('updated: ' + ', '.join(stale))
    return 0


if __name__ == '__main__':
    sys.exit(main(sys.argv[1:]))
