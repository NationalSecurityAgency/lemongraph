#!/usr/bin/env python3
"""Fails on sprintf or vsprintf in our C: macOS deprecates both and -Werror makes that a build error there, which a Linux
build never sees. Write with snprintf / vsnprintf and the buffer's size. Scans every directory of ours (not third_party/,
which is vendored unmodified, or build output), comments and string literals ignored.
usage: check_sprintf.py [ROOT]"""
import os, re, sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from check_errno import strip  # noqa: E402  (comments and literals blanked, lines kept)

root = sys.argv[1] if len(sys.argv) > 1 else os.path.join(os.path.dirname(os.path.abspath(__file__)), '..')
SKIP = {'third_party', 'node_modules'}
CALL = re.compile(r'\bv?sprintf\s*\(')


def main():
    found = []
    for dp, dirs, files in os.walk(root):
        rel_dir = os.path.relpath(dp, root)
        dirs[:] = sorted(d for d in dirs if d not in SKIP and not d.startswith(('.', 'build')))
        if rel_dir == '.':
            continue  # nothing of ours is C at the top
        for fn in sorted(files):
            if not fn.endswith(('.c', '.h')):
                continue
            path = os.path.join(dp, fn)
            with open(path, errors='replace') as f:
                code = strip(f.read())
            for no, line in enumerate(code.splitlines(), 1):
                m = CALL.search(line)
                if m:
                    found.append((os.path.relpath(path, root), no, m.group(0).rstrip('( ')))
    for rel, no, name in found:
        print('check_sprintf: %s:%d: %s: write with snprintf / vsnprintf and the buffer size (macOS deprecates %s)' % (rel, no, name, name),
              file=sys.stderr)
    if found:
        print('check_sprintf: %d finding(s)' % len(found), file=sys.stderr)
        return 1
    print('check-sprintf: ok')
    return 0


if __name__ == '__main__':
    sys.exit(main())
