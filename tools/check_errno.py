#!/usr/bin/env python3
"""Fails if code above the storage engine speaks raw error codes. Everything there returns lg_err_t (core/lg_error.h);
errno values and the engine's codes are translated at the call that produced them (lg_err_from_raw, lg_err_raise).
Scans core/, glue/, syncd/ and lgd/ (not server/, tests/ or third_party/), comments and string literals ignored.
usage: check_errno.py [ROOT]"""
import errno, os, re, sys

root = sys.argv[1] if len(sys.argv) > 1 else os.path.join(os.path.dirname(os.path.abspath(__file__)), '..')

# The only places raw codes are the language: the storage engine and its backends, the graph layer that sits directly on
# it (the single translation point for engine results), and the context/error/hash/OS-abstraction files that wrap libc.
EXEMPT = {
    'core/db.c', 'core/db.h', 'core/db_lmdb.c', 'core/db_be.h', 'core/db_ns.c',  # the storage engine
    'core/lg.c',                                                 # graph layer: translates engine results into lg_err_t
    'core/lg_error.c',                                           # the translation table itself
    'core/lg_ctx.c',                                             # context: allocator and error detail, wraps libc
    'core/hash.c',                                               # lg_random: getrandom/urandom results
    'core/osal.h',                                               # OS abstraction
}
DIRS = ['core', 'glue', 'syncd', 'lgd']

ERRNO = set(errno.errorcode.values()) | {'ENOTSUP', 'EOPNOTSUPP', 'EWOULDBLOCK', 'EDQUOT', 'ENOSYS', 'EOVERFLOW'}
TOKEN = re.compile(r'\b[A-Za-z_]\w*\b')
RULES = [
    (re.compile(r'\breturn\s+-?\s*errno\b|\breturn\b[^;]*\berrno\s*\?'), 'returns errno: translate it first (lg_err_from_raw(errno) or lg_err_raise)'),
    (re.compile(r'\berrno\s*=(?!=)(?!\s*0\b)'), 'assigns errno (only `errno = 0` before a libc call is fine): return an lg_err_t, or NULL with the txn error'),
    (re.compile(r'\bLG_RAW_\w*'), 'LG_RAW_* codes no longer exist: use the lg_err_t'),
    (re.compile(r'\bMDB_[A-Z0-9_]+|\bDB_(?:SUCCESS|KEYEXIST|NOTFOUND|VERSION_MISMATCH|MAP_FULL|INCOMPATIBLE|BAD_TXN|BAD_VALSIZE|BAD_DBI)\b'), 'storage-engine status code outside the storage layer: translate with lg_err_from_raw'),
]


def strip(src):
    """Blank out comments and string/char literals, keeping the line structure."""
    out, i, n = [], 0, len(src)
    while i < n:
        c = src[i]
        two = src[i:i + 2]
        if two == '/*':
            j = src.find('*/', i + 2)
            j = n if j < 0 else j + 2
            out.append(re.sub(r'[^\n]', ' ', src[i:j]))
            i = j
        elif two == '//':
            j = src.find('\n', i)
            j = n if j < 0 else j
            out.append(' ' * (j - i))
            i = j
        elif c in '"\'':
            j = i + 1
            while j < n and src[j] != c:
                j += 2 if src[j] == '\\' else 1
            j = min(j + 1, n)
            out.append(c + re.sub(r'[^\n]', ' ', src[i + 1:j - 1]) + c)
            i = j
        else:
            out.append(c)
            i += 1
    return ''.join(out)


def scan(path, rel):
    found = []
    with open(path, errors='replace') as f:
        code = strip(f.read())
    for no, line in enumerate(code.splitlines(), 1):
        for rx, hint in RULES:
            m = rx.search(line)
            if m:
                found.append((rel, no, m.group(0).strip(), hint))
        m = re.search(r'\breturn\s+-?\s*(E[A-Z0-9]+)\b', line)
        if m and m.group(1) in ERRNO:
            found.append((rel, no, m.group(0), 'returns an errno value: return the lg_err_t'))
            continue
        if 'errno' in line or 'lg_err_from_raw' in line:
            continue
        for t in TOKEN.findall(line):
            if t in ERRNO:
                found.append((rel, no, t, 'errno constant: only a libc result may be inspected, on a line that reads errno or calls lg_err_from_raw'))
                break
    return found


def main():
    found = []
    for d in DIRS:
        for dp, _, files in os.walk(os.path.join(root, d)):
            for fn in sorted(files):
                if not fn.endswith(('.c', '.h')):
                    continue
                path = os.path.join(dp, fn)
                rel = os.path.relpath(path, root)
                if rel not in EXEMPT:
                    found += scan(path, rel)
    for rel, no, tok, hint in sorted(found):
        print('check_errno: %s:%d: %s: %s' % (rel, no, tok, hint), file=sys.stderr)
    if found:
        print('check_errno: %d finding(s)' % len(found), file=sys.stderr)
        return 1
    print('check-errno: ok')
    return 0


if __name__ == '__main__':
    sys.exit(main())
