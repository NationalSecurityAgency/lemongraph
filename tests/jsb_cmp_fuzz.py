#!/usr/bin/env python3
"""Differential fuzz of jsb_cmp against exact references.

Usage: jsb_cmp_fuzz.py [-n ITERATIONS] [-s SEED] [--jsb-src PATH]

Builds jsb.c into build/libjsb.so (outside the jsb tree) and drives it with ctypes.
Reference: bytewise order for strings/keys, exact integer arithmetic for numbers.
"""
import argparse
import ctypes
import hashlib
import itertools
import json
import os
import random
import subprocess
import sys
from decimal import Decimal

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
BUILD = os.path.join(ROOT, 'build')

JSB_OBJ, JSB_NULL, JSB_FALSE, JSB_TRUE, JSB_NUM, JSB_STR, JSB_KEY = 0xf5, 0xf7, 0xf8, 0xf9, 0xfa, 0xfb, 0xfc
JSB_ERROR = (1 << 64) - 1
MAXDEPTH = (1 << 64) - 1


def load(src):
    with open(src, 'rb') as fh:
        h = hashlib.sha1(fh.read()).hexdigest()[:12]
    so = os.path.join(BUILD, 'libjsb-%s.so' % h)
    if not os.path.exists(so):
        os.makedirs(BUILD, exist_ok=True)
        subprocess.check_call(['cc', '-O2', '-shared', '-fPIC', '-I', os.path.dirname(src), '-o', so, src])
    lib = ctypes.CDLL(so)
    lib.jsb.restype = ctypes.c_size_t
    lib.jsb.argtypes = [ctypes.c_void_p, ctypes.c_size_t, ctypes.c_char_p, ctypes.c_size_t, ctypes.c_uint32, ctypes.c_size_t]
    lib.jsb_cmp.restype = ctypes.c_int
    lib.jsb_cmp.argtypes = [ctypes.c_void_p, ctypes.c_size_t, ctypes.c_void_p, ctypes.c_size_t]
    return lib


_fill = itertools.count()


class Bin:
    def __init__(self, lib, text):
        data = text.encode('utf-8')
        self.text = text
        self.buf = ctypes.create_string_buffer(len(data) * 2 + 64)
        # jsb_cmp must stop at the terminator; distinct trailing bytes per operand make a
        # comparison that runs past it deterministic (and visible) instead of reading garbage
        ctypes.memset(self.buf, 1 + next(_fill) % 2, len(self.buf))
        n = lib.jsb(self.buf, len(self.buf), data, len(data), 0, MAXDEPTH)
        if n == JSB_ERROR:
            raise ValueError('jsb rejected %r' % text)
        self.n = n

    def type(self, off=0):
        return self.buf.raw[off]


def cmp_(lib, a, ao, b, bo):
    return lib.jsb_cmp(a.buf, ao, b.buf, bo)


# ---- references ----

def parse_num(s):
    neg = s.startswith('-')
    if neg:
        s = s[1:]
    s = s.lower()
    mant, _, e = s.partition('e')
    ip, _, fp = mant.partition('.')
    exp = int(e) if e else 0
    digits = (ip + fp).lstrip('0')
    exp10 = exp - len(fp)
    stripped = digits.rstrip('0')
    exp10 += len(digits) - len(stripped)
    return neg, stripped, exp10


def ref_numcmp(a, b):
    na, da, ea = parse_num(a)
    nb, db, eb = parse_num(b)
    if not da and not db:
        return 0
    if not da:
        return 1 if nb else -1
    if not db:
        return -1 if na else 1
    if na != nb:
        return -1 if na else 1
    adj_a, adj_b = len(da) + ea, len(db) + eb
    if adj_a != adj_b:
        r = -1 if adj_a < adj_b else 1
    else:
        w = max(len(da), len(db))
        pa, pb = da.ljust(w, '0'), db.ljust(w, '0')
        r = (pa > pb) - (pa < pb)
    return -r if na else r


def ref_strcmp(a, b):
    ba, bb = a.encode('utf-8'), b.encode('utf-8')
    return (ba > bb) - (ba < bb)


def enc(c):
    return (c << 1) | 1


# ---- generators ----

DIGITS = '0123456789'


def rand_num(rnd):
    s = '-' if rnd.random() < 0.4 else ''
    ip = '0' if rnd.random() < 0.2 else rnd.choice('123456789') + ''.join(rnd.choice('0019') for _ in range(rnd.randrange(0, 5)))
    s += ip
    if rnd.random() < 0.5:
        s += '.' + ''.join(rnd.choice('0019') for _ in range(rnd.randrange(1, 5)))
    if rnd.random() < 0.5:
        big = rnd.random() < 0.05
        e = ''.join(rnd.choice(DIGITS) for _ in range(rnd.randrange(1, 25) if big else rnd.randrange(1, 3)))
        s += rnd.choice('eE') + rnd.choice(['', '+', '-']) + e
    return s


def safe_dec(s):
    try:
        return Decimal(s)
    except Exception:
        return None


def variant(rnd, s):
    """Equal-valued respelling (when exponents are small enough for Decimal)."""
    d = safe_dec(s)
    if d is None or abs(d.as_tuple().exponent) > 40 or (d and abs(d.adjusted()) > 25):
        return None
    choice = rnd.randrange(4)
    if choice == 0:
        return format(d, 'f')
    if choice == 1:
        return format(d, 'e').replace('E', rnd.choice('eE'))
    if choice == 2:
        return str(d.normalize()) if d else rnd.choice(['0', '-0', '0.0', '0e5', '-0.00e-3'])
    return format(d, 'f') + ('' if '.' in format(d, 'f') else '.000')


def near(rnd, s):
    """A number that differs from s by one digit or one exponent step."""
    neg, digits, exp10 = parse_num(s)
    if not digits:
        return rnd.choice(['1', '-1', '0.0000001', '1e-9'])
    i = rnd.randrange(len(digits))
    digits = digits[:i] + str((int(digits[i]) + rnd.choice([1, 9])) % 10) + digits[i + 1:]
    if rnd.random() < 0.3:
        exp10 += rnd.choice([-1, 1])
    return ('-' if neg else '') + (digits.lstrip('0') or '0') + 'e' + str(exp10)


ALPHABET = ['a', 'b', 'A', '\x00', '\x01', '\x7f', 'é', '߿', 'ࠀ', '￿', '\U00010000', '\U0010ffff', '"', '\\', '/', '\n']


def rand_str(rnd):
    return ''.join(rnd.choice(ALPHABET) for _ in range(rnd.randrange(0, 5)))


def dump_str(rnd, s):
    return json.dumps(s, ensure_ascii=rnd.random() < 0.5)


SAMPLES = ['null', 'true', 'false', '0', '-1.5', '"s"', '[]', '{}', '[1,2]', '{"k":1}']


def ref_class(text):
    c = text[0]
    return {'n': 'null', 't': 'bool', 'f': 'bool', '"': 'str', '[': 'arr', '{': 'obj'}.get(c, 'num')


def ref_mixed(a, b):
    ca, cb = ref_class(a), ref_class(b)
    if ca != cb or ca in ('arr', 'obj'):
        return 0
    if ca == 'null':
        return enc(0)
    if ca == 'bool':
        va, vb = a == 'true', b == 'true'
        return enc((va > vb) - (va < vb))
    raise AssertionError


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('-n', type=int, default=20000)
    ap.add_argument('-s', type=int, default=1)
    ap.add_argument('--jsb-src', default=os.path.join(os.path.dirname(ROOT), 'jsb', 'jsb.c'))
    args = ap.parse_args()

    lib = load(args.jsb_src)
    rnd = random.Random(args.s)
    failures = []

    def check(label, text_a, text_b, got, want):
        if got != want:
            failures.append((label, text_a, text_b, got, want))

    # sanity: validate the number reference against Decimal
    for _ in range(5000):
        a, b = rand_num(rnd), rand_num(rnd)
        da, db = safe_dec(a), safe_dec(b)
        if da is not None and db is not None:
            assert ref_numcmp(a, b) == (da > db) - (da < db), (a, b)

    # fixed edge cases: equal spellings and mismatches
    equal_groups = [['0', '-0', '0.0', '-0.0e5', '0e-5', '0.000'],
                    ['1', '1.0', '1e0', '10e-1', '0.1e1', '1.00E+0', '100e-2'],
                    ['-1', '-1.0', '-1e0', '-10e-1'],
                    ['120', '1.2e2', '12e1', '0.12e3', '1200e-1']]
    for g in equal_groups:
        for a in g:
            for b in g:
                check('numeq', a, b, cmp_(lib, Bin(lib, a), 0, Bin(lib, b), 0), enc(0))

    for i in range(args.n):
        kind = rnd.randrange(6)
        if kind == 0:  # independent numbers
            a, b = rand_num(rnd), rand_num(rnd)
        elif kind == 1:  # equal value, different spelling
            a = rand_num(rnd)
            b = variant(rnd, a)
            if b is None:
                continue
        elif kind == 2:  # near miss
            a = rand_num(rnd)
            b = near(rnd, a)
        if kind <= 2:
            check('num', a, b, cmp_(lib, Bin(lib, a), 0, Bin(lib, b), 0), enc(ref_numcmp(a, b)))
            continue
        if kind == 3:  # string/string, key/key, string/key
            sa, sb = rand_str(rnd), rand_str(rnd)
            if rnd.random() < 0.3:
                sb = sa + rand_str(rnd)[:1]
            ja, jb = dump_str(rnd, sa), dump_str(rnd, sb)
            want = enc(ref_strcmp(sa, sb))
            A, B = Bin(lib, ja), Bin(lib, jb)
            check('str/str', ja, jb, cmp_(lib, A, 0, B, 0), want)
            # keys live at offset 1 inside a one-key object
            KA, KB = Bin(lib, '{%s:0}' % ja), Bin(lib, '{%s:0}' % jb)
            if KA.type(1) != JSB_KEY or KB.type(1) != JSB_KEY:
                failures.append(('keytype', ja, jb, KA.type(1), JSB_KEY))
                continue
            check('key/key', ja, jb, cmp_(lib, KA, 1, KB, 1), want)
            check('str/key', ja, jb, cmp_(lib, A, 0, KB, 1), want)
            check('key/str', ja, jb, cmp_(lib, KA, 1, B, 0), want)
            continue
        if kind == 4:  # mismatched or non-comparable classes
            ta, tb = rnd.choice(SAMPLES), rnd.choice(SAMPLES)
            ca, cb = ref_class(ta), ref_class(tb)
            if ca in ('num', 'str') and ca == cb:
                continue
            check('mixed', ta, tb, cmp_(lib, Bin(lib, ta), 0, Bin(lib, tb), 0), ref_mixed(ta, tb))
            continue
        # kind == 5: antisymmetry on numbers
        a, b = rand_num(rnd), rand_num(rnd)
        A, B = Bin(lib, a), Bin(lib, b)
        ab, ba = cmp_(lib, A, 0, B, 0), cmp_(lib, B, 0, A, 0)
        check('antisym', a, b, (ab >> 1) + (ba >> 1), 0)

    # cross-class string vs number must be 0, and a key never equals a number
    check('str/num', '"1"', '1', cmp_(lib, Bin(lib, '"1"'), 0, Bin(lib, '1'), 0), 0)
    check('num/str', '1', '"1"', cmp_(lib, Bin(lib, '1'), 0, Bin(lib, '"1"'), 0), 0)

    if failures:
        by = {}
        for f in failures:
            by.setdefault(f[0], []).append(f)
        for label, fs in sorted(by.items()):
            print('FAIL %s: %d failures, first few:' % (label, len(fs)))
            for f in fs[:5]:
                print('   a=%r b=%r got=%r want=%r' % f[1:])
        print('%d failures' % len(failures))
        return 1
    print('ok: %d iterations, seed %d' % (args.n, args.s))
    return 0


if __name__ == '__main__':
    sys.exit(main())
