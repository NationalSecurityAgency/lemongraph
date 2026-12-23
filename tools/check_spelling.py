#!/usr/bin/env python3
"""Fails on British spellings in our sources and docs: the project writes American English (AGENTS.md). Scans every file of
ours, and the name of every file and directory (not third_party/, which is vendored unmodified, or build output), for the
word families below and names the American form. This is a list of the spellings that have turned up, not a dictionary:
add a family when a new one does.
usage: check_spelling.py [ROOT]"""
import os, re, sys

root = sys.argv[1] if len(sys.argv) > 1 else os.path.join(os.path.dirname(os.path.abspath(__file__)), '..')
SKIP = {'third_party', 'node_modules', '__pycache__'}
SELF = os.path.abspath(__file__)
MAX = 4 << 20

# British spellings that are not ours to change: an upstream file name, the ARIA attribute
KEEP = re.compile(r'LICENCE\.md|aria-labelledby')

# stems whose -ise / -isation forms are British
IZE = ('organ serial initial normal anonym synchron optim minim maxim summar custom util final priorit sanit recogn real '
       'visual general special capital random local character emphas stabil legitim harmon apolog author memo parametr').split()

FAMILIES = [  # (whole-word pattern, the American form)
    (r'\w*colour\w*', 'color'),
    (r'\w*neighbour\w*', 'neighbor'),
    (r'\w*honour\w*', 'honor'),
    (r'\w*behaviour\w*', 'behavior'),
    (r'\w*favour\w*', 'favor'),
    (r'(?:off-)?cent(?:re|res|red|ring)', 'center'),
    (r'licences?', 'license'),
    (r'greys?|greyed', 'gray'),
    ('(?:%s)is(?:e|ed|es|ing|ation|ations)' % '|'.join(IZE), '-ize, -ization'),
    (r'(?:cancel|label|model|travel|signal)l(?:ed|ing)', 'one l: canceled, labeled, signaling'),
    (r'defence|offence|judgement|fulfil|ageing|whilst|amongst|programmes?|artefacts?|metres?|litres?|fibre|sulphur|mould|plough|kerb',
     'the American form'),
]
RES = [(re.compile(r'\b(?:%s)\b' % p, re.I), us) for p, us in FAMILIES]


def check(text, rel, no, found):
    """Record the British spellings in text; no is the line number, or 0 when text is a path component."""
    text = KEEP.sub('', text)
    for rx, us in RES:
        for m in rx.finditer(text):
            found.append((rel, no, m.group(0), us))


def main():
    found = []
    for dp, dirs, files in os.walk(root):
        dirs[:] = sorted(d for d in dirs if d not in SKIP and not d.startswith(('.', 'build')))
        for d in dirs:
            check(d.replace('_', ' '), os.path.relpath(os.path.join(dp, d), root), 0, found)  # '_' is a word character
        for fn in sorted(files):
            path = os.path.join(dp, fn)
            check(fn.replace('_', ' '), os.path.relpath(path, root), 0, found)
            if os.path.abspath(path) == SELF or fn.endswith('.pyc') or os.path.getsize(path) > MAX:
                continue
            try:
                with open(path, encoding='utf-8') as f:
                    text = f.read()
            except (UnicodeDecodeError, OSError):
                continue  # binary
            for no, line in enumerate(text.splitlines(), 1):
                check(line, os.path.relpath(path, root), no, found)
    for rel, no, word, us in found:
        where = '%s:%d' % (rel, no) if no else '%s (name)' % rel
        print('check_spelling: %s: %s: write American English (%s)' % (where, word, us), file=sys.stderr)
    if found:
        print('check_spelling: %d finding(s)' % len(found), file=sys.stderr)
        return 1
    print('check-spelling: ok')
    return 0


if __name__ == '__main__':
    sys.exit(main())
