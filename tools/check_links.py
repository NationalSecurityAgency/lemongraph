#!/usr/bin/env python3
"""Check relative links and #anchors in README.md, AGENTS.md and docs/*.md (standard library only).

Links to http(s)/mailto are not checked. Anchors use GitHub's heading slugs. Exit status 1 on any broken link.
"""
import os
import re
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
LINK = re.compile(r'(?<!\!)\[(?:[^\]]|\\\])*\]\(([^)\s]+)(?:\s+"[^"]*")?\)')
HEAD = re.compile(r'^(#{1,6})\s+(.*?)\s*#*\s*$')
HTML_ID = re.compile(r'\b(?:id|name)="([^"]+)"')


def slug(text):
    text = re.sub(r'<[^>]+>', '', text)
    text = re.sub(r'\[([^\]]*)\]\([^)]*\)', r'\1', text)
    text = text.replace('`', '').lower()
    text = re.sub(r'[^\w\- ]', '', text)
    return text.replace(' ', '-')


def scan(path):
    """-> (anchors, links) where links are (line, target); fenced code is skipped."""
    anchors, seen, links, fence = set(), {}, [], None
    with open(path, encoding='utf-8') as f:
        for n, line in enumerate(f, 1):
            m = re.match(r'^\s*(```+|~~~+)', line)
            if m:
                if fence is None:
                    fence = m.group(1)[0] * 3
                elif m.group(1).startswith(fence):
                    fence = None
                continue
            if fence:
                continue
            h = HEAD.match(line)
            if h:
                s = slug(h.group(2))
                k = seen.get(s, 0)
                seen[s] = k + 1
                anchors.add(s if k == 0 else '%s-%d' % (s, k))
            anchors.update(HTML_ID.findall(line))
            plain = re.sub(r'`[^`]*`', '', line)
            for t in LINK.findall(plain):
                links.append((n, t))
    return anchors, links


def main():
    files = [os.path.join(ROOT, 'README.md'), os.path.join(ROOT, 'AGENTS.md'), os.path.join(ROOT, 'examples/netdemo/README.md'), os.path.join(ROOT, 'examples/fsdemo/README.md')]
    docs = os.path.join(ROOT, 'docs')
    files += sorted(os.path.join(docs, x) for x in os.listdir(docs) if x.endswith('.md'))
    files = [f for f in files if os.path.exists(f)]
    cache = {f: scan(f) for f in files}
    bad = 0
    for f in files:
        for n, target in cache[f][1]:
            if re.match(r'^[a-zA-Z][a-zA-Z0-9+.-]*:', target):
                continue
            path, _, frag = target.partition('#')
            dest = f if not path else os.path.normpath(os.path.join(os.path.dirname(f), path))
            rel = os.path.relpath(f, ROOT)
            if not os.path.exists(dest):
                print('%s:%d: broken link: %s (no such file)' % (rel, n, target))
                bad += 1
                continue
            if frag and dest.endswith('.md'):
                if dest not in cache:
                    cache[dest] = scan(dest)
                if frag not in cache[dest][0]:
                    print('%s:%d: broken anchor: %s' % (rel, n, target))
                    bad += 1
    print('check_links: %d file(s), %d broken' % (len(files), bad))
    return 1 if bad else 0


if __name__ == '__main__':
    sys.exit(main())
