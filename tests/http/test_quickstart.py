"""docs/QUICKSTART.md, replayed: each `sh` block runs against the test server (curl over its socket), and where the guide
shows output right after a block, the real output must match it. IDs and timestamps may differ, `...` stands for anything,
and a response with headers need only carry the headers shown. A server change that the guide's pasted output no longer
matches fails here, so the guide is fixed with it."""
# stamp-inputs: ../../docs/QUICKSTART.md
import os
import re
import shutil
import subprocess
import unittest

from lgserver import ServerCase

GUIDE = os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', '..', 'docs', 'QUICKSTART.md')
UUID = r'[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}'
# what may differ from run to run: ids, epoch-second timestamps, ISO times, the file size; and `...`
VARIES = re.compile(r'(%s)|(\.\.\.)|(\d{10}\.\d{6})|("\d{4}-\d\d-\d\dT[\d:.]+Z")|("size":\d+)' % UUID)


def blocks(text):
    """(command, expected output or None) for each sh block, in order."""
    found = re.findall(r'```(\w*)\n(.*?)```', text, re.S)
    out = []
    for i, (lang, body) in enumerate(found):
        if lang != 'sh':
            continue
        nxt = found[i + 1] if i + 1 < len(found) else None
        # the output block counts only when nothing but blank lines separates it from the command
        expected = None
        if nxt is not None and nxt[0] == '':
            at = text.index('```sh\n' + body + '```')
            rest = text[at + len('```sh\n' + body + '```'):]
            if rest.lstrip('\n').startswith('```\n' + nxt[1]):
                expected = nxt[1].rstrip('\n')
        out.append((body, expected))
    return out


def pattern(expected):
    """A regex for the expected text, and the guide's ids in the order of its capture groups."""
    parts, ids, pos = [], [], 0
    for m in VARIES.finditer(expected):
        parts.append(re.escape(expected[pos:m.start()]))
        if m.group(1):
            parts.append('(%s)' % UUID)
            ids.append(m.group(1))
        elif m.group(2):
            parts.append('.*?')
        elif m.group(3):
            parts.append(r'\d+\.\d+')
        elif m.group(4):
            parts.append(r'"[^"]+"')
        else:
            parts.append(r'"size":\d+')
        pos = m.end()
    parts.append(re.escape(expected[pos:]))
    return ''.join(parts), ids


@unittest.skipUnless(shutil.which('curl') and shutil.which('bash'), 'needs curl and bash')
class Test_Quickstart(ServerCase):
    def matches(self, expected, actual, ids, what):
        """Asserts actual fits expected, recording which real id each of the guide's ids turned out to be."""
        rx, doc_ids = pattern(expected)
        m = re.fullmatch(rx, actual, re.S)
        self.assertIsNotNone(m, '%s\n--- guide ---\n%s\n--- server ---\n%s' % (what, expected, actual))
        for doc, real in zip(doc_ids, m.groups()):
            self.assertEqual(ids.setdefault(doc, real), real, '%s: guide id %s stands for two ids' % (what, doc))

    def check(self, expected, actual, ids, what):
        actual = actual.replace('\r\n', '\n')
        if expected.startswith('HTTP/') and '\n\n' in expected:
            # a response with headers: the status line, each header shown, and the body
            ehead, ebody = expected.split('\n\n', 1)
            ahead, _, abody = actual.partition('\n\n')
            elines, alines = ehead.split('\n'), ahead.split('\n')
            self.matches(elines[0], alines[0], ids, what)
            for line in elines[1:]:
                name = line.split(':', 1)[0].lower()
                got = [a for a in alines if a.split(':', 1)[0].lower() == name]
                self.assertEqual(len(got), 1, '%s: header %s\n%s' % (what, name, actual))
                self.matches(line, got[0], ids, what)
            expected, actual = ebody, abody
        # bodies carry no trailing newline, so the outputs of one block run together
        self.matches(expected.replace('\n', ''), actual.replace('\n', ''), ids, what)

    def test_quickstart(self):
        with open(GUIDE) as fh:
            steps = blocks(fh.read())
        self.assertGreater(len(steps), 10)
        prelude = 'LG=http://lg\ncurl() { command curl --unix-socket %s "$@"; }\n' % self.sock
        ids = {}
        for n, (cmd, expected) in enumerate(steps, 1):
            if 'make build/lgd' in cmd:
                continue          # the test harness started the server
            m = re.match(r'export JOB=(%s)' % UUID, cmd)
            if m:
                self.assertIn(m.group(1), ids, 'the job id in `export JOB=` is not the one the create answer shows')
                prelude += 'JOB=%s\n' % ids[m.group(1)]
                continue
            for doc, real in ids.items():
                cmd = cmd.replace(doc, real)
            run = subprocess.run(['bash', '-c', prelude + cmd], cwd=self.dir, capture_output=True, text=True, timeout=60)
            self.assertEqual(run.stderr, '', 'sh block %d:\n%s' % (n, cmd))
            if expected is not None:
                self.check(expected, run.stdout, ids, 'sh block %d:\n%s' % (n, cmd))


if __name__ == '__main__':
    unittest.main()
