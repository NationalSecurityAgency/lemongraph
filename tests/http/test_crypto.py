"""Encryption at rest through lgd: a cipher plugin, a key file, the boot check that refuses a wrong setup, and the plain
dump that is how a job leaves one key for another. Runs once per cipher named in LG_TEST_CIPHERS (colon separated plugin paths, and
builtin for the one linked into lgd, which LG_TEST_BUILTIN names)."""
import os
import subprocess
import unittest
import uuid

from lgclient import chains
from lgserver import ServerCase

LGD = os.environ.get('LG_TEST_LGD', '')
CIPHERS = [c for c in os.environ.get('LG_TEST_CIPHERS', '').split(':') if c]
MARK = 'plaintext-marker-0123456789'
KEY1, KEY2 = b'0123456789abcdef-key-one\n', b'0123456789abcdef-key-two\n'
JSON = {'Content-Type': 'application/json'}


class CryptoCase:
    cipher = ''
    options = ''
    peers = ()  # ciphers that make the same keys and read the same pages
    bare = False  # no --crypto-module: the linked-in cipher is the default

    def key_file(self, name, key):
        path = os.path.join(self.dir, name)
        with open(os.open(path, os.O_WRONLY | os.O_CREAT, 0o600), 'wb') as fh:
            fh.write(key)
        return path

    def key_flags(self, key_path):
        opts = ['--crypto-options', self.options] if self.options else []
        return ([] if self.bare else ['--crypto-module', self.cipher]) + ['--key-file', key_path] + opts

    def start_server(self):
        self.extra = ' '.join(self.key_flags(self.key_file('key1', KEY1)))
        try:
            super().start_server()
        except AssertionError:
            # Zig's static libc cannot dlopen even a valid plugin. Skip only
            # this exact unsupported-loader error; broken plugins must fail.
            unsupported = 'lgd: cannot load %s: Dynamic loading not supported' % self.cipher
            if self.cipher != 'builtin' and unsupported in self.log_text():
                self.skipTest('this static lgd cannot load cipher plugins')
            raise

    def test_a_peer_plugin_reads_the_files(self):
        if not self.peers:
            self.skipTest('no compatible plugin built')
        job = self.make()
        for peer in self.peers:
            self.extra = ' '.join(['--crypto-module', peer, '--key-file', os.path.join(self.dir, 'key1')] +
                                  (['--crypto-options', self.options] if self.options else []))
            self.restart_server()
            code, _, data = self.query(job, "n(type='a')")
            self.assertEqual((code, chains(data)[0][0]['value']), (200, MARK), peer)

    def refuse(self, args):
        """A second lgd on the data directory that must not start: (exit status, stderr)."""
        r = subprocess.run([LGD, '--dir', self.data, '--listen', 'unix:' + os.path.join(self.dir, 'other')] + args,
                           capture_output=True, text=True, timeout=20, cwd=self.dir)
        return r.returncode, r.stderr

    def make(self):
        return self.make_job({'nodes': [{'type': 'a', 'value': MARK}]})

    def stored(self):
        out = b''
        for name in os.listdir(self.data):
            if name.endswith('.db'):
                with open(os.path.join(self.data, name), 'rb') as fh:
                    out += fh.read()
        return out

    def test_round_trip_and_nothing_in_the_clear(self):
        job = self.make()
        self.restart_server()
        code, _, data = self.query(job, "n(type='a')")
        self.assertEqual((code, chains(data)[0][0]['value']), (200, MARK))
        self.assertNotIn(MARK.encode(), self.stored())

    def test_refuses_to_start_without_the_key(self):
        self.make()
        self.shutdown_server()
        rc, err = self.refuse([])
        self.assertEqual(rc, 1)
        self.assertIn('is encrypted', err)

    def test_refuses_to_start_with_another_key(self):
        self.make()
        self.shutdown_server()
        rc, err = self.refuse(self.key_flags(self.key_file('key2', KEY2)))
        self.assertEqual(rc, 1)
        self.assertIn('not encrypted with this key', err)
        self.start_server()  # the right key still works: nothing was touched

    def test_refuses_a_bad_setup(self):
        self.shutdown_server()
        short = self.key_file('short', b'abc\n')
        for args, text in ((['--crypto-module', self.cipher], 'one of --key-file and --key-fd'),
                           (self.key_flags(short), 'at least 16'),
                           (['--crypto-module', os.path.join(self.dir, 'nope.so'), '--key-file', self.key_file('good', KEY1)], 'cannot load'),
                           (self.key_flags(self.key_file('k', KEY1)) + ['--key-fd', '0'], 'not both')):
            rc, err = self.refuse(args)
            self.assertEqual(rc, 2, args)
            self.assertIn(text, err)

    def test_dump_is_plain_and_restores_into_the_same_encrypted_directory(self):
        job = self.make()
        code, _, raw = self.client.get('/lg/manage/job/%s/dump' % job, raw=True)
        self.assertEqual(code, 200)
        self.assertIn(MARK.encode(), raw)
        other = str(uuid.uuid4())
        code, _, _ = self.client.request('PUT', '/lg/manage/job/%s/restore' % other, body=raw, headers=JSON)
        self.assertEqual(code, 201)
        code, _, data = self.query(other, "n(type='a')")
        self.assertEqual((code, chains(data)[0][0]['value']), (200, MARK))
        self.assertNotIn(MARK.encode(), self.stored())


COMPATIBLE = {'sodium', 'monocypher'}  # the same XChaCha20-Poly1305 and key derivation


def kind(path):
    return os.environ.get('LG_TEST_BUILTIN', '') if path == 'builtin' else os.path.splitext(os.path.basename(path))[0]


def variants():
    for path in CIPHERS:
        base = os.path.splitext(os.path.basename(path))[0]
        peers = tuple(p for p in CIPHERS if p != path and {kind(path), kind(p)} <= COMPATIBLE and kind(path) != kind(p))
        for tag, options, bare in (('', '', False), ('_labeled', 'label=test', False), ('_default', '', True)):
            if bare and path != 'builtin':
                continue
            name = 'Test_Crypto_%s%s' % (base, tag)
            globals()[name] = type(name, (CryptoCase, ServerCase), {'cipher': path, 'options': options, 'peers': peers, 'bare': bare})


variants()


class Test_NoCipher(unittest.TestCase):
    @unittest.skipIf(CIPHERS, 'cipher plugins are built')
    def test_skipped(self):
        self.skipTest('LG_TEST_CIPHERS not set (make check-http builds the plugins its libraries allow)')


if __name__ == '__main__':
    unittest.main()
