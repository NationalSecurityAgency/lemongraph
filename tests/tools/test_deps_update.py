"""Offline tests for the opt-in vendor updater; no network or worktree edits."""
import base64
import gzip
import hashlib
import importlib.util
import io
import stat
from pathlib import Path
import tarfile
import tempfile
import unittest
from unittest.mock import patch
import zipfile

SOURCE = Path(__file__).resolve().parents[2] / 'tools/deps_update.py'
spec = importlib.util.spec_from_file_location('deps_update', SOURCE)
deps = importlib.util.module_from_spec(spec)
spec.loader.exec_module(deps)


class TestDepsUpdate(unittest.TestCase):
    def test_pin_table_rewrites_one_row(self):
        text = deps.PINS.read_text()
        self.assertTrue(deps.pin('swagger-ui', text))
        new = deps.pin_row('swagger-ui', text, 'version `999.0.0`')
        self.assertEqual(deps.pin('swagger-ui', new), '999.0.0')
        self.assertEqual(deps.row('lmdb', text)[2], deps.row('lmdb', new)[2])

    def test_atomic_copy_preserves_mode_and_cleans_temporary_file(self):
        with tempfile.TemporaryDirectory() as d:
            path = Path(d) / 'file'
            path.write_bytes(b'old')
            path.chmod(0o600)
            deps.write_atomic(path, b'new')
            self.assertEqual(path.read_bytes(), b'new')
            self.assertEqual(stat.S_IMODE(path.stat().st_mode), 0o600)
            self.assertEqual(list(Path(d).iterdir()), [path])

    def test_miniz_checks_published_digest_and_copies_only_three_files(self):
        out = io.BytesIO()
        with zipfile.ZipFile(out, 'w') as z:
            for name in ('miniz.c', 'miniz.h', 'LICENSE', 'unrelated'):
                z.writestr(name, name.encode())
        data = out.getvalue()
        meta = {'assets': [{'name': 'miniz-3.1.2.zip', 'digest': 'sha256:' + hashlib.sha256(data).hexdigest(),
                            'browser_download_url': 'https://example.invalid/miniz.zip'}]}
        with patch.object(deps, 'api', return_value=meta), patch.object(deps, 'get', return_value=data), \
                patch.object(deps, 'git_tag', return_value='a' * 40):
            files, label, digest = deps.miniz('3.1.2')
            self.assertEqual(len(files), 3)
            self.assertEqual(files[Path('third_party/miniz/miniz.c')], b'miniz.c')
            self.assertEqual(label, 'tag `3.1.2` (commit `%s`)' % ('a' * 40))
            self.assertEqual(digest, hashlib.sha256(data).hexdigest())
        meta['assets'][0]['digest'] = 'sha256:' + '0' * 64
        with patch.object(deps, 'api', return_value=meta), patch.object(deps, 'get', return_value=data):
            with self.assertRaisesRegex(deps.UpdateError, 'digest'):
                deps.miniz('3.1.2')

    def test_swagger_checks_integrity_and_preserves_notices(self):
        out = io.BytesIO()
        names = ('LICENSE', 'NOTICE', 'swagger-ui-bundle.js.LICENSE.txt', 'swagger-ui-bundle.js', 'swagger-ui.css')
        with tarfile.open(fileobj=out, mode='w:gz') as tar:
            for name in names:
                data = name.encode()
                info = tarfile.TarInfo('package/' + name)
                info.size = len(data)
                tar.addfile(info, io.BytesIO(data))
        data = out.getvalue()
        meta = {'version': '5.36.0', 'dist': {'integrity': 'sha512-' + base64.b64encode(hashlib.sha512(data).digest()).decode(),
                                              'tarball': 'https://example.invalid/swagger.tgz'}}
        with patch.object(deps, 'api', return_value=meta), patch.object(deps, 'get', return_value=data):
            files, label = deps.swagger('5.36.0')
            self.assertEqual(label, 'version `5.36.0`')
            self.assertEqual(files[Path('third_party/swagger-ui/NOTICE')], b'NOTICE')
            self.assertEqual(gzip.decompress(files[Path('third_party/swagger-ui/swagger-ui.css.gz')]), b'swagger-ui.css')
        meta['dist']['integrity'] = 'sha512-' + base64.b64encode(hashlib.sha512(b'wrong').digest()).decode()
        with patch.object(deps, 'api', return_value=meta), patch.object(deps, 'get', return_value=data):
            with self.assertRaisesRegex(deps.UpdateError, 'integrity'):
                deps.swagger('5.36.0')

    def test_xxhash_refuses_mismatched_on_disk_vectors(self):
        vectors = (deps.ROOT / 'tests/core/hash_vectors.h').read_text()
        with tempfile.TemporaryDirectory() as d:
            tree = Path(d)
            (tree / 'xxhash.h').write_text('header')
            (tree / 'LICENSE').write_text('license')
            (tree / 'tests').mkdir()
            upstream = tree / 'tests/sanity_test_vectors.h'
            upstream.write_text('static const XSUM_testdata64_t XSUM_XXH3_testdata[] = {\n' + vectors + '\n};')
            self.assertEqual(len(deps.git_files('xxhash', tree)), 2)
            upstream.write_text('static const XSUM_testdata64_t XSUM_XXH3_testdata[] = {\n};')
            with self.assertRaisesRegex(deps.UpdateError, 'vectors'):
                deps.git_files('xxhash', tree)


if __name__ == '__main__':
    unittest.main()
