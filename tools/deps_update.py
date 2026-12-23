#!/usr/bin/env python3
"""Preview or update the exact upstream files vendored in third_party/ (no runtime dependencies)."""
import argparse
import base64
import datetime
import difflib
import gzip
import hashlib
import io
import json
import os
from pathlib import Path
import re
import stat
import subprocess
import sys
import tarfile
import tempfile
import urllib.error
import urllib.request
import zipfile

ROOT = Path(__file__).resolve().parent.parent
PINS = ROOT / 'third_party' / 'README.md'
GIT = {
    'jsb': ('https://github.com/nwpierce/jsb.git', 'HEAD'),
    'lmdb': ('https://github.com/LMDB/lmdb.git', 'refs/heads/mdb.RE/1.0'),
    'xxhash': ('https://github.com/Cyan4973/xxHash.git', 'refs/heads/dev'),
    'monocypher': ('https://github.com/LoupVaillant/Monocypher.git', None),
}
RELEASE = {
    'miniz': 'richgel999/miniz',
    'monocypher': 'LoupVaillant/Monocypher',
}
MAX_DOWNLOAD = 32 << 20


class UpdateError(Exception):
    pass


def run(*args, cwd=None):
    try:
        p = subprocess.run(args, cwd=cwd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=90)
    except subprocess.TimeoutExpired:
        raise UpdateError('%s: timed out' % ' '.join(args))
    if p.returncode:
        raise UpdateError('%s: %s' % (' '.join(args), p.stderr.decode(errors='replace').strip()))
    return p.stdout


def get(url):
    req = urllib.request.Request(url, headers={'User-Agent': 'lg-deps-update'})
    with urllib.request.urlopen(req, timeout=40) as f:
        data = f.read(MAX_DOWNLOAD + 1)
    if len(data) > MAX_DOWNLOAD:
        raise UpdateError('download too large: ' + url)
    return data


def api(url):
    return json.loads(get(url))


def row(name, text):
    lines = text.splitlines(keepends=True)
    matches = [i for i, line in enumerate(lines) if line.startswith('| `%s/` |' % name)]
    if len(matches) != 1:
        raise UpdateError('expected one %s row in third_party/README.md' % name)
    i = matches[0]
    cells = lines[i].rstrip('\n').split('|')
    if len(cells) != 7:
        raise UpdateError('malformed %s row in third_party/README.md' % name)
    return lines, i, cells


def pin(name, text):
    cells = row(name, text)[2]
    m = re.search(r'`([0-9a-f]{40})`', cells[3]) if name in GIT else re.search(r'`([^`]+)`', cells[3])
    if not m:
        raise UpdateError('missing %s pin' % name)
    return m.group(1)


def pin_row(name, text, label, desc=None):
    lines, i, cells = row(name, text)
    if desc is not None:
        cells[2] = ' ' + desc + ' '
    cells[3] = ' ' + label + ' '
    cells[4] = ' ' + datetime.date.today().isoformat() + ' '
    lines[i] = '|'.join(cells) + '\n'
    return ''.join(lines)


def git_head(url, ref):
    result = run('git', 'ls-remote', '--exit-code', url, ref).decode().splitlines()
    if len(result) != 1:
        raise UpdateError('cannot resolve exactly one upstream ref: %s %s' % (url, ref))
    return result[0].split()[0]


def git_tag(url, tag):
    result = run('git', 'ls-remote', '--exit-code', url, 'refs/tags/' + tag, 'refs/tags/' + tag + '^{}').decode().splitlines()
    return next((line.split()[0] for line in result if line.endswith('^{}')), result[0].split()[0])


def checkout(url, ref, dest):
    dest.mkdir()
    run('git', 'init', '-q', str(dest))
    run('git', 'remote', 'add', 'origin', url, cwd=dest)
    run('git', 'fetch', '-q', '--depth=1', 'origin', ref, cwd=dest)
    run('git', 'checkout', '-q', '--detach', 'FETCH_HEAD', cwd=dest)
    return run('git', 'rev-parse', 'HEAD', cwd=dest).decode().strip()


def source(path):
    if path.is_symlink() or not path.is_file():
        raise UpdateError('missing or non-file upstream source: ' + str(path))
    return path.read_bytes()


def git_files(dep, tree):
    stage = {}
    dest = Path('third_party') / dep
    if dep == 'jsb':
        paths = [Path(p.decode()) for p in run('git', 'ls-files', '-z', cwd=tree).split(b'\0') if p]
        paths = [p for p in paths if p.as_posix() != '.gitignore']
        for p in paths:
            stage[dest / p] = source(tree / p)
        # Do not remove ignored generated files (notably jsb/check).
        if (ROOT / '.git').exists():
            tracked = run('git', 'ls-files', '-z', '--', str(dest), cwd=ROOT).split(b'\0')
            for old in tracked:
                if old and Path(old.decode()).relative_to(dest) not in paths:
                    stage[Path(old.decode())] = None
        if dest / 'LICENSE' not in stage:
            raise UpdateError('upstream jsb is missing its license')
    elif dep == 'lmdb':
        for name in ('mdb.c', 'midl.c', 'midl.h', 'lmdb.h', 'LICENSE', 'COPYRIGHT'):
            stage[dest / name] = source(tree / 'libraries' / 'liblmdb' / name)
    elif dep == 'xxhash':
        for name in ('xxhash.h', 'LICENSE'):
            stage[dest / name] = source(tree / name)
        # These selected upstream vectors pin the on-disk hash. Do not silently change them.
        upstream = source(tree / 'tests' / 'sanity_test_vectors.h').decode()
        match = re.search(r'XSUM_XXH3_testdata\[\] = \{(.*?)\n\};', upstream, re.S)
        if not match:
            raise UpdateError('upstream xxHash test-vector layout changed; review it manually')
        official = set(re.findall(r'\{\s*(\d+),\s*(0x[0-9a-fA-F]+)ULL,\s*(0x[0-9a-fA-F]+)ULL\s*\}', match.group(1)))
        local = re.findall(r'\{\s*(\d+),\s*(0x[0-9a-fA-F]+)ULL,\s*(0x[0-9a-fA-F]+)ULL\s*\}', (ROOT / 'tests/core/hash_vectors.h').read_text())
        if not local or any(v not in official for v in local):
            raise UpdateError('xxHash on-disk hash vectors changed; review format compatibility before updating')
    elif dep == 'monocypher':
        for name in ('monocypher.c', 'monocypher.h'):
            stage[dest / name] = source(tree / 'src' / name)
        stage[dest / 'LICENCE.md'] = source(tree / 'LICENCE.md')
    return stage


def miniz(version):
    url = 'https://api.github.com/repos/richgel999/miniz/releases/tags/' + version
    release = api(url)
    name = 'miniz-%s.zip' % version
    assets = [a for a in release['assets'] if a['name'] == name]
    if len(assets) != 1 or not re.fullmatch(r'sha256:[0-9a-f]{64}', assets[0].get('digest') or ''):
        raise UpdateError('miniz release needs one ZIP with a published SHA-256 digest')
    digest = assets[0]['digest'].split(':', 1)[1]
    data = get(assets[0]['browser_download_url'])
    if hashlib.sha256(data).hexdigest() != digest:
        raise UpdateError('miniz asset digest does not match the published SHA-256')
    with zipfile.ZipFile(io.BytesIO(data)) as z:
        stage = {Path('third_party/miniz') / f: z.read(f) for f in ('miniz.c', 'miniz.h', 'LICENSE')}
    commit = git_tag('https://github.com/richgel999/miniz.git', version)
    return stage, 'tag `%s` (commit `%s`)' % (version, commit), digest


def swagger(version):
    meta = api('https://registry.npmjs.org/swagger-ui-dist/' + version)
    if meta.get('version') != version:
        raise UpdateError('npm returned a different Swagger UI version')
    integrity = meta['dist']['integrity']
    if not integrity.startswith('sha512-'):
        raise UpdateError('npm package has no SHA-512 integrity')
    data = get(meta['dist']['tarball'])
    if base64.b64encode(hashlib.sha512(data).digest()).decode() != integrity[7:]:
        raise UpdateError('Swagger UI tarball does not match npm integrity')
    stage = {}
    with tarfile.open(fileobj=io.BytesIO(data), mode='r:gz') as archive:
        def read(name):
            member = archive.getmember('package/' + name)
            if not member.isfile() or member.size > MAX_DOWNLOAD:
                raise UpdateError('invalid Swagger UI asset: ' + name)
            return archive.extractfile(member).read()
        dest = Path('third_party/swagger-ui')
        for name in ('LICENSE', 'NOTICE', 'swagger-ui-bundle.js.LICENSE.txt'):
            stage[dest / name] = read(name)
        for name in ('swagger-ui-bundle.js', 'swagger-ui.css'):
            stage[dest / (name + '.gz')] = gzip_file(read(name))
    return stage, 'version `%s`' % version


def gzip_file(data):
    p = subprocess.run(['gzip', '-9n', '-c'], input=data, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    if p.returncode or gzip.decompress(p.stdout) != data:
        raise UpdateError('gzip failed: ' + p.stderr.decode(errors='replace'))
    return p.stdout



def write_atomic(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    name = None
    try:
        with tempfile.NamedTemporaryFile(dir=path.parent, prefix='.deps-update-', delete=False) as f:
            name = f.name
            f.write(data)
        mode = stat.S_IMODE(path.stat().st_mode) if path.exists() else 0o644
        os.chmod(name, mode)
        os.replace(name, path)
    finally:
        if name and os.path.exists(name):
            os.unlink(name)


def update(dep, ref, version, apply):
    text = PINS.read_text()
    with tempfile.TemporaryDirectory(prefix='lg-deps-') as tmp:
        if dep in GIT:
            if bool(ref) == bool(version):
                raise UpdateError('%s needs exactly one REF (commit) or VERSION (tag)' % dep)
            if ref and not re.fullmatch(r'[0-9a-f]{40}', ref):
                raise UpdateError('REF must be an exact 40-digit commit')
            if version and dep not in ('xxhash', 'monocypher'):
                raise UpdateError('%s has no versioned tags: use REF' % dep)
            url = GIT[dep][0]
            tag = ('v' if dep == 'xxhash' else '') + version if version else None
            commit = checkout(url, ref or tag, Path(tmp) / dep)
            if ref and commit != ref:
                raise UpdateError('checkout did not resolve the requested commit')
            stage = git_files(dep, Path(tmp) / dep)
            label = 'commit `%s`' % commit
            if version:
                label += ' (%s)' % version
        elif dep == 'miniz':
            if ref or not version:
                raise UpdateError('miniz needs VERSION, not REF')
            stage, label, digest = miniz(version)
            desc = row(dep, text)[2][2].strip()
            desc = re.sub(r'miniz-[0-9A-Za-z.+_-]+\.zip', 'miniz-%s.zip' % version, desc)
            desc, count = re.subn(r'sha256 `[0-9a-f]{64}`', 'sha256 `%s`' % digest, desc)
            if count != 1:
                raise UpdateError('miniz pin description changed; update it manually')
            text = pin_row(dep, text, label, desc)
        elif dep == 'swagger-ui':
            if ref or not version:
                raise UpdateError('swagger-ui needs VERSION, not REF')
            stage, label = swagger(version)
        else:
            raise UpdateError('unknown dependency: ' + dep)
        if dep in GIT and pin(dep, PINS.read_text()) == commit and not version:
            # Preserve a recorded release label or commit subject on an exact rerun.
            label = row(dep, PINS.read_text())[2][3].strip()
        if dep != 'miniz':
            text = pin_row(dep, text, label)
        original = PINS.read_text()
        old_cells, new_cells = row(dep, original)[2], row(dep, text)[2]
        if (old_cells[2:4] == new_cells[2:4] and
                all((ROOT / p).read_bytes() == b if (ROOT / p).exists() else b is None
                    for p, b in stage.items())):
            # An exact rerun should not churn the date in the pin table.
            text = original
        stage[Path('third_party/README.md')] = text.encode()
        changed = {p: b for p, b in stage.items() if ((ROOT / p).read_bytes() if (ROOT / p).exists() else None) != b}
        for p, b in sorted(changed.items()):
            old = (ROOT / p).read_bytes() if (ROOT / p).exists() else None
            print('%s %s (%s -> %s bytes)' % ('delete' if b is None else 'add' if old is None else 'update', p,
                                               0 if old is None else len(old), 0 if b is None else len(b)))
            if old is not None and b is not None and p.suffix in ('.md', '.h', '.c', '.txt') and len(old) < 100000 and len(b) < 100000:
                diff = difflib.unified_diff(old.decode(errors='replace').splitlines(), b.decode(errors='replace').splitlines(),
                                            'old/' + str(p), 'new/' + str(p), lineterm='')
                for line in list(diff)[:80]:
                    print('  ' + line)
        if not changed:
            print('%s: already matches upstream' % dep)
            return
        if not apply:
            print('preview only; rerun with APPLY=1 to apply, then review git diff and run make verify')
            return
        if (ROOT / '.git').exists():
            names = [str(p) for p in changed]
            dirty = run('git', 'status', '--porcelain', '--', *names, cwd=ROOT)
            if dirty:
                raise UpdateError('refusing to overwrite local changes:\n' + dirty.decode().strip())
        for p, b in changed.items():
            path = ROOT / p
            if b is None:
                path.unlink()
            else:
                write_atomic(path, b)
        print('applied %s; inspect git diff and run make verify before committing' % dep)
        if dep == 'lmdb':
            print('review the page-0 salt space at byte 1024 (tests/core/crypto.c)')
        if dep == 'xxhash':
            print('review the on-disk hash format and run tests/core/hash.c')


def check():
    text = PINS.read_text()
    for dep, (url, branch) in GIT.items():
        try:
            if branch:
                latest = git_head(url, branch)
                label = 'HEAD' if branch == 'HEAD' else branch
            else:
                label = api('https://api.github.com/repos/%s/releases/latest' % RELEASE[dep])['tag_name']
                latest = git_tag(url, label)
            current = pin(dep, text)
            print('%-11s %s %s -> %s%s' % (dep, label, current[:12], latest[:12], ' (up to date)' if current == latest else ' (review)'))
            if current != latest:
                option = 'VERSION=%s' % label if dep == 'monocypher' else 'REF=%s' % latest
                print('  make deps-update DEP=%s %s    # preview; add APPLY=1 to update' % (dep, option))
        except (UpdateError, OSError, KeyError, ValueError) as e:
            print('%-11s check failed: %s' % (dep, e))
            raise
    for dep in ('miniz', 'swagger-ui'):
        if dep == 'miniz':
            latest = api('https://api.github.com/repos/richgel999/miniz/releases/latest')['tag_name']
        else:
            latest = api('https://registry.npmjs.org/swagger-ui-dist/latest')['version']
        current = pin(dep, text)
        print('%-11s %s -> %s%s' % (dep, current, latest, ' (up to date)' if current == latest else ' (review)'))
        if current != latest:
            print('  make deps-update DEP=%s VERSION=%s    # preview; add APPLY=1 to update' % (dep, latest))
    print('To preview a pin again: make deps-update DEP=swagger-ui VERSION=%s; to apply: add APPLY=1' % pin('swagger-ui', text))


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument('dep', nargs='?', default='check', choices=['check', *GIT, 'miniz', 'swagger-ui'])
    ap.add_argument('--ref', help='full Git commit (git-based dependencies)')
    ap.add_argument('--version', help='release version (miniz, Monocypher, xxHash, Swagger UI)')
    ap.add_argument('--apply', action='store_true', help='copy previewed files and update pin')
    a = ap.parse_args()
    if a.dep == 'check':
        if a.ref or a.version or a.apply:
            ap.error('choose DEP to update a dependency')
        check()
    else:
        if a.version and not re.fullmatch(r'[0-9]+(?:\.[0-9]+){1,3}(?:[-+][A-Za-z0-9._-]+)?', a.version):
            ap.error('VERSION must be a release version, not a path or URL')
        update(a.dep, a.ref, a.version, a.apply)


if __name__ == '__main__':
    try:
        main()
    except (UpdateError, OSError, KeyError, ValueError, urllib.error.URLError, zipfile.BadZipFile, tarfile.TarError) as e:
        sys.exit('deps-update: %s' % e)
