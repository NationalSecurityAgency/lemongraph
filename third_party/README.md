# Vendored code

Everything here is copied unmodified from upstream (our own source never goes in `third_party/`; report upstream bugs, do not patch). The directories carry no pin files, so they stay exactly as upstream ships them. This page is the one place that records where each copy came from; the copyright and licence notices are in [NOTICE](../NOTICE).

| Directory | Upstream | Pin | Fetched | Licence |
|---|---|---|---|---|
| `jsb/` | https://github.com/nwpierce/jsb (all files except `.gitignore`) | commit `0e2278456d0237d997ac570335e829cc11e5cf08` | 2026-12-21 | public domain |
| `lmdb/` | https://github.com/LMDB/lmdb, `libraries/liblmdb` (`mdb.c`, `midl.c`, `midl.h`, `lmdb.h`, `LICENSE`, `COPYRIGHT`), branch `mdb.RE/1.0` | commit `4865523ff0e1514d26a675d9cfd1d3a4b2b6c4c3` | 2026-11-30 | OpenLDAP Public License 2.8 |
| `miniz/` | https://github.com/richgel999/miniz, the release asset `miniz-3.1.2.zip` (sha256 `f0446d863f9c19926ad9483c523fdc42e42b8d4a6a431d27e09d49c79a140d9a`: the amalgamated `miniz.c` and `miniz.h`, and `LICENSE`) | tag `3.1.2` (commit `77d0dce8627735138c51770d1799a1ef48f2117d`) | 2026-12-14 | MIT |
| `monocypher/` | https://github.com/LoupVaillant/Monocypher (`monocypher.c`, `monocypher.h`, `LICENCE.md`) | commit `ab2b16dd619ad5f6979a4fbe69cfa324a6fcc35f` (4.0.3) | 2026-12-02 | 2-clause BSD or CC-0 |
| `swagger-ui/` | swagger-ui-dist from the npm registry (`swagger-ui-bundle.js` and `swagger-ui.css`, each `gzip -9n` of the unmodified file, plus the package's `LICENSE`, `NOTICE` and `swagger-ui-bundle.js.LICENSE.txt`) | version `5.36.0` | 2026-12-16 | Apache 2.0 |
| `xxhash/` | https://github.com/Cyan4973/xxHash (`xxhash.h`, the single-header amalgamation, and `LICENSE`) | commit `2ec67caeb18ec15ae60c0853174331089acddfc0` (0.8.5) | 2026-11-18 | BSD 2-Clause |

The vendored LMDB source also remains unchanged: `patches/lmdb-macos-ofd.patch`
(OpenLDAP Public License 2.8) produces a build-only copy. That copy enables OFD
locking when compiled for macOS; on other targets its lock backend stays LMDB's
original one. The stock LMDB lock-format probe compiles the unmodified source.

`tests/core/hash_vectors.h` is copied from the xxHash pin's `tests/sanity_test_vectors.h`.
The pinned xxHash files are unchanged. At build time, `patches/xxhash-gcc-aarch64-unaligned.patch`
(BSD 2-Clause) makes `$(B)/xxhash.h` from the pinned header, replacing GCC AArch64's
aligned NEON load with the header's existing unaligned-safe NEON load. The generated
copy retains upstream's complete BSD 2-Clause notice and disclaimer; the patch
itself identifies the original author and license. Other targets use the same
algorithms and retain the same hash outputs.

## Updating

`make deps-update` checks the six upstream pins and prints update commands without changing the worktree. To preview one
exact upstream version or commit, run `make deps-update DEP=swagger-ui VERSION=5.36.0` or
`make deps-update DEP=lmdb REF=<40-digit-commit>`. Git-based jsb and LMDB use `REF`;
xxHash and Monocypher take `REF` or a release `VERSION`; miniz and Swagger UI take
`VERSION`. Add `APPLY=1` only after reviewing the preview: the tool verifies npm's
SHA-512 integrity, miniz's published SHA-256 or the resolved Git commit, copies only
that dependency's upstream files and license notices, and updates this table's pin
and date. It refuses to overwrite local changes. Normal builds never access the network.

Review `git diff`, run `make verify`, then commit. Upstream updates can change the
job format even when they compile: jsb's binary encoding, xxHash's stored string
hash (the updater checks that the selected vectors in `tests/core/hash_vectors.h`
still match upstream, and the build-only AArch64 NEON patch must be rebased or removed)
and LMDB's page-0 salt space at byte 1024 all need attention.

## Advisory review

`make deps-audit` is an **opt-in**, read-only release-time lookup. It queries OSV
for Swagger UI's pinned npm version and the other five pinned Git commits,
then lists published security advisories from each upstream GitHub repository.
`make deps-audit DEP=miniz` limits the lookup to one vendor. It uses the pins
above; it does not read installed system packages or test-only npm dependencies.
Exit 0 means these sources responded without a detected pin match, **not** that
vendored sources or the JavaScript inside the Swagger bundle are safe; exit 1
means a known match, and exit 2 means a failed source or an advisory whose
applicability needs manual review. Check upstream security notes and affected
code yourself, especially when OSV has no Git-commit coverage. Neither normal
builds nor `make verify` make network requests to run this report.
