# Contributing

Everything is built with `make` and a C99 compiler (`cc` by default; when cross-compiling, set `CC` for the target and `AR` for its archiver if needed; `zig cc` automatically selects the same Zig executable's `ar` unless `AR` is supplied to make; `HOSTCC` builds the `embed` tool on the host and defaults to native `cc`). The library and server build with GCC or clang.

## Build

| Command | What it does |
|---|---|
| `make` | Build the server, `build/lgd` (and the core library it links). No LTO, so it builds quickly. `lgd --version` prints `lto=off`. |
| `make build/liblg-core.a` | Build only the core library (what `lgd` links; the tests link `liblg-core-test.a`, the same with an LMDB that does not wait for the disk, see [How tests are layered](#how-tests-are-layered)). |
| `make install` | Install `lgd` to `$(PREFIX)/bin` (default `/usr/local`; honors `DESTDIR`). |
| `make deps-audit` | Collect OSV and GitHub advisory evidence for the six vendored pins (network, no edits; never a security clearance). See [third_party/README.md](../third_party/README.md#advisory-review). |
| `make deps-update` | Check vendored upstream pins (network, no edits); preview an explicit `DEP` and `REF`/`VERSION`, then add `APPLY=1` to copy verified files and update the pin. See [third_party/README.md](../third_party/README.md#updating). |
| `make release` | Build `build-lto/lgd` with LTO (also `LTO=1` on any target). LTO builds live in their own directory, so they and the everyday `build/` never rebuild each other. Use this for benchmarks and releases; `make LTO=1 check-http` tests the optimized binary. |
| `make DOCS=0 build/lgd` | Leave out the embedded `/openapi.json` and `/docs/` page. |
| `make UI=0 build/lgd` | Leave out the embedded web pages (`/inspect/`, `/admin/`, `/audit/`). |

For a cross-build, use a separate `B=` for each target: never mix its objects with native `build/` or another target. For example:

```sh
make B=build/x86 CC='zig cc -target x86-linux'
make B=build/arm CC='zig cc -target arm-linux'
make B=build/freebsd CC='zig cc -target x86_64-freebsd'
```

The same pattern works for Zig's `x86_64-openbsd` and `x86_64-netbsd` targets. `zig cc` selects the matching `zig ar` unless you pass `AR=` to make; `HOSTCC` defaults to the build host's `cc` for the embedded assets. LMDB's locking backend follows the target compiler, not the build host. See ([platform status](KNOWN_GAPS.md#platforms)).

Cross-compilation only checks that the target binaries compile and link. `make verify` **runs** those binaries and needs a compatible host (or a working emulator); run it on a compatible host to claim a runtime pass. Both reported 32-bit Linux gates passed.

On macOS, Apple clang accepts a deployment target separately from the SDK used to build. For an **opt-in** 10.12-targeted build against an installed newer SDK:

```sh
MACOSX_DEPLOYMENT_TARGET=10.12 SDKROOT=/path/to/MacOSX14.sdk make
```

The Makefile tracks both variables so changing either rebuilds the binary and its objects. A load command advertising 10.12 does **not** prove it runs there: Apple's OFD `fcntl` commands were private in 10.12 and have not been runtime-tested with lgd on that release. The normal build has no overridden deployment target.

## Test

| Command | What it runs | About |
|---|---|---|
| `make check` | `docs-check` (`gen_docs.py --check` and the link checker), `check-c` (every C test and the examples), `check-layers` (the headers of `core/` that `glue/`, `lgd/`, `syncd/` and `server/` may include), `check-jsb`, `check-ui`, `check-globals`, `check-errno`, `check-sprintf` (no `sprintf`/`vsprintf`, which macOS deprecates) and `check-spelling` (American English, not British, in text and in file and directory names: `color`, `neighbor`, `organize`). | 30 s with `make -j4 check` |
| `make check-ui` | The web UI's DOM-free logic under `node:test` (`tests/ui`); part of `make check`; skipped with a note without a Node new enough ([below](#node-and-the-browser-tests-packages)), and `make verify` names the skip in its last line. | 6 s |
| `make check-ui-browser` | Browser smoke test of the UI with Playwright and axe-core, once `make browser-deps` has installed them; see [below](#web-ui-tests-and-source). | |
| `make check-http` | The Python black-box suite in `tests/http` against a real `build/lgd`, including contract validation of every response against `docs/openapi.json` (`LG_TEST_CONTRACT=0` turns it off for debugging). Needs `python3` and `jsonschema` (`pip install -r tests/requirements.txt`). | 12 s |
| `make check-netdemo` | The network demo ([examples/netdemo](../examples/netdemo/README.md)) end to end on the network of seed 1: the graph lgd builds must equal the same crawl done in memory, twice over, with the retry, the error, the lease touches and the spoofed gateway in it. |
| `make check-fsdemo` | The file triage demo ([examples/fsdemo](../examples/fsdemo/README.md)) end to end on the collections of seed 1: each collection's graph must equal the same crawl done in memory, over a first and a second submission, with the limits, the depth bound, the odd names, the deleted file, the re-run and the resubmission in it. Parts that need 7z, the Sleuth Kit, pdftotext, mke2fs or debugfs are skipped where those are missing, and `make verify` names them in its last line. | 10 s |
| `make check-bench` | Every scenario of `examples/bench/` ([PERFORMANCE.md](PERFORMANCE.md)) at a small size (graph on three shapes, concurrent, values, claims): checks that every answer and count is what the data implies; says nothing about speed. Fails if an `lgd` outlives it. Part of `make verify`, not of `make check`. | 10 s |
| `make check-minimal` | Builds `DOCS=0 UI=0 ENCRYPT=none` in `build/minimal` (kept between runs, so only what changed is rebuilt), which must compile with no warning, and runs `check-http` against it (the tests skip what the build lacks). Part of `make verify`, not of `make check`. | 40 s |
| `make bench` | Opt-in measurements (scenarios `graph`, `concurrent`, `values`, `claims`). Pass options with `BENCH_ARGS=`. It always builds with LTO (in `build-lto/`), so the numbers are worth quoting. | minutes |
| `make sanitize` | The C tests (and the embedding example) rebuilt with ASan and UBSan, and `check-fuzz` (each fuzz target replayed over its saved inputs, [below](#fuzzing)); the fault scenarios run half their trials (`SAN_FAULT_ARGS`, `-k` in `tests/core/fault.c`), chosen so that each pair of injected call and error still runs once where a scenario has redo trials, while `make check` runs them all. Must be warning-free, like every build: first-party code compiles with `-Werror` (`make WERROR=` builds through warnings), and a change of compiler or flags recompiles everything. `make -j4 sanitize`. | |
| `make fuzz` | Coverage-guided fuzzing of the HTTP request parser, the JSON reader and writer, deflate, job writes, LGQL queries, dump restore and export import with libFuzzer, `FUZZ_SECONDS` (60) per target, side by side under `make -j`; needs clang (`FUZZ_CC`). Not a gate; see [below](#fuzzing). | 1 min with `-j` |
| `make verify` | The one gate: every lane above and `sanitize`, stopping at the first failure (the list is in `tools/verify.sh`), in two phases on all available cores: first `sanitize` and `check`, which keep the CPU busy, then the lanes that run servers and browsers, so that their waits and deadlines are not measured on a machine the C tests load. `check-ui-browser` runs when what it needs is installed (`make browser-deps`), and without a Node new enough both UI lanes are skipped; a skip is noted at the start with its reason and named again in the last line ("all gates passed, skipped: ..."). `LG_REQUIRE_BROWSER=1` makes skipping the browser lane a failure, for CI. Each lane keeps its own scratch directories and sockets and fails if an `lgd` it started outlives it, so they overlap safely. Run it alone. | Measured with `make -j4 verify`: 4 min in one Linux VM; 30 min on an older Intel macOS 26 host (browser and some fsdemo parts skipped). Times vary by machine; macOS ASan forks are costly. |
| `make quick` | The light tests only (every C test except the fault, alloc, http, splice, req, lgqlops and index ones, the docs and UI checks, and the black-box modules that are not slow), and only those whose inputs changed since they last passed. Normal lane only. For the edit-and-rerun loop; not a gate. | 30 s cold, 3 s warm |
| `make changed` | Everything `make verify` runs except the browser, demo, bench and minimal lanes, in both normal and sanitizer lanes, with the same skipping. Run it before `make verify` to find failures early. Not a gate. | 3 min cold, 5 s warm |
| `make run-<name>` | One C test, for example `make run-claim`. Test names are in `UNIT_TESTS` and `RUN_NAMES` in the Makefile; the long ones (`alloc`, `http`, the fault scenarios) run in pieces, for example `make run-http-2`, and take `-s K -n N` (shard K of N) directly. | |

On FreeBSD 15.2 with GCC, the ASan runtime refused to start while ASLR was enabled, even for a non-PIE executable. Run `gmake CC=gcc MATH_LIBS='-lm -lexecinfo' SAN_RUN='proccontrol -m aslr -s disable' verify` to disable ASLR only for sanitized test processes (including fuzz-corpus replays), not for normal tests or `lgd`. The wrapper is opt-in and runs on the host; it is not part of cross-compilation. FreeBSD currently needs the separate `libexecinfo` link flag for fault-injection backtraces; `MATH_LIBS` places it after the test archives.
That sanitizer workaround does not fix the separate LMDB lock failure observed on the FreeBSD 15.2 VM: `jobrace` can fail when FreeBSD cannot resolve a process-shared mutex after its original opener exits. FreeBSD is not currently a passing `verify` target; no test is disabled for it.

`make -jN check` overlaps the C tests; they use scratch directories and do not share state. `check-http` runs test modules in parallel: `HTTP_JOBS` (default: the CPU count; `HTTP_JOBS=1` runs serially with the normal output), `HTTP_TIMEOUT` (seconds per module, default 300), `HTTP_ARGS` (arguments passed through to `unittest discover`, for example `HTTP_ARGS="-k priority"`), `HTTP_TAIL` (lines of failing output to show). It fails if any `lgd` process outlives the run.

`quick` and `changed` skip a step when a hash of everything it reads (a C test: its linked binary, so editing one library file reruns only the tests that link it; an HTTP module: `lgd`, the spec, its test files and any file its `# stamp-inputs:` line names; docs and UI: their files) is what it was the last time that step passed. The hash is written only on a pass, so a failing step reruns until it is fixed. `FORCE_RUN=1` reruns everything; `rm -rf build/stamps` forgets what passed. `make verify` never uses stamps. A change to `lgd` reruns every HTTP module, since the suite does not record which routes each module exercises.

Before sending a change, run `make verify`; for anything touching performance-sensitive code or build flags, also one `make release` then `make LTO=1 check-http`. (A docs-only change needs only `make docs-check`, plus the `test_quickstart` module of `check-http` if it touches QUICKSTART.md, which that module replays; a UI-only one needs `make check-ui`.)

### How tests are layered

- `tests/core/*.c`: call `liblg` directly (jobs, graph, ingest, LGQL, claim, delta, dump, usage, the `lg_req*` request layer). They are the fast, precise layer; a new library feature gets a test here first. `fault.c` injects allocation and I/O failures (`-s <scenario>` runs one; `make check` runs each scenario as its own `fault-<scenario>` target, listed in `FAULT_SCN` in the Makefile). `openrace.c` acts inside the windows of a job open (deletes and re-creates the job there) through a test-only hook; both build against the fault-injection lane (`FI_TESTS`).
- No C test waits for the disk, since no test can observe durability (that takes a power cut). The test binaries link `tests/core/nosync.c`, which makes `fdatasync`, `fsync` and macOS's `fcntl(F_FULLFSYNC)` return at once, and an LMDB built with `-DMDB_DSYNC=0`, so its meta pages are not written synchronously. The calls still run, and fault injection works at the db layer, not on them. `lgd`, and so the black-box suite, flushes for real.
- `tests/glue` and `tests/server`: the JSON and parameter layer, and the generic HTTP server, tested on their own. They link no core code (what they test includes only the core's error header and the header-only `jwalk.h`).
- `tests/syncd`: the flush helper.
- `tests/http/*.py`: black-box tests over a real `lgd` (`lgserver.py` starts it on a unix socket in a temp directory). `contract.py` validates every response against `docs/openapi.json`, so a response that drifts from the spec fails here.
- `tests/jsb_cmp_fuzz.py`: a differential fuzz of `jsb_cmp` against exact references.
- `tests/fuzz/`: libFuzzer targets for the parts that read untrusted bytes, with their saved inputs ([Fuzzing](#fuzzing)).
- `tests/http/test_query_oracle.py`: a differential fuzz of LGQL answers (ad hoc, as of a `stop`, and streamed over a window) against a brute-force model, on random small graphs built over several writes. Seeded: a failure names the seed, job and query that reproduce it; `LG_ORACLE_SEEDS=200` runs a longer sweep than the default 15.

New behavior needs a test at the lowest layer that can express it, plus an HTTP test when it changes a route.

### Fuzzing

`tests/fuzz/` holds a libFuzzer target for each part of lgd that reads untrusted bytes, each a file defining `LLVMFuzzerTestOneInput`:

- `http`: the HTTP server, from the raw bytes of one connection (pipelined requests included) to a handler and back, through the child's own connection loop over a socketpair. The routes read path parameters, the query, headers and bodies (fixed, chunked, over a route's limit) and stream a compressed answer; the limits are small, so short inputs reach the 413, 414 and 431 paths.
- `json`: the glue's JSON reader (request bodies) and writer (answers). The first byte of an input picks the read size, whole or head-only reading, spooling and the nesting limit (the file says how). A body the reader accepts must come back as the same jsb when written as JSON and read again.
- `zc`: the deflate behind compressed request bodies, responses and stored values (`core/zc.c` on the vendored miniz). The first byte picks the framing and how many bytes are fed and how much room is given per call. Any bytes must inflate to one of its three outcomes without fault, and never take or write more than they were given; the same bytes compressed must inflate back to themselves. `zc` refuses any stream that outgrows deflate's largest ratio (1032:1, plus one window), and the corpus keeps one that would otherwise expand without bound.
- `ingest`: a job write's body, read as lgd reads it and applied by `lg_ingest` (and its data-only and task-result forms) to a small seeded graph, through the merges and splices below it. Each input runs in a write that is rolled back, so every input meets the same graph. A refusal must carry one of ingest's codes and a message saying why, and must write nothing. A body that was taken must read back, and taking it a second time may fail only on a `$updateID`. The file lists the seeded ids for writing seeds that name them, and `LG_FUZZ_VERBOSE=1` prints each input's outcome. `tests/fuzz/ingest.dict` holds the names libFuzzer splices in.
- `lgql`: an LGQL query (and a filter after a NUL), compiled as a flow's or a job's query, with lgd's limits or tight ones (the first byte picks), and matched on a small graph built over several writes, as of each position in its history. A refusal must be `PARSE` or `LIMIT` with a message and an offset inside the text. A query that compiles is checked against itself, not against a model (that is `tests/http/test_query_oracle.py`): the indexed search and the full scan find the same matches as of each position, every match holds where it was found and its edges join the nodes beside them, the whole stream and a scan seeded with every id find what the search does, and the stream of each transaction has every match that transaction made. Each run has a step budget, and one that runs out is not compared. `LG_FUZZ_VERBOSE=1` prints each input's outcome and match counts; `tests/fuzz/lgql.dict` holds the tokens.

- `restore`: a JSON dump passed through the glue's JSON reader to log-faithful restore in a fresh scratch job. An invalid document may not publish a job; a valid one must dump to a document that can be restored and dumped identically, apart from the job ID. The seeds include a complete small log; mutate them to reach ID, splice and trailer checks.
- `import`: a JSON export passed through the same reader to two-pass import in a fresh graph. A refusal must leave the log and transaction position unchanged; success must leave readable entities and properties. A small chunk size makes even short inputs exercise transaction splits.

Each has a corpus in `tests/fuzz/corpus/<target>`: seeds, and every input that once found a fault. `make check-fuzz`, part of `make sanitize` and so of `make verify`, links each target with `tests/fuzz/replay.c` instead of libFuzzer, using any compiler, and runs it over its corpus under ASan and UBSan in a few seconds.

`make fuzz` builds the targets with clang's libFuzzer (`FUZZ_CC`, default `clang`; no extra package beyond clang's own runtime) and fuzzes each for `FUZZ_SECONDS` (default 60): `make -j fuzz` runs the targets at once, `make fuzz-<target>` one alone, with `FUZZ_ARGS` for more libFuzzer options (`-jobs=4`, `-max_len=65536`). What it learns is kept in `build/fuzz/<target>/corpus` and reused by the next run. A failure stops it and leaves the input as `build/fuzz/<target>/crash-<hash>` (or `leak-`, `timeout-`). To deal with one:

1. Reproduce it: `build/fuzz_<target> build/fuzz/<target>/crash-<hash>` runs that input alone (`-minimize_crash=1 -runs=10000` shrinks it first), and `build/replay_<target>` does the same without libFuzzer.
2. Fix the bug, with a test in the target's own suite (`tests/server`, `tests/glue`) where it fits.
3. Copy the input into `tests/fuzz/corpus/<target>/` under a name that says what it found, so `check-fuzz` runs it from then on.

Do not commit the whole learned corpus; to grow the seeds, `build/fuzz_<target> -merge=1 <new dir> tests/fuzz/corpus/<target> build/fuzz/<target>/corpus` keeps only inputs that add coverage. A new target is a `tests/fuzz/<target>.c`, an entry in `FUZZ_TARGETS` with its `fuzz_<target>_SRC`, `_DEPS` and `_LIBS` in the Makefile (and `_SAN`, `_CORE` and `_ARGS` for a target on the whole core, as `ingest` and `lgql` are), and a few seeds.

### Web UI: tests and source

| Command | What it covers |
|---|---|
| `make check-ui` | The logic with no DOM (`tests/ui/*.test.mjs`, `node:test`): the client copy of a job (apply, deletes, reset, paging, view filtering and cap), LGQL result handling, colors, hit testing, viewport math, theme storage, the API client, the layout worker in a sandbox, the admin view's pure logic (bounded history, CPU share, ring-to-series conversion, adapter ordering, sorting, job-row change tracking), and the audit view's (filters and hash round trip, durations, cutting a delta to a result's txn range). Part of `make check`; skipped with a note when `node` is not installed. |
| `make check-http` | `tests/http/test_ui.py`: `/inspect/`, `/admin/`, `/audit/` and every file they reference are served with the right types and validators, `/inspect`, `/admin` and `/audit` redirect, `--serve` with one of the pages left out gives 404 for that page only. |
| `make check-ui-browser` | Starts `lgd` and drives the UI in a real browser through [Playwright](https://playwright.dev): selecting a job, clicking, LGQL, filters, keyboard, dragging, polling, the details panel keeping its scroll position across updates, errors, dark mode, blocked storage, and console errors, then the admin view: tiles, sorting, filtering, pause and resume, the bucket window, hover tooltips, dark mode, opening a job from the table, and an error from the server, then the audit view: the table of results, Changes, filters from a click, the hash and the record lookup, Load more, a missing job, and the inspector's Record and Meta views (colors per adapter, the legend filter, pinning, the address and history) and their links, and last an [accessibility](ACCESSIBILITY.md) check of every page in both themes with axe-core (WCAG 2.2 AA). `LG_SHOTS=/dir` also writes screenshots there. Needs the packages and a browser; see [below](#node-and-the-browser-tests-packages). `BROWSER=firefox` or `webkit` picks another browser. |

#### Node and the browser test's packages

The build never needs Node. The UI tests do, and the browser test also needs `playwright-core` and `axe-core`. All of it is pinned, so a new Node or a new axe rule arrives as a commit and not in the middle of an unrelated change. If you change `ui/`, run once:

```
make browser-deps
```

This needs the network, and does three things:

1. It fetches the official Node build named in `tools/node.pin` (the current LTS, about 60 MB) for Linux or macOS on x64 or arm64. The download is checked against the SHA-256 pinned there, and unpacked into `~/.cache/lg` (`LG_CACHE` moves it), shared by every checkout. `LG_NODE_MIRROR` fetches from a mirror with nodejs.org's `dist` layout, or a `file://` path, instead of `https://nodejs.org/dist`; the checksum must still match. Make then uses that Node for the UI tests; `NODE` overrides it. On another platform, or a Linux older than glibc 2.28 or on musl, it uses a `node` on PATH, which must be at least the `min` in the pin file.
2. It installs the two packages (about 18 MB) into `tests/ui/browser/node_modules`, which git ignores, with that Node's npm. npm checks them against the lockfile's hashes and runs no install scripts.
3. It checks that a browser starts. It does not download one: if none is found it prints the command, which fetches Playwright's Chromium (about 150 MB) into `~/.cache/ms-playwright`, shared by every checkout.

`make verify` and the check targets never fetch anything. Without a Node new enough, `make check-ui` and `make check-ui-browser` are skipped with the reason; without the packages or a browser, `make check-ui-browser` is. `make verify` names any skip in its last line. To use packages installed elsewhere, set `LG_PLAYWRIGHT` to the directory that holds their `node_modules`.

To bump a package, edit `tests/ui/browser/package.json`, run `npm install --ignore-scripts` in that directory, and commit both files. To bump Node, follow the steps at the top of `tools/node.pin`.

To watch the inspect view update by eye, `python3 examples/netdemo/demo.py --open --slow 0.3` starts a scratch `lgd`, opens the demo's view page in a browser and has nine adapters map a synthetic network while you watch; its links open the inspector and the audit page on the same job, where the graph grows as the adapters work. It keeps serving until Ctrl-C ([examples/netdemo](../examples/netdemo/README.md)). `python3 examples/fsdemo/demo.py --open --slow 0.2` does the same for the file triage demo, one job per collection ([examples/fsdemo](../examples/fsdemo/README.md)).

### Source

The source is in `ui/`, one file per concern; the Makefile embeds every `ui/*.js`, so a new module needs no build change. `tools/embed.c` compiles the files into `lgd`, like the docs. The inspect, admin and audit pages each have an HTML file and an `-app.js` wiring file; the pages share `page.js` (the element lookup, storage and theme button), `dom.js`, `poller.js`, `theme.js`, `clock.js` (the local or UTC choice and every time format), `api.js` and `panel.js`, and none loads the others' code.

The layout physics is our own, in `ui/force.js`, running in a Web Worker (`ui/layout-worker.js`): Barnes-Hut many-body repulsion, link springs and gravity, plus a spin remover so a held hub does not turn the whole graph. It is written on flat typed arrays with the quadtree stored as arrays of cells, so a tick allocates nothing, which matters at 10,000 nodes and above. The worker steps it at a fixed 60 ticks a second whatever the graph size, so dragging, letting go and growth move at the same speed on 100 nodes and on 5,000; a graph whose tick takes longer simply runs as fast as it can. The admin charts are hand-drawn on canvas.

## Docs

`docs/openapi.json` is the single source for the route reference. Hand-written pages contain regions between `<!-- BEGIN GENERATED: name -->` and `<!-- END GENERATED: name -->`; do not edit inside them. The loop:

1. Edit `docs/openapi.json` (every operation needs `x-lg-audience`, and `x-lg-old-path` if it replaces an old route).
2. `make docs` regenerates the generated regions: the route reference in `docs/API.md`, the audience table in `SECURITY.md`, the old-to-new route table in `MIGRATING.md` and the example in `INTERNALS.md` (`tools/gen_docs.py`).
3. `make docs-check` (part of `make check`) fails with a one-line hint if you forgot, and also checks that every relative link and anchor in `README.md` and `docs/*.md` resolves (`tools/check_links.py`).

When you change behavior, change the spec and the hand-written pages that describe it in the same change. [docs/README.md](README.md) is the index of pages.

## Conventions

- Match the surrounding code. Comments say why, not what.
- One error currency: everything above the storage engine (`db*.c`) returns `lg_err_t` (`core/lg_error.h`) and never an errno value or a storage-engine code. A call that gets a raw code from libc or the engine translates it on the spot (`lg_err_from_raw`, `lg_err_raise`; `core/lg_error_int.h`); a miss is `LG_E_NOT_FOUND`; "the map is full, grow and redo" is `LG_E_AGAIN`. Pointer-returning calls return NULL and say why through `lg_graph_txn_error` / `lg_graph_txn_last_error`. `make check-errno` enforces it.
- Layering: the library (`core/`) never depends on the server layers, and the server (`server/`) never depends on the core; see [ARCHITECTURE.md](ARCHITECTURE.md).
- `third_party/` holds code copied from elsewhere, with provenance in `NOTICE`. Do not edit it casually.
- The on-disk format is versioned (`LG_FORMAT_VERSION`); changing key order or encoding requires bumping it. `tests/core/hash.c`, `valcmp.c` and `uic.c` pin the encodings.
- The dump and export documents are versioned on their own (`LG_DUMP_VERSION` in `core/dump.h`, `LG_EXPORT_VERSION` in `core/export.h`; bare integer literals the tests splice into their documents with `LG_STR`, `core/stringify.h`): bump one with its header's `version` enum in `docs/openapi.json` (`DumpHeader`, `ExportHeader`) when that layout changes.
- Never leave a `core.*` file or a stray `lgd` process behind; `check-http` fails on the latter.
