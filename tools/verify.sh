#!/bin/bash
# Every gate, stopping at the first failure (make verify). Args: the make command, the build directory.
#   1. the build directory's lgd and every test binary, both lanes, brought up to date (make binaries), which must print no
#      warning and no error (make's own notices aside). The build shows as it goes; a warning fails the gate with just the
#      offending lines, the whole output kept in the build directory. No forced rebuild: first-party code compiles with -Werror and everything compiled depends on the
#      compiler and its flags (CC_FLAGS in the Makefile), so every object that exists was built clean with the current ones
#   2. what keeps the CPU busy, in one `make -j`: sanitize (ASan/UBSan) and check (C tests, examples, jsb, docs, UI logic,
#      globals, errno)
#   3. what runs servers and browsers, in one `make -j` once the C tests are done, so that their waits and deadlines are not
#      measured on a machine the C tests load: check-http, check-netdemo, check-fsdemo, check-bench, check-minimal (the DOCS=0 UI=0
#      ENCRYPT=none build), and check-ui-browser when what it needs is there (make browser-deps; LG_PLAYWRIGHT for another
#      place), skipped with the reason otherwise. Without a node new enough (NODE, tools/node.sh), check-ui and check-ui-browser are skipped.
#      check-fsdemo runs without the tools some of its adapters need (7z, the Sleuth Kit, ...), and what it leaves out counts as a skip. The skips are
#      named at the start and again in the last line, so a pass that left something out says so. LG_REQUIRE_BROWSER=1 makes
#      a skip of check-ui-browser a failure (for CI). Each lane has its own scratch directories and sockets and its own guard against a stray
#      lgd, so they overlap safely.
#   4. no core file left behind
# VERIFY_JOBS sets the job slots; the default is the CPU count (tools/ncpu.sh). Under an outer `make -jN` the inner makes share
# its slots instead. HTTP_JOBS (default: half of them, 2 at least) is the
# number of test modules each check-http runs at once.
set -e -o pipefail
make=$1; b=$2
jobs=${VERIFY_JOBS:-$("$(dirname "$0")/ncpu.sh")}
case $MAKEFLAGS in *jobserver*) j= ;; *) j=-j$jobs ;; esac
mkdir -p "$b"; log=$b/verify-build.log
echo "verify: 1/3 building (make binaries)"
$make $j binaries 2>&1 | tee "$log" || { echo "verify: build failed (log kept in $log)" >&2; exit 1; }
w=$(grep -v '^make' "$log" | grep -iE 'warning|error:|\*\*\*' || true)   # make's own notices (an outer -j) are not ours
[ -z "$w" ] || { printf '%s\n' "$w" >&2; echo "verify: the build warned (log kept in $log)" >&2; exit 1; }
rm -f "$log"
echo "verify: build clean"
lanes="check-http check-netdemo check-fsdemo check-bench check-minimal"
skipped=
if ! why=$(tools/node.sh check "${NODE:-node}"); then skipped="check-ui check-ui-browser ($why)"
elif why=$("${NODE:-node}" tests/ui/browser.mjs --probe "${BROWSER:-chromium}" 2>&1); then lanes="$lanes check-ui-browser"
else skipped="check-ui-browser (${why:-the browser test cannot run})"; fi
[ -z "$skipped" ] || [ "$LG_REQUIRE_BROWSER" != 1 ] || { echo "verify: LG_REQUIRE_BROWSER=1 but would skip $skipped" >&2; exit 1; }
# the file triage demo runs without the tools it can use; what it leaves out here is named like a skipped lane
fs=$(python3 examples/fsdemo/test_fsdemo.py --probe)
[ -z "$fs" ] || skipped="${skipped:+$skipped, }check-fsdemo parts ($fs)"
[ -z "$skipped" ] || echo "verify: skipping $skipped"
# check-http and check-minimal's check-http overlap, so each gets half the slots
export HTTP_JOBS=${HTTP_JOBS:-$(( jobs > 3 ? jobs / 2 : 2 ))}
echo "verify: 2/3 C tests (sanitize check)"
$make $j sanitize check
echo "verify: 3/3 servers and browsers ($lanes)"
$make $j $lanes
echo "verify: all gates passed${skipped:+, skipped: $skipped}"
if ls core.* >/dev/null 2>&1; then echo "verify: core files present" >&2; exit 1; fi
