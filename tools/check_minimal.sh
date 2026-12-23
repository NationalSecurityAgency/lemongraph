#!/bin/bash
# A build without docs, UI and cipher must compile with no warning and pass the black-box suite (which skips what the build lacks).
# Args: the make command, the build directory to use. It is kept, like build/, so a run rebuilds only what changed: first-party
# code compiles with -Werror and a change of compiler or flags recompiles everything (CC_FLAGS in the Makefile).
set -e
make=$1; b=$2
opts="DOCS=0 UI=0 ENCRYPT=none"
log=$b.log
trap 'rm -f "$log"' EXIT
case $MAKEFLAGS in *jobserver*) j= ;; *) j=-j$("$(dirname "$0")/ncpu.sh") ;; esac   # under make verify, share its job slots
$make $j B="$b" $opts "$b/lgd" >"$log" 2>&1 || { cat "$log"; echo "check-minimal: build failed" >&2; exit 1; }
w=$(grep -v '^make' "$log" | grep -ciE 'warning|error:|\*\*\*' || true)   # make's own jobserver notice is not ours
[ "$w" = 0 ] || { cat "$log"; echo "check-minimal: $w warnings" >&2; exit 1; }
$make B="$b" $opts check-http
