#!/bin/bash
# usage: check_bench.sh [cipher]  (LGD in the environment, see guard_lgd.sh)  every scenario of examples/bench/ at a small size (also with the built-in cipher if given)
cd "$(dirname "$0")/.." || exit 1
cipher=$1; rc=0
set -- "--shape chain" "--shape random --degree 3" "--shape hub" "--scenario concurrent" "--scenario values" "--scenario claims"
[ -n "$cipher" ] && set -- "$@" "--shape chain --cipher builtin"
for s in "$@"; do python3 examples/bench/bench.py --smoke --lgd "$LGD" $s >/dev/null || rc=1; done
exit $rc
