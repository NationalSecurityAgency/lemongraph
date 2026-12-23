#!/bin/sh
# Web UI logic tests (tests/ui/*.test.mjs, node:test, no DOM). Environment from the Makefile: NODE. Skipped with a note when there
# is no node new enough (tools/node.sh; make verify names the skip again in its last line).
node=${NODE:-node}
cd "$(dirname "$0")/.." || exit 1
why=$(tools/node.sh check "$node") || { echo "check-ui: skipped ($why)"; exit 0; }
out=$(mktemp "${TMPDIR:-/tmp}/lg.XXXXXX")
if "$node" --test tests/ui/*.test.mjs >"$out" 2>&1; then
	echo "check-ui: ok ($(grep -m1 '^ℹ tests' "$out" | tr -dc 0-9) tests)"
	rm -f "$out"
else
	cat "$out"; rm -f "$out"; exit 1
fi
