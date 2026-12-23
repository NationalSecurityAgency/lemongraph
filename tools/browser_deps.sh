#!/bin/sh
# make browser-deps: what the UI tests need, all pinned, all opt-in (the build and make verify never fetch anything):
#   1. the Node in tools/node.pin, fetched into ~/.cache/lg and checked against its SHA-256 (tools/node.sh); where there is no
#      build for the platform, a node on PATH new enough is used instead
#   2. the browser test's packages, exactly the versions in tests/ui/browser/package-lock.json, checked against its hashes and
#      without running install scripts, into tests/ui/browser/node_modules (ignored by git), with that Node's npm
#   3. a check that a browser starts; it does not download one (about 150 MB, shared by every checkout), it says how
# Environment from the Makefile: BROWSER. LG_NODE_MIRROR and LG_CACHE: see tools/node.sh.
cd "$(dirname "$0")/.." || exit 1
tools/node.sh fetch; rc=$?
[ $rc = 0 ] || [ $rc = 2 ] || exit 1
node=$(tools/node.sh path)
why=$(tools/node.sh check "$node") || { echo "browser-deps: $why" >&2; exit 1; }
# npm and its #!/usr/bin/env node run on the same Node
case $node in */*) PATH=${node%/*}:$PATH; export PATH ;; esac
command -v npm >/dev/null 2>&1 || { echo "browser-deps: no npm next to $node" >&2; exit 1; }
npm ci --prefix tests/ui/browser --ignore-scripts --no-audit --no-fund || exit 1
LG_PLAYWRIGHT= "$node" tests/ui/browser.mjs --probe "${BROWSER:-chromium}" || exit 1
echo "browser-deps: ready with Node $("$node" --version) (make check-ui, make check-ui-browser)"
