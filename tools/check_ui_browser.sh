#!/bin/bash
# Drives the web UI in a real browser against a scratch lgd (make check-ui-browser). Environment from the Makefile: LGD (absolute
# path), NODE, BROWSER. Exit 0 when it passes or is skipped (no node; something the test needs is missing: it says what with
# status 77); with LG_REQUIRE_BROWSER=1 a skip is a failure.
cd "$(dirname "$0")/.." || exit 1
skip() { if [ "$LG_REQUIRE_BROWSER" = 1 ]; then echo "check-ui-browser: failed, LG_REQUIRE_BROWSER=1 but $1" >&2; exit 1; fi; echo "check-ui-browser: skipped ($1)"; exit 0; }
why=$(tools/node.sh check "${NODE:-node}") || skip "$why"
d=$(mktemp -d "${TMPDIR:-/tmp}/lg.XXXXXX") || exit 1
mkdir "$d/data"
python3 tools/exec_listening.py "$d/port" "$LGD" --listen fd:{fd} --dir "$d/data" >"$d/log" 2>&1 &
pid=$!
# the two demos, each on an lgd of its own so their jobs do not show up in the test's job lists: their view pages are checked with axe
python3 examples/netdemo/demo.py --lgd "$LGD" --serve --scan-time 0 >"$d/demo.log" 2>&1 &
demo=$!
python3 examples/fsdemo/demo.py --lgd "$LGD" --serve >"$d/fsdemo.log" 2>&1 &
fsdemo=$!
trap 'kill $pid $demo $fsdemo 2>/dev/null; wait $pid $demo $fsdemo 2>/dev/null; rm -rf "$d"' EXIT
for _ in $(seq 50); do [ -s "$d/port" ] && break; sleep 0.1; done
port=$(cat "$d/port") && [ -n "$port" ] || { cat "$d/log" >&2; echo "check-ui-browser: lgd did not start" >&2; exit 1; }
ready=
for _ in $(seq 100); do curl -fs -o /dev/null "http://127.0.0.1:$port/inspect/" && { ready=1; break; }; sleep 0.1; done
[ -n "$ready" ] || { cat "$d/log" >&2; echo "check-ui-browser: lgd is not serving /inspect/" >&2; exit 1; }
view=
for _ in $(seq 100); do grep -q '^serving the view' "$d/demo.log" && { view=$(sed -n 's/^view: *//p' "$d/demo.log"); break; }; sleep 0.1; done
[ -n "$view" ] || { cat "$d/demo.log" >&2; echo "check-ui-browser: the network demo did not finish its run" >&2; exit 1; }
fsview=
for _ in $(seq 300); do grep -q '^serving the view' "$d/fsdemo.log" && { fsview=$(sed -n 's/^view: *//p' "$d/fsdemo.log"); break; }; sleep 0.1; done
[ -n "$fsview" ] || { cat "$d/fsdemo.log" >&2; echo "check-ui-browser: the file triage demo did not finish its run" >&2; exit 1; }
LG_NETDEMO_VIEW=$view LG_FSDEMO_VIEW=$fsview "$NODE" tests/ui/browser.mjs "http://127.0.0.1:$port" "$BROWSER"; rc=$?
[ $rc = 77 ] && skip 'something it needs is missing, see above; make browser-deps'
exit $rc
