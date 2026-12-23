#!/bin/bash
# Black-box suite against lgd (tests/http), one process per test module. Environment from the Makefile: LGD (absolute path),
# CIPHERS, BUILTIN, HTTP_PY, HTTP_ARGS (unittest args; run in one process). Optional: HTTP_JOBS (default: the CPU count; 1 = one process),
# HTTP_TAIL (lines of a failing log shown), HTTP_TIMEOUT (seconds per module), HTTP_STAMPS and HTTP_SKIP (see below).
root=$(cd "$(dirname "$0")/.." && pwd)
ncpu=$("$root/tools/ncpu.sh")
cd "$root/tests/http" || exit 1
export LG_TEST_LGD=$LGD LG_TEST_CIPHERS=$CIPHERS LG_TEST_BUILTIN=$BUILTIN
export LG_TEST_SERVER="$LGD --listen unix:{sock} --dir {dir} {extra}"
export HTTP_PY=${HTTP_PY:-python3} HTTP_TIMEOUT=${HTTP_TIMEOUT:-300}
tail=${HTTP_TAIL:-60}; jobs=${HTTP_JOBS:-$ncpu}; rc=0
# the contract checks need jsonschema: said once here rather than as an error in every test
if [ "${LG_TEST_CONTRACT:-1}" != 0 ] && ! $HTTP_PY -c 'import jsonschema' 2>/dev/null; then
  echo "check-http: $HTTP_PY cannot import jsonschema: pip install -r tests/requirements.txt, or set HTTP_PY (such as \"uv run --with jsonschema python3\")" >&2
  exit 1
fi
if [ -n "$HTTP_ARGS" ] || [ "$jobs" = 1 ]; then
  $HTTP_PY -m unittest discover -p 'test_*.py' $HTTP_ARGS 2>&1 | tail -n "$tail"; rc=${PIPESTATUS[0]}
else
  out=$(mktemp -d "${TMPDIR:-/tmp}/lg.XXXXXX"); export out
  export root
  # HTTP_STAMPS (a directory): a module whose inputs (lgd, the cipher plugins and the cipher configuration, the spec, the shared
  # helpers, its own file and any files its `# stamp-inputs:` line names) are unchanged since it last passed is skipped. HTTP_SKIP: modules to leave out (for make quick).
  printf '%s\n%s\n' "$BUILTIN" "$CIPHERS" >"$out/config"
  helpers=$(ls *.py | grep -v '^test_')
  plugins=$(printf '%s\n' "$CIPHERS" | tr ':' '\n' | grep -v -e '^builtin$' -e '^$')
  export stamp_inputs="$out/config $plugins $helpers"
  mods=$(ls test_*.py | sed 's/\.py$//')
  [ -z "$HTTP_SKIP" ] || mods=$(printf '%s\n' "$mods" | grep -vxF -f <(printf '%s\n' $HTTP_SKIP))
  # the module goes in as $1, not through -I: BSD xargs (macOS) refuses a -I command line longer than 255 bytes
  printf '%s\n' "$mods" |
    xargs -P "$jobs" -n 1 sh -c 'm=$1; own=$(sed -n "s/^# stamp-inputs: //p" "$m.py"); ${HTTP_STAMPS:+"$root/tools/run_stamped.sh" "$HTTP_STAMPS/http-$m" "$LGD" "$root/docs/openapi.json" $stamp_inputs $own "$m.py" --} python3 with_timeout.py "$HTTP_TIMEOUT" $HTTP_PY -m unittest "$m" >"$out/$m.log" 2>&1 || { rc=$?; echo "$m" >>"$out/failed"; echo "(exit $rc; 124 = timeout)" >>"$out/$m.log"; }' sh
  compgen -G "$out/*.log" >/dev/null || { echo "check-http: no test module ran" >&2; rc=1; }
  for f in "$out"/*.log; do tail -n 3 "$f" | grep -E '^(OK|FAILED|Ran|skip)' | tr '\n' ' '; echo "$(basename "$f" .log)"; done
  if [ -e "$out/failed" ]; then rc=1; for m in $(cat "$out/failed"); do echo "=== $m ==="; tail -n "$tail" "$out/$m.log"; done; fi
  rm -rf "$out"
fi
exit $rc
