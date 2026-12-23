#!/bin/sh
# Fails if any object file defines mutable static/global data that is not on the allowlist below.
# Const tables land in .data.rel.ro* / .rodata and are fine; .data .bss .tdata .tbss (and their .local variants) are real state.
# Common symbols (*COM*, from -fcommon) count as mutable data too.
# usage: tools/check_globals.sh obj.o...
command -v objdump >/dev/null 2>&1 || { echo 'check_globals: objdump not found (install binutils); cannot check for mutable globals' >&2; exit 2; }
allow='
http.o g_stop       # signal handler flag: the only safe way to reach a handler
main.o sd           # lgd application state: one per process, not library state
'
[ $# -gt 0 ] || { echo 'check_globals: no object files given' >&2; exit 2; }
bad=0
for f in "$@"; do
	b=$(basename "$f")
	syms=$(objdump -t "$f") || { echo "check_globals: objdump failed on $f" >&2; exit 2; }
	found=$(printf '%s\n' "$syms" | awk -v f="$b" '/ O \*COM\*/ {print f, $NF; next} ($4 ~ /^\.(data|bss|tdata|tbss)$/ || $4 ~ /^\.(bss|tbss|tdata)\./ || ($4 ~ /^\.data\./ && $4 !~ /^\.data\.rel\.ro/)) && $3 ~ /O/ {print f, $NF}' | while read -r obj sym; do
		base=${sym%.[0-9]*}
		echo "$allow" | grep -q "^$obj[[:space:]]\+\($sym\|$base\|${sym%%_*}_\*\)[[:space:]]" && continue
		echo "check_globals: $obj defines mutable global '$sym'" >&2
		echo bad
	done)
	[ -z "$found" ] || bad=1
done
exit $bad
