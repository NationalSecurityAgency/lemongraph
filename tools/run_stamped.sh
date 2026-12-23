#!/bin/bash
# usage: run_stamped.sh STAMP INPUT... -- CMD...
# Runs CMD unless the content of every INPUT is what it was the last time CMD passed. An INPUT is a file, a directory (all its
# files) or @names (the names of every file in the tree, for checks that care whether a file exists). The stamp, a hash of the
# input names and contents, is written only when CMD succeeds, so a failing step reruns until it passes. FORCE_RUN=1 ignores
# stamps. This is for iterating (make quick, make changed); make verify never uses it.
# under make -n the stamp lines still run (they contain $(MAKE)); do nothing then, so that no pass is ever recorded for a dry run
w=${MAKEFLAGS%% *}
case $w in -*) ;; *n*) echo "dry run: $(basename "$1")"; exit 0 ;; esac
stamp=$1; shift
inputs=()
while [ $# -gt 0 ] && [ "$1" != -- ]; do inputs+=("$1"); shift; done
shift
if command -v sha256sum >/dev/null; then sum=(sha256sum); else sum=(shasum -a 256); fi

# one "label<TAB>path" line per file; a named file is labeled by its base name, so a path that changes between runs (a symlink
# in a temp directory) is not content, and the order follows the labels
listing() {
	for i in "${inputs[@]}"; do
		if [ "$i" = @names ]; then find . -type f -not -path './.git/*' -not -path './build*' -not -path '*/node_modules/*' -not -name '*.pyc' -printf '%p\t%p\n' 2>/dev/null ||
			find . -type f -not -path './.git/*' -not -path './build*' -not -path '*/node_modules/*' -not -name '*.pyc' -exec sh -c 'for f; do printf "%s\t%s\n" "$f" "$f"; done' sh {} +
		elif [ -d "$i" ]; then find "$i" -type f -not -path '*/node_modules/*' -not -name '*.pyc' -exec sh -c 'for f; do printf "%s\t%s\n" "$f" "$f"; done' sh {} +
		else printf '%s\t%s\n' "$(basename "$i")" "$i"
		fi
	done | LC_ALL=C sort -u
}
content() {
	[ -n "${inputs[*]}" ] || return 0
	while IFS=$'\t' read -r label f; do
		printf '%s %s\n' "$label" "$(wc -c <"$f" 2>/dev/null || echo missing)"
		cat "$f" 2>/dev/null
	done < <(listing)
}
h=$(content | "${sum[@]}" | cut -d' ' -f1)
name=$(basename "$stamp")
if [ -z "$FORCE_RUN" ] && [ "$(cat "$stamp" 2>/dev/null)" = "$h" ]; then
	echo "skip $name (unchanged since it last passed)"
	exit 0
fi
"$@" || exit $?
mkdir -p "$(dirname "$stamp")"
echo "$h" >"$stamp"
