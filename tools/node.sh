#!/bin/sh
# The Node.js the UI tests run on (tools/node.pin says which, and the oldest accepted).
#   node.sh path        the node to use: the pinned build when it has been fetched, else `node` (from PATH)
#   node.sh check NODE  exit 0 when NODE runs and is new enough, else say why on stdout and exit 1
#   node.sh fetch       fetch the pinned build for this platform (make browser-deps); exit 2 when there is none for it
# Builds are kept in $LG_CACHE (default ~/.cache/lg; XDG_CACHE_HOME is honored), one directory per version and platform,
# shared by every checkout. LG_NODE_MIRROR replaces https://nodejs.org/dist (a mirror with the same layout, or a file://
# path); the download must still match the pinned SHA-256.
top=$(cd "$(dirname "$0")/.." && pwd) || exit 1
pin=$top/tools/node.pin
min=$(awk '$1 == "min" { print $2 }' "$pin")
ver=$(awk '$1 == "version" { print $2 }' "$pin")
cache=${LG_CACHE:-${XDG_CACHE_HOME:-$HOME/.cache}/lg}
case $(uname -s) in Linux) os=linux ;; Darwin) os=darwin ;; *) os= ;; esac
case $(uname -m) in x86_64 | amd64) cpu=x64 ;; aarch64 | arm64) cpu=arm64 ;; *) cpu= ;; esac
name=node-$ver-$os-$cpu
sum=
[ -n "$os" ] && [ -n "$cpu" ] && sum=$(awk -v f="$name.tar.gz" '$2 == f { print $1 }' "$pin")
pinned=$cache/$name/bin/node

case $1 in
path)
	if [ -n "$sum" ] && [ -x "$pinned" ]; then echo "$pinned"; else echo node; fi ;;
check)
	n=${2:-node}
	v=$("$n" --version 2>/dev/null) || { echo "no $n: make browser-deps fetches Node $ver, or install Node $min or newer"; exit 1; }
	major=${v#v}; major=${major%%.*}
	[ "$major" -ge "$min" ] 2>/dev/null || { echo "$n is Node $v, older than $min: make browser-deps fetches Node $ver"; exit 1; }
	;;
fetch)
	if [ -x "$pinned" ] && "$pinned" --version >/dev/null 2>&1; then echo "node: $pinned"; exit 0; fi
	[ -n "$sum" ] || { echo "node: no pinned build for $(uname -s) $(uname -m); install Node $min or newer"; exit 2; }
	mkdir -p "$cache" || exit 1
	tmp=$(mktemp -d "$cache/.fetch.XXXXXX") || exit 1
	trap 'rm -rf "$tmp"' EXIT
	url=${LG_NODE_MIRROR:-https://nodejs.org/dist}/$ver/$name.tar.gz
	echo "node: fetching $url"
	curl -fsSL --retry 2 -o "$tmp/node.tar.gz" "$url" || { echo "node: download failed (LG_NODE_MIRROR names a mirror)"; exit 1; }
	if command -v sha256sum >/dev/null 2>&1; then got=$(sha256sum "$tmp/node.tar.gz"); else got=$(shasum -a 256 "$tmp/node.tar.gz"); fi
	got=${got%% *}
	[ "$got" = "$sum" ] || { echo "node: $name.tar.gz has SHA-256 $got, not the pinned $sum; not used"; exit 1; }
	tar -xzf "$tmp/node.tar.gz" -C "$tmp" || exit 1
	# the official Linux builds need glibc 2.28 or newer, so not musl (Alpine) or an older distribution
	"$tmp/$name/bin/node" --version >/dev/null 2>&1 || { echo "node: the official $name does not run here; install Node $min or newer"; exit 2; }
	rm -rf "${pinned%/bin/node}" && mv "$tmp/$name" "${pinned%/bin/node}" || exit 1
	echo "node: $pinned"
	;;
*)
	echo "usage: node.sh path | check NODE | fetch" >&2; exit 64 ;;
esac
