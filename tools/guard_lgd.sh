#!/bin/bash
# usage: guard_lgd.sh NAME LGD CMD...  runs CMD with $LGD set to a symlink to LGD that has a name of its own, then fails if a
# process started through that name is still running. Only this run's servers can match, so lanes may overlap and an lgd
# someone else runs does not count. LGD is an absolute path or relative to the current directory.
name=$1 lgd=$2; shift 2
dir=$(mktemp -d "${TMPDIR:-/tmp}/lg-guard.XXXXXX") || exit 1
trap 'rm -rf "$dir"' EXIT
case $lgd in /*) real=$lgd ;; *) real=$PWD/$lgd ;; esac
ln -s "$real" "$dir/lgd"
LGD=$dir/lgd "$@"; rc=$?
pat=$(printf '%s' "$dir/lgd" | sed 's/[][\.*^$+?(){}|\/]/\\&/g')
left=$(pgrep -f -- "$pat")
if [ -n "$left" ]; then
	echo "$name: $(echo "$left" | wc -l) lgd process(es) left running" >&2
	pkill -KILL -f -- "$pat"
	exit $((rc ? rc : 1))
fi
exit $rc
