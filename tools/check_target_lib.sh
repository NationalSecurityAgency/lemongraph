#!/bin/sh
# Report whether CC can compile and link an optional cipher library for its target.
# Never execute the probe: a cross-built binary may not run on the build host.
case ${1:-} in
    openssl)
        header=openssl/evp.h
        symbol='EVP_sha256() != 0'
        lib=crypto ;;
    sodium)
        header=sodium.h
        symbol='sodium_init() >= 0'
        lib=sodium ;;
    *) echo "check_target_lib: unknown library: ${1:-}" >&2; exit 2 ;;
esac
dir=$(mktemp -d "${TMPDIR:-/tmp}/lg-target-lib.XXXXXX") || { echo 0; exit 0; }
trap 'rm -rf "$dir"' EXIT
printf '#include <%s>\nint main(void) { return %s; }\n' "$header" "$symbol" > "$dir/probe.c"
if ${CC:-cc} -std=gnu99 "$dir/probe.c" -l"$lib" -o "$dir/probe" >/dev/null 2>&1; then
    echo 1
else
    echo 0
fi
