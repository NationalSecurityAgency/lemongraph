#!/bin/sh
# Print a linker flag only when dlopen is not already supplied by target libc.
# Link, but never run, the probe: CC may be a cross-compiler.
dir=$(mktemp -d "${TMPDIR:-/tmp}/lg-dlopen.XXXXXX") || exit 1
trap 'rm -rf "$dir"' EXIT
cat > "$dir/probe.c" <<'SRC'
#include <dlfcn.h>
int main(void) {
    void *h = dlopen("missing", RTLD_NOW);
    if (h) {
        (void)dlsym(h, "lg_crypto_open");
        dlclose(h);
    }
    return dlerror() != 0;
}
SRC
if ! ${CC:-cc} -std=gnu99 "$dir/probe.c" -o "$dir/probe" >/dev/null 2>&1; then
    printf '%s\n' '-ldl'
fi
