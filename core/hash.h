#ifndef LG_HASH_H
#define LG_HASH_H

#include<stddef.h>
#include<stdint.h>

#include"lg_error.h"

// XXH3-64 with a 64-bit seed. The output is stored on disk (string-intern index), so it is identical on every
// platform and must never change for a given LG_FORMAT_VERSION; tests/core/hash.c pins it with upstream vectors.
uint64_t lg_hash64(const void *data, size_t len, uint64_t seed);

// fills buf from the OS random source; LG_OK or the error (LG_E_IO, LG_E_INTERNAL without a source)
lg_err_t lg_random(void *buf, size_t len);

#endif
