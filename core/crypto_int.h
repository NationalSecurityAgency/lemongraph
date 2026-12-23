#ifndef LG_CRYPTO_INT_H
#define LG_CRYPTO_INT_H
#include "crypto.h"

// The cipher and secret of lg (NULL, and the outputs untouched, when it does not encrypt); the storage layer asks at every open
const lg_crypto_t *lg_crypto_get(lg_t *lg, const void **secret, size_t *secret_len);

#endif
