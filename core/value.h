#ifndef LG_VALUE_H
#define LG_VALUE_H

#include <stddef.h>
#include <stdint.h>

#include "lg_ctx.h"
#include "lg_error.h"

/*
 * Property-value serializer: one JSON document <-> jsb binary. The binary form is what gets stored and indexed.
 * Both directions validate; anything that is not exactly one well-formed document is rejected.
 * Results come from lg_mem_alloc(lg, ...) (lg may be NULL): free with lg_mem_free. Return LG_OK, LG_E_BAD_ARG for malformed input,
 * LG_E_TOO_LARGE or LG_E_NOMEM.
 */
lg_err_t lg_value_encode(lg_t *lg, const void *json, size_t len, uint8_t **out, size_t *outlen);
lg_err_t lg_value_decode(lg_t *lg, const void *bin, size_t len, char **out, size_t *outlen);

#endif
