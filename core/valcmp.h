#ifndef LG_VALCMP_H
#define LG_VALCMP_H

#include <stddef.h>
#include <stdint.h>

/*
 * Ordering for stored property values (bare jsb scalar bytes: type byte, text, terminating byte >= 0xf5).
 *
 * Total order, applied lexicographically:
 *   1. first byte (type code)
 *   2. for numbers only: well-formed numbers sort before anything malformed
 *   3. for two well-formed numbers: numeric value (exact, arbitrary precision), then bytes
 *   4. otherwise: bytes without the terminator (shorter prefix first, so "a" < "ab"), then full bytes
 *
 * Bytes that are not well-formed jsb are never handed to the jsb comparator, so any input is safe.
 * Changing any of this changes on-disk order and requires bumping LG_FORMAT_VERSION.
 */

int lg_value_is_number(const uint8_t *v, size_t n);
int lg_value_cmp(const uint8_t *a, size_t alen, const uint8_t *b, size_t blen);

/* canonical spelling of a well-formed number doc (value, not spelling, decides the bytes: 1, 1.0, 1e0 all give 1; 100,
 * 1e2 give 100; 0, -0, 0e5 give 0). Writes into out (at least n + 40 bytes) and returns the length including the trailing
 * document byte, or 0 if v is not a well-formed number or its exponent has more than 18 digits. Used for numeric key fields. */
size_t lg_value_canon_number(const uint8_t *v, size_t n, uint8_t *out);

/* like lg_value_cmp, but well-formed numbers with equal value compare 0 whatever their spelling */
int lg_value_ncmp(const uint8_t *a, size_t alen, const uint8_t *b, size_t blen);

/* 1 if the two values are the same under numeric equivalence (numbers), or byte-equal (anything else) */
int lg_value_equiv(const uint8_t *a, size_t alen, const uint8_t *b, size_t blen);

#endif
