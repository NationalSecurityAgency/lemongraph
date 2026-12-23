#ifndef LG_VINT_H
#define LG_VINT_H

/*
 * Non-negative numbers in stored keys and values are uic varints (uic.h): a length prefix in the first byte, then the
 * number big-endian, 1 to 9 bytes. memcmp order is numeric order, so a varint serves in a key as well as a value, and it
 * is self-delimiting, so a key made of varints is prefix-free field by field. Reading is checked: a varint that runs past
 * the end or is not the shortest encoding of its number is refused, so stored bytes have exactly one reading.
 */

#include <stddef.h>
#include <stdint.h>

#include "uic.h"

#define VINT_MAX 9

static inline size_t vint_len(uint64_t v){ return (size_t)_encbytes(v) + 1; }

// writes v at p; returns the bytes written
static inline size_t vint_put(uint8_t *p, uint64_t v){ return _encode(v, p); }

// reads a varint at *p (not past end) and advances *p; 0 when the bytes are not one
static inline int vint_get(const uint8_t **p, const uint8_t *end, uint64_t *v){
	if(*p >= end)
		return 0;
	size_t n = _enclen(**p);
	if(n > (size_t)(end - *p))
		return 0;
	uint64_t x;
	_decode(&x, (uint8_t *)*p);
	if(vint_len(x) != n)
		return 0;
	*p += n;
	*v = x;
	return 1;
}

// as vint_get, for a number that must fit in 32 bits
static inline int vint_get32(const uint8_t **p, const uint8_t *end, uint32_t *v){
	uint64_t x;
	if(!vint_get(p, end, &x) || x > UINT32_MAX)
		return 0;
	*v = (uint32_t)x;
	return 1;
}

#endif
