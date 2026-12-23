#ifndef LG_JBUF_H
#define LG_JBUF_H

#include <stddef.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>

/* A growable byte buffer the library appends jsb to. Start from a zeroed one; it grows with libc realloc, not the lg_t
 * allocator (lg_ctx.h), so release it with lg_jbuf_free (or free(p)), never lg_mem_free. err is set when it could not
 * grow (out of memory, or a fixed buffer ran out); once set, later appends do nothing. */
typedef struct { uint8_t *p; size_t n, cap; int err; int fixed; } lg_jbuf_t; /* fixed: p is a caller-owned block that must not be reallocated */

static inline void lg_jbuf_add(lg_jbuf_t *b, const void *d, size_t n){
	if(b->err)
		return;
	if(b->n + n > b->cap){
		if(b->fixed){
			b->err = 1;
			return;
		}
		size_t cap = b->cap ? b->cap : 256;
		while(cap < b->n + n)
			cap *= 2;
		uint8_t *p = realloc(b->p, cap);
		if(!p){
			b->err = 1;
			return;
		}
		b->p = p;
		b->cap = cap;
	}
	if(n)
		memcpy(b->p + b->n, d, n);
	b->n += n;
}

static inline void lg_jbuf_byte(lg_jbuf_t *b, uint8_t c){ lg_jbuf_add(b, &c, 1); }

static inline void lg_jbuf_free(lg_jbuf_t *b){
	if(!b->fixed)
		free(b->p);
	memset(b, 0, sizeof *b);
}

#endif
