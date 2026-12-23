/* Shared request-body and scratch helpers for the interchange document fuzzers. */
#ifndef LG_FUZZ_INTERCHANGE_H
#define LG_FUZZ_INTERCHANGE_H

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "json.h"
#include "lg_ctx.h"
#include "tmphelp.h"

typedef struct { const uint8_t *p; size_t n, off; } fuzz_source_t;

static inline ssize_t fuzz_read(void *ud, void *out, size_t n){
	fuzz_source_t *s = ud;
	if(n > s->n - s->off)
		n = s->n - s->off;
	memcpy(out, s->p + s->off, n);
	s->off += n;
	return (ssize_t)n;
}

/* cap both the parser's input and the amount of work a successful replay can request */
static inline int fuzz_body(const uint8_t *p, size_t n, json_body_t *out){
	if(!n || n > 8192)
		return 0;
	fuzz_source_t s = { p, n, 0 };
	json_err_t e;
	if(json_body_read(out, fuzz_read, &s, 64, 1 << 20, &e))
		return 0;
	if(!out->len){
		json_body_free(out);
		return 0;
	}
	return 1;
}

static inline void fuzz_fail(lg_t *lg, const char *what, lg_err_t r){
	const char *msg = "";
	if(lg)
		lg_last_error(lg, &msg);
	fprintf(stderr, "fuzz interchange: %s (%s: %s)\n", what, lg_err_name(r), msg);
	abort();
}

static inline void fuzz_dir(char *dir, size_t cap, const char *name){
	const char *tmp = getenv("TMPDIR");
	if(snprintf(dir, cap, "%s/lg-fuzz-%s-XXXXXX", tmp && *tmp ? tmp : "/tmp", name) >= (int)cap)
		fuzz_fail(NULL, "scratch path too long", LG_E_TOO_LARGE);
	t_tmpdir(dir);
}

#endif
