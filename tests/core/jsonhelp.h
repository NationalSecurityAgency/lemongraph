/* Test-side helpers for JSON on the wire: a request with a JSON body whose answer comes back as JSON text, the raw answer
 * drained into a buffer, and an ingest of JSON text. They use no static buffers: the caller supplies where the text goes. */
#ifndef LG_TEST_JSONHELP_H
#define LG_TEST_JSONHELP_H

#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/types.h>

#include "check.h"
#include "ingest.h"
#include "job.h"
#include "lg.h"
#include "req.h"
#include "value.h"

typedef struct { uint8_t *p; size_t n; } buf_t;

/* the jsb document of JSON text (free p with lg_mem_free) */
static inline buf_t t_jdoc(const char *json){
	buf_t b = { 0 };
	if(lg_value_encode(NULL, json, strlen(json), &b.p, &b.n)){
		fprintf(stderr, "bad json: %.300s\n", json);
		exit(1);
	}
	return b;
}

/* runs a request and drains its binary answer in `piece`-byte reads into *out (malloc'd, a NUL after the n bytes; the caller
 * frees it; NULL discards it). The answer must end cleanly, unless rd is given: then the last read's result (0 at the clean
 * end, below 0 on an error) goes there. Returns the request's status. */
static inline lg_err_t t_run(lg_t *lg, lg_op_t op, const lg_args_t *a, const void *body, size_t blen, buf_t *out, size_t piece, ssize_t *rd){
	lg_req_t *r = lg_req(lg, op, a, body, blen);
	CHECK(r);
	lg_err_t st = lg_req_status(r);
	size_t cap = 1 << 12, got = 0;
	uint8_t *p = malloc(cap);
	ssize_t k;
	CHECK(p);
	for(;;){
		if(got + piece + 1 > cap){
			while(got + piece + 1 > cap)
				cap *= 2;
			CHECK((p = realloc(p, cap)));
		}
		if((k = lg_req_read(r, p + got, piece)) <= 0)
			break;
		got += (size_t)k;
	}
	p[got] = 0;
	if(rd)
		*rd = k;
	else
		CHECK(k == 0);
	lg_req_free(r);
	if(out){
		out->p = p;
		out->n = got;
	}else{
		free(p);
	}
	return st;
}

/* JSON text of a binary answer (lg_mem_free it): one document as itself; several (a query's records, an export's) joined
 * into one array, as the front end frames them. Documents end with the 0xff document-end byte. */
static inline char *t_json_of(const uint8_t *p, size_t n){
	size_t docs = 0, s = 0, len = 0;
	for(size_t i = 0; i < n; i++)
		docs += p[i] == 0xff;
	if(docs <= 1){
		char *j;
		CHECK(0 == lg_value_decode(NULL, p, n, &j, &len));
		return j;
	}
	char *out = malloc(2);
	CHECK(out);
	out[len++] = '[';
	for(size_t i = 0; i < n; i++){
		if(p[i] != 0xff)
			continue;
		char *j;
		size_t jn;
		CHECK(0 == lg_value_decode(NULL, p + s, i + 1 - s, &j, &jn));
		CHECK((out = realloc(out, len + jn + 2)));
		memcpy(out + len, j, jn);
		len += jn;
		out[len++] = i + 1 < n ? ',' : ']';
		lg_mem_free(j);
		s = i + 1;
	}
	CHECK(s == n);
	char *j = lg_mem_alloc(NULL, len + 1);
	CHECK(j);
	memcpy(j, out, len);
	j[len] = 0;
	free(out);
	return j;
}

/* a request with an optional JSON body (NULL for none); the answer, decoded to JSON text (t_json_of), goes into out[cap]
 * ("" when there is none). Returns the request's status. */
static inline lg_err_t t_call(lg_t *lg, lg_op_t op, const lg_args_t *a, const char *json, char *out, size_t cap){
	buf_t body = { 0 }, ans;
	if(json)
		body = t_jdoc(json);
	lg_err_t st = t_run(lg, op, a, body.p, body.n, &ans, 1 << 16, NULL);
	lg_mem_free(body.p);
	out[0] = 0;
	if(ans.n){
		char *j = t_json_of(ans.p, ans.n);
		size_t jn = strlen(j);
		CHECK(jn < cap);
		memcpy(out, j, jn);
		out[jn] = 0;
		lg_mem_free(j);
	}
	free(ans.p);
	return st;
}

/* the job id of a create or clone answer: the first "job" member of the decoded JSON in out; id takes LG_JOB_ID_MAX + 1 bytes */
static inline void t_id_of(const char *out, char *id){
	const char *p = strstr(out, "\"job\":\"");
	CHECK(p);
	memcpy(id, p + 7, LG_JOB_ID_MAX);
	id[LG_JOB_ID_MAX] = 0;
}

/* how many chains a decoded query answer holds: the answer is [header, chain, ..., trailer] and a chain starts "[{" */
static inline size_t t_chains(const char *out){
	const char *p = strchr(out, '}');
	size_t n = 0;
	for(; p && (p = strstr(p, "[{")); p += 2)
		n++;
	return n;
}

/* lg_ingest of JSON text */
static inline lg_err_t t_ingest(lg_graph_txn_t t, const char *json, int create){
	buf_t b = t_jdoc(json);
	lg_err_t r = lg_ingest(t, b.p, b.n, create, NULL);
	lg_mem_free(b.p);
	return r;
}

#endif
