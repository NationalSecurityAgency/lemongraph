#ifndef LG_KEYS_H
#define LG_KEYS_H

#include <stddef.h>
#include <stdint.h>

#include "jbuf.h"
#include "lg_error.h"

/*
 * A job's key schema: the named, typed fields that make up a node's identity and an edge's identity (an edge's also
 * includes its source and target). Fixed when the job is created.
 *
 * Stored (meta `keys`) as a compact jsb value, walkable without parsing JSON:
 *   [ [ field... ], [ field... ] ]        nodes list, then edges list, each 1..LG_KEYS_MAX fields
 * where a field is a jsb string whose first byte is the type code and the rest is the field name. Codes: s string,
 * n number, b boolean; upper case means the field may be null, lower case means it may not. Example, the default
 * schema: [ ["stype","svalue"], ["stype","Svalue"] ].
 *
 * The API form is an object: {"nodes":[{"name":"type","type":"string","nullable":false}, ...],"edges":[...]}. In
 * the API, a missing "nodes"/"edges" list means that list's default, and a field's "nullable" defaults to false for
 * nodes and true for edges.
 */
#define LG_KEYS_MAX 8
#define LG_KEYS_NAME_MAX 64

typedef struct {
	char code;              /* 's', 'n' or 'b' */
	int nullable;
	const uint8_t *name;
	size_t nlen;
} lg_keyfield_t;

typedef struct { const uint8_t *p, *end; } lg_keyit_t;

/* the default schema (type, value on both nodes and edges) in compact form */
const uint8_t *lg_keys_default(size_t *n);
int lg_keys_is_default(const void *c, size_t n);

/* 1 if two valid compact schemas list the same fields (code, nullability, name) in the same order, whatever their spelling */
int lg_keys_equal(const void *a, size_t an, const void *b, size_t bn);

/* LG_OK if c is a well-formed compact schema, else LG_E_CORRUPT */
lg_err_t lg_keys_valid(const void *c, size_t n);

/* walks the fields of the nodes (edges = 0) or edges (edges = 1) list of a valid compact schema */
void lg_keys_iter(lg_keyit_t *it, const void *c, size_t n, int edges);
int lg_keys_next(lg_keyit_t *it, lg_keyfield_t *f); /* 1: *f set; 0: end of the list */

/* the API-form object value v (jsb, no document end) to compact form appended to out. LG_OK, or LG_E_BAD_ARG with a message in
 * why (the path of the first problem), or LG_E_NOMEM */
lg_err_t lg_keys_parse(const uint8_t *v, size_t vn, lg_jbuf_t *out, char *why, size_t whycap);

/* compact form to the API-form object value (jsb, no document end), appended to out; LG_OK or LG_E_NOMEM */
lg_err_t lg_keys_to_value(const void *c, size_t n, lg_jbuf_t *out);

#endif
