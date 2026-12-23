#ifndef LG_GLUE_PARAMS_H
#define LG_GLUE_PARAMS_H

/*
 * Request parameters: one declarative table per route, one resolver. No HTTP, no library state.
 *
 * Fields come from the query string and, on routes that take one, from a JSON object body (jsb). Rules:
 *  - the query wins over the body; a query occurrence with an empty value (`?x=` or bare `?x`) means "unset":
 *    the default applies and the body is ignored for that field
 *  - a list field takes repeated query occurrences, a JSON array, or one scalar promoted to a list; a query
 *    occurrence replaces the body's list wholesale (empty values are dropped, so `?x=` pins an empty list)
 *  - any other field repeated in the query is an error; unknown names (query or body) are an error naming the field
 *  - `user` and `role` are never fields: they are credentials, read from the query by the caller, and a body
 *    that carries them is an error (a gateway cannot inspect bodies, so it must not be possible to override it there)
 *  - body values keep JSON types (null = unset); query values are parsed into the same types
 */

#include <stddef.h>
#include <stdint.h>

typedef enum {
	P_STR,    /* string */
	P_U64,    /* non-negative integer */
	P_BOOL,   /* 0/1/true/false; JSON true/false */
	P_NUM,    /* finite number */
	P_NUM_BOOL, /* a finite number (in `d`), or a boolean: 1/true/... in the query's words except that 0 and 1 are numbers, JSON true/false (in `b`, with `flag` set) */
	P_TIME,   /* epoch seconds or ISO 8601 UTC; stored as microseconds */
	P_LIST,   /* list of strings */
	P_OBJ,    /* a JSON object, body only (kept as raw jsb in `obj`); in the query string it is an error */
	P_BOOL_OBJ /* in the query a boolean or repeated user:role pairs (kept in `list`, and as {user: [role, ...]} jsb in `obj`); in a JSON body a boolean or an object (jsb in `obj`) */
} param_type_t;

/* where params_store puts a given value, at byte offset `off` in the caller's struct */
typedef enum {
	BIND_NONE,  /* nowhere: the caller reads it with params_get */
	BIND_STR,   /* P_STR into a const char * */
	BIND_LIST,  /* P_LIST into a const char *const * */
	BIND_U64,   /* P_U64 into a uint64_t */
	BIND_SIZE,  /* P_U64 into a size_t */
	BIND_INT,   /* P_BOOL into an int */
	BIND_I64    /* P_TIME into an int64_t */
} param_bind_t;

typedef struct {
	const char *name;
	param_type_t type;
	param_bind_t bind;
	size_t off;
} param_spec_t;

typedef struct { const char *key, *val; } param_kv_t;

typedef struct {
	int set;                  /* a value was given (and not suppressed) */
	int pinned;               /* named in the query (even when empty): the body does not apply */
	uint64_t u;               /* P_U64 */
	int64_t t;                /* P_TIME, microseconds */
	double d;                 /* P_NUM, and P_NUM_BOOL given as a number */
	int b;                    /* P_BOOL, and P_NUM_BOOL given as a boolean */
	int flag;                 /* P_NUM_BOOL: a boolean was given (in `b`), not a number (in `d`) */
	const char *s;            /* P_STR */
	const char *const *list;  /* P_LIST: NULL-terminated, NULL when not set */
	const uint8_t *obj;       /* P_OBJ or P_BOOL_OBJ given as an object or as pairs: jsb value without a document end; NULL otherwise */
	size_t obj_len;
} param_val_t;

typedef struct {
	const param_spec_t *spec;
	size_t n;
	param_val_t *v;
	void **own;
	size_t nown, cown;
} params_t;

#define PARAMS_OK 0
#define PARAMS_BAD 1   /* the caller's fault: err holds the message */
#define PARAMS_NOMEM 2

/*
 * Resolves the fields of `spec` from the query pairs and, when body_len > 0, from the jsb document `body`.
 * Pass body_len 0 on routes that take no parameter body. `err` (cap bytes) receives the message on PARAMS_BAD.
 * Strings in the result point into the query pairs or the result's own storage: valid until params_free and
 * for the query pairs' own lifetime.
 */
int params_resolve(const param_spec_t *spec, size_t n, const param_kv_t *query, size_t nquery,
                   const uint8_t *body, size_t body_len, params_t *out, char *err, size_t cap);
void params_free(params_t *);

/* copies every given value whose field has a BIND_ kind into *dst; the rest is left alone */
void params_store(const params_t *, void *dst);

/* the slot for a declared name, or NULL if the table has no such field */
const param_val_t *params_get(const params_t *, const char *name);

const char *param_type_name(param_type_t);

#endif
