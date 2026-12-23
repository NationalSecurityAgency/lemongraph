#ifndef LG_GLUE_JSON_H
#define LG_GLUE_JSON_H

/*
 * JSON <-> jsb streaming for the HTTP glue. No HTTP, no library state: callers hand in a pull function and get a
 * contiguous jsb document (or a sink callback for the reverse direction).
 */

#include <stddef.h>
#include <stdint.h>
#include <sys/types.h>

#include "lg_error.h"

#define JSON_MAX_DEPTH_LIMIT 128 /* largest depth a caller may ask for; lg_jw_skip (jwalk.h) copes with a bit more */

/* like read(2): >0 bytes, 0 end, <0 failure (the caller keeps the reason) */
typedef ssize_t (*json_read_fn)(void *ud, void *buf, size_t len);

typedef struct {
	const uint8_t *data;  /* complete jsb document, valid until json_body_free */
	size_t len;           /* 0: the input was empty (no document) */
	uint8_t *mem;         /* ownership: heap buffer, or ... */
	void *map;            /* ... a mapping of an anonymous temp file */
	size_t maplen;
	int trailing;         /* json_body_read_head: more data followed the document (not read) */
} json_body_t;

typedef struct {
	lg_err_t code;        /* LG_E_PARSE, LG_E_LIMIT, LG_E_NOMEM or LG_E_IO (spool failure) */
	uint64_t offset;      /* LG_E_PARSE: input byte where parsing stopped */
	int read_failed;      /* the reader returned < 0; code is unset */
	char message[96];
} json_err_t;

/*
 * Parses a whole JSON document from rd into jsb. Nesting is limited to max_depth levels (a document of
 * max_depth nested containers passes, one more is LG_E_LIMIT). The jsb is held in memory until it exceeds spool_at
 * bytes, then moves to an unlinked temp file that is mapped read-only once the document is complete.
 * Returns 0 and fills out, or -1 and fills err. Empty input (zero bytes) gives len == 0.
 */
int json_body_read(json_body_t *out, json_read_fn rd, void *ud, size_t max_depth, size_t spool_at, json_err_t *err);
/* As json_body_read, but a document that is an object may be followed by more data (say, a stream of JSON lines): only that
 * first document is read and `trailing` says there was more. Anything else followed by data is still a parse error. */
int json_body_read_head(json_body_t *out, json_read_fn rd, void *ud, size_t max_depth, size_t spool_at, json_err_t *err);
void json_body_free(json_body_t *);

typedef int (*json_sink_fn)(void *ud, const void *buf, size_t len); /* 0 ok */

/* Converts the jsb document pulled from `pull` to JSON in pieces for `sink`. Returns 0, or -1 if the sink failed, the
 * puller failed, or the jsb is malformed (nothing sensible is left to say at that point: the caller drops the connection). */
int json_stream(json_read_fn pull, void *pud, json_sink_fn sink, void *sud);

/* Like json_stream, for a sequence of jsb documents: they come out as the elements of one JSON array, laid out with
 * "[" on a line of its own, one document per line (each but the last followed by a comma), and "]" on a line of its own. */
int json_stream_array(json_read_fn pull, void *pud, json_sink_fn sink, void *sud);

#endif
