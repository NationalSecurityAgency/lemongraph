#ifndef LG_MERGE_H
#define LG_MERGE_H

#include <stddef.h>
#include <stdint.h>

#include "jwalk.h"
#include "lg_ctx.h"

/*
 * Property merge: the value a request writes onto an existing one. Both are complete jsb documents (trailing 0xff).
 *   object + object  -> recursive, keys of old first (in their order), then new keys
 *   array             -> a set: union with the old array (if any), sorted by the value order (null < false < true <
 *                        numbers < strings; numbers numerically, 1 and 1.0 equal), equal values once: in the spelling
 *                        stored already, else the first incoming one, so adding 1.0 to [1] changes nothing
 *   anything else    -> the new value (a different type replaces)
 * An array holding an object or array anywhere in `add` is refused: LG_E_BAD_ARG, detail
 * "arrays may hold only scalars: <path>" on lg. An object in `add` that repeats a key keeps the last occurrence, compacted in place in a private copy (jsb has no lengths).
 * An old value that is not a well-formed document (its framing) is treated as absent. LG_E_BAD_ARG if `add` is not one. A stored
 * array or object that is malformed inside its document (stored values are trusted, so this is damage) gives LG_E_CORRUPT;
 * LG_E_NOMEM is only memory.
 * On success *out comes from lg_mem_alloc(lg, ...) (lg may be NULL): free with lg_mem_free. Scalars of different types may share one array (Python 3 refused to sort them and
 * replaced; true is not 1 here).
 */
lg_err_t lg_value_merge(lg_t *lg, const void *old, size_t oldlen, const void *add, size_t addlen, uint8_t **out, size_t *outlen);
/* as lg_value_merge; key (may be NULL) prefixes the path in the error detail */
lg_err_t lg_value_merge_key(lg_t *lg, const char *key, const void *old, size_t oldlen, const void *add, size_t addlen, uint8_t **out, size_t *outlen);

/* The value with one member or set entry removed. doc is a stored value (a complete document); path holds the content of a jsb array
 * (no array bytes): strings naming object members to descend through, then a last element that is a member name where the container
 * is an object, or a scalar entry (equal as the merge counts equal: 1 and 1.0 alike) where it is an array. Nothing else is touched, so
 * an emptied container stays as {} or []. When the path names nothing *out is NULL and the result is LG_OK; otherwise *out comes from
 * lg_mem_alloc(lg, ...) like lg_value_merge's. A path holding a container, or a stored value that is not a document, names nothing. */
lg_err_t lg_value_remove(lg_t *lg, const void *doc, size_t len, const uint8_t *path, size_t pathlen, uint8_t **out, size_t *outlen);

/* v: one value slice. LG_OK if it is a well-formed value as stored: arrays hold scalars only and are strictly sorted (value order, equal
 * numbers once), no object repeats a key. LG_E_BAD_ARG otherwise */
lg_err_t lg_value_check_stored(const void *v, size_t n);

/* Sanitizer and LG_DEBUG builds only (a no-op otherwise): abort if v, a complete value document (trailing 0xff) that starts as a jsb
 * array or object, is not canonical (lg_value_check_stored). Other bytes are not inspected. Guards the raw lg_graph_*_set setters. */
void lg_value_assert_stored(const void *v, size_t n);

/* a record's members, for ingest: if the object repeats a key, out gets a copy with one member per key (the last occurrence, at its own
 * position; values are copied as they are) and out->n > 0; otherwise out->n is 0. LG_E_NOMEM on failure. */
lg_err_t lg_obj_dedupe_top(lg_jbuf_t *out, const uint8_t *obj, size_t n);

/* What turns object `old` into object `new`, in the write language, so a change to a big value travels as its size and not the
 * value's. old and new are object value slices (from JSB_OBJ through JSB_OBJ_END, no document terminator; NULL or anything but an
 * object is {}). Appends to `set` one object, the merge body: the members new adds or changes, recursing into objects both
 * have, with only the new entries of a set both have; a changed scalar or a change of type carries the new value whole. Appends to
 * `rm` the paths of what old has and new lacks, each a jsb array as lg_value_remove takes it (member names, then a member name
 * or a set entry); `rm` gets the paths only, no enclosing array. Removing the paths from old and then merging set gives new (member
 * order aside). Equal values give {} and no paths. LG_E_CORRUPT for a malformed value, LG_E_NOMEM for memory. */
lg_err_t lg_value_diff(const uint8_t *old, size_t oldlen, const uint8_t *new, size_t newlen, lg_jbuf_t *set, lg_jbuf_t *rm);

#endif
