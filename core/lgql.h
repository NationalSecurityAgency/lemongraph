#ifndef LG_LGQL_H
#define LG_LGQL_H

#include <stddef.h>
#include <stdint.h>

#include "jbuf.h"
#include "lg.h"

/*
 * LGQL: chain queries over nodes and edges.
 *
 *   query   := [ gate ":" ] chain | gate           (a job query, as the HTTP query route takes; a flow's query is a chain only)
 *   gate    := ["@"] "meta" "(" [ tests ] ")"      (tests on the job's meta as clients read it, see lg_job_meta_view: keys are the
 *              meta's own, and its "$" fields are $updateID and $last_modified; "@" leaves it out of the answer, so "@meta(...)"
 *              needs a chain)
 *   chain   := element ( link element )* [ "," trailer ]
 *   element := "@"* ("n"|"N"|"e"|"E") [":" alias ("," alias)*] "(" [ tests ] ")"
 *              lower case n/e: unique (an entity appears once per match); upper case N/E: may repeat; "@": not kept
 *   link    := "->" | "<-" | "-"        (two like elements in a row get an anonymous edge/node between them)
 *   tests   := test ("," test)*
 *   test    := key[.key]*                  the key resolves (exists)
 *            | "!" key[.key]*              it does not (absent); a property only, not a key field or a $ field
 *            | "?" key[.key]*              an array with at least one member
 *            | [mark] key op value          (under "@" an empty list is the empty set: @key = [] is the empty array)
 *   mark    := "?" | "!" | "@"              on an array property: some member passes / no member passes / the whole set equals
 *              (= or !=) or is a subset or superset (< <= > >=) of the literals; anything but an array matches nothing, "!" included.
 *              Not for key fields or $ fields. All-of is several "?" tests; "*" in front of a key is an error that says so.
 *   op      := = != < <= > >= : !: ~ !~
 *   value   := string | number | true | false | null | [ value, ... ]        (= also takes *: any value, change-aware)
 *   regex   := "/" body "/" [imsx]*       (~ and !~ take one regex or a list of them; see regex.h for the dialect)
 *   keys    := bareword (one optional leading "$") or a quoted string; ":" takes string number boolean array object
 *   trailer := item ("," item)*,  item := alias "(" [ tests ] ")"        (more tests for an element: its 1-based
 *              position, or an alias; a numeric or Capitalized alias must exist)
 *
 * A key names a key field of the job's schema for that kind of element (nodes and edges have separate schemas; the
 * default one is type and value on both), else a property (including nested object members through dots). Keys with a
 * leading "$" are the virtual fields: $ID $srcID $tgtID, $updateID (the txn id of the element's last change), $last_modified (the time of the element's last change, a string
 * that orders by time), $edge_count $inbound_count $outbound_count $neighbor_count,
 * $edgeIDs $inboundIDs $outboundIDs $neighborIDs, and $neighbors, an object of counts of the neighbor nodes by each key
 * field's value ($neighbors.type.host; a quoted key for values that are not barewords). The properties lg derives, $depth
 * and $cost, are stored and queried like any property under those names.
 *
 * Literals are strict JSON values (strings in single or double quotes with \\ \' \" escapes only, numbers decimal and
 * exact: .5 and 5. are accepted, hex/octal/leading-zero forms are not). Comparison is the value order's (core/valcmp.h): numbers by
 * numeric value (1 == 1.0), everything else by bytes; a number never equals a boolean or a string. Ordering tests
 * (< <= > >=) only hold between two numbers or two strings. "~" holds when the value is a string and at least one
 * regex finds a match anywhere in it (search, not full match); "!~" holds for a present value that is not a string or
 * matches none. "~ []" provably matches nothing. Matching is linear-time and each regex step counts against the
 * matcher budget; compile-time regex limits (pattern size, program size, nesting, repeat counts) are LIMIT errors.
 */
typedef struct lg_lgql lg_ql_t;

typedef struct {
	size_t max_query;  // query text bytes
	size_t max_elems;  // chain elements (including inferred ones); at most LG_QL_MAX_ELEMS
	size_t max_list;   // values in one list
	size_t max_tests;  // tests on one element
	size_t max_path;   // keys in one dotted path
	size_t max_number; // bytes in a number literal
	size_t max_regex;  // compiled regex instructions in the whole query
} lg_ql_limits_t;

/* defaults used when limits is NULL (or a field is 0) */
#define LG_QL_MAX_QUERY  16384
#define LG_QL_MAX_ELEMS  64
#define LG_QL_MAX_LIST   1024
#define LG_QL_MAX_TESTS  256
#define LG_QL_MAX_PATH   16
#define LG_QL_MAX_NUMBER 100
#define LG_QL_MAX_REGEX  16384

/* Compiles `query`, with `filter` (optional) appended as further trailer items. Bare keys that name a key field of the
 * job's schema (txn's graph; NULL means the default schema, type and value) are tests on that field. The compiled query
 * is for jobs with that schema only. Returns LG_OK, LG_E_PARSE, LG_E_LIMIT or LG_E_NOMEM; for
 * PARSE and LIMIT the message and the input byte offset are recorded on lg (lg_last_error, lg_last_error_offset; lg may be
 * NULL). A query that provably matches nothing compiles, and every match call finds nothing. */
lg_err_t lg_ql_compile(lg_t *lg, const char *query, const char *filter, const lg_ql_limits_t *limits, lg_graph_txn_t txn, lg_ql_t **out);
void lg_ql_free(lg_ql_t *q);

size_t lg_ql_len(const lg_ql_t *q);              // chain elements: 0 for a gate alone, which has no chain to open (the open calls refuse it with LG_E_BAD_ARG)

/* Work budget: every entity the matcher examines is a step. max == 0 is unlimited. The matcher stops with
 * LG_E_LIMIT once used would exceed max (results already delivered stay delivered).
 * Deadline: deadline != 0 is an absolute time on lg's monotonic clock (microseconds, see lg_mono) that the matcher checks about
 * every LG_QL_CLOCK_STEPS steps, not per row; past it the matcher stops with LG_E_LIMIT, the same way (the message on lg says which of the two it was). A caller
 * that is slow to read the matches adds the time it waited to deadline. { max, 0 } is a budget with no
 * deadline; lg_ql_budget_init fills in the context's limits. */
#define LG_QL_CLOCK_STEPS 16384
typedef struct { uint64_t max, used; int64_t deadline; uint64_t next_check; lg_t *lg; } lg_ql_budget_t;
void lg_ql_budget_init(lg_ql_budget_t *b, lg_t *lg); // lg's query budget and deadline, starting now

/*
 * Reading matches. Each open call returns an iterator; lg_ql_next fills the caller's array with the next match, one
 * entity id per chain element in chain order (lg_ql_len(q) of them; ids are plain numbers, nothing to free), and
 * returns 1 for a match, 0 when there are no more, -1 on an error (lg_ql_iter_error says which: LG_E_NOMEM, a storage
 * error, or LG_E_LIMIT for the budget or deadline; the error is sticky and matches already returned stay returned). Resolve an
 * id with lg_graph_node or lg_graph_edge on the same txn as needed.
 *
 * An iterator belongs to its txn: close it before the txn ends, do not write through the txn while one is open, and keep
 * q alive until it is closed. A thread that blocks between calls (a slow reader) can
 * push budget->deadline out by the time it waited. lg_ql_close(NULL) is fine.
 */
typedef struct lg_ql_iter lg_ql_iter_t;
int lg_ql_next(lg_ql_iter_t *it, uint64_t *ids);
lg_err_t lg_ql_iter_error(const lg_ql_iter_t *it);
void lg_ql_close(lg_ql_iter_t *it);

/* Adhoc search: seeds the best-ranked element from the indexes, then extends both ways. `asof` is a txn id: the state is
 * what the graph held before that txn (0 is the latest state; so is any id past the newest txn). Returns
 * LG_OK (*out is set) or LG_E_NOMEM / a storage error. Storage errors are sticky on txn (check lg_graph_txn_error). */
lg_err_t lg_ql_open(lg_graph_txn_t txn, const lg_ql_t *q, lg_txnid_t asof, lg_ql_budget_t *budget, lg_ql_iter_t **out);

/* Suppressing repeats. A chain that leaves out an element telling two matches apart (an edge between its nodes) is found
 * once per such element; an iterator given a seen cache with lg_ql_dedupe returns none whose kept ids the cache holds, and
 * records those it returns (a query that keeps every element cannot repeat, and leaves the cache unused). The cache is a
 * fixed block of about max_ids ids (LG_QL_SEEN_IDS by default), allocated zeroed at its first use, so pages are only
 * touched as they are used: when full it forgets the entry least recently repeated (CLOCK), so a repeat far from its first
 * copy can slip through. One cache serves one query; the caller owns it, and clears it where repeats may begin again (a stream, per
 * transaction). lg_ql_seen_new returns NULL out of memory. */
#define LG_QL_SEEN_IDS ((size_t)1 << 20)
typedef struct lg_ql_seen lg_ql_seen_t;
lg_ql_seen_t *lg_ql_seen_new(size_t max_ids);
void lg_ql_seen_clear(lg_ql_seen_t *s);
void lg_ql_seen_free(lg_ql_seen_t *s);
void lg_ql_dedupe(lg_ql_iter_t *it, lg_ql_seen_t *seen);

#endif
