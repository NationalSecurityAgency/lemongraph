#ifndef LG_EXPORT_H
#define LG_EXPORT_H

#include <stddef.h>
#include <stdint.h>

#include "jwalk.h"
#include "job.h"
#include "stringify.h"

/* The export document's version, in its header. A bare integer literal: tests splice LG_EXPORT_VERSION_STR into documents. */
#define LG_EXPORT_VERSION 1
#define LG_EXPORT_VERSION_STR LG_STR(LG_EXPORT_VERSION)

/*
 * Selective export ("lg-export" version LG_EXPORT_VERSION; layout in docs/FORMAT.md): a read-only, query-driven copy of part of a job,
 * with no history, as a sequence of jsb documents, one per record. Published as one JSON array with a record on each line
 * and the brackets on lines of their own; the glue frames it, and lg_import takes the same records as one jsb array:
 *
 *   {"format":"lg-export","version":LG_EXPORT_VERSION,"job","keys","query":[...],"filter","stop","include","exclude","keep_depth","endpoints","nodes","edges"}
 *   {"t":"n","i":N,"key":{<field>:v...},"props":{...}}                    nodes, then
 *   {"t":"e","i":N,"src":NODE_I,"tgt":NODE_I,"key":{...},"props":{...}}   edges (src/tgt index the node lines)
 *   {"t":"end","nodes":N,"edges":M}                                         trailer: absent = the stream was cut short
 *
 * The queries pick the entities (every kept element of every match of every query, unioned; one work budget covers them
 * all); an entity is exported once however often it matched. Only what a query keeps is exported. An edge is exported
 * only if both its endpoints were selected too, unless `endpoints` is set: then the endpoints of every kept edge are added
 * to the nodes and no edge is dropped. Entities carry their key fields by
 * the job's schema names and their properties as current values (as of `stop` when given). Ids are never exported; edges
 * name their endpoints by node index. Properties: the lg-generated ones ($...) are dropped except $cost on edges (include/exclude apply to it) and,
 * with keep_depth, $depth on nodes; include (a whitelist, exact top-level names) and exclude then filter the
 * user properties, whole values (a nested object or a set is kept or dropped as one). Key fields are never filtered.
 *
 * lg_export_open runs the query (under the work budget) and collects the selected ids (8 bytes per entity), so every
 * query failure is an error status before any output. The rest streams under one read transaction.
 */

typedef struct lg_export lg_export_t;

typedef struct {
	const char *const *queries;            /* NULL-terminated, at least one, none empty */
	const char *filter;                    /* applied to every query */
	uint64_t stop;                         /* 0: the latest state; else as of this txn id (inclusive) */
	const char *const *include, *const *exclude; /* NULL-terminated; NULL = not given (include given but empty keeps no properties) */
	int keep_depth;
	int endpoints;                         /* add the endpoints of kept edges to the selected nodes */
} lg_export_opts_t;

/* LG_OK, or LG_E_BAD_ARG (detail on lg) unless queries holds at least one query and none is empty; what lg_export_open and
 * the query clone require of the list */
lg_err_t lg_export_queries_check(lg_t *lg, const char *const *queries);

/* LG_OK, or an error (LG_E_PARSE for a bad query, LG_E_LIMIT when the query is too big, LG_E_BAD_ARG for no query or an empty
 * one, LG_E_NOT_FOUND for a missing or denied job, or a storage error). */
lg_err_t lg_export_open(lg_t *lg, const char *id, const lg_graph_opts_t *opts, const lg_creds_t *creds,
                   const lg_export_opts_t *x, lg_export_t **out);
/* Appends the next piece of the answer: whole jsb documents. On LG_OK, *more is 1 when it appended something and 0 at the
 * end; on failure the export is finished and *more is 0. */
lg_err_t lg_export_next(lg_export_t *e, lg_jbuf_t *out, int *more);
void lg_export_free(lg_export_t *e); /* NULL is fine */

#endif
