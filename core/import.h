#ifndef LG_IMPORT_H
#define LG_IMPORT_H

#include <stddef.h>
#include <stdint.h>

#include "lg.h"

/*
 * Import of a selective export ("lg-export" version LG_EXPORT_VERSION, see export.h and docs/FORMAT.md) into an existing job. The input is
 * one jsb array document: the header, the node lines, the edge lines, the end trailer, as its elements (a JSON array
 * with one record per line, once converted). The entities
 * are applied as ordinary client writes through the ingest path: new ids, the same key tuple is the same entity, properties
 * merge by the usual rules, $depth/$cost are plain validated writes and derive recomputes the rest.
 *
 * Two passes. The first checks the whole document and writes nothing: the header (format "lg-export" and version
 * LG_EXPORT_VERSION else LG_E_VERSION, which is what an lg-dump gets too; a version that is not a number, or a repeated
 * member, is LG_E_BAD_ARG; the keys must equal the job's schema field for field else
 * LG_E_SCHEMA), then line by line: shape, node/edge order, sequential indexes, edge endpoints inside the node range,
 * key tuples that name exactly the schema's fields, properties free of duplicate names, key field names and lg-reserved
 * '$' names ($depth and $cost are the only '$' names accepted), counts agreeing with header and trailer, and the
 * trailer itself (an array that closes before it is malformed). Malformed input gives LG_E_BAD_ARG (the
 * detail names the line), a reserved name LG_E_RESERVED_KEY. A document that fails here leaves the job as it was.
 *
 * The second pass applies every line in one write transaction, so the import lands whole or not at all (a full map
 * grows and redoes it). About every `chunk` bytes of lines it puts a transaction boundary into the log (lg_graph_txn_split),
 * so a flow or a streaming query reads the import a piece at a time, each piece as of its own boundary, rather than as
 * one enormous transaction. What it can still fail on is what only the job's state decides: a key value that does not
 * fit the schema's types or nullability, a full disk or a job at its size cap; the job is then as it was. Returns LG_OK or
 * the error (LG_E_FULL if the map was still full after the retries); *nodes and *edges (either may be NULL) get the number of lines applied, 0 on failure.
 */
#ifndef LG_IMPORT_CHUNK
#define LG_IMPORT_CHUNK (1u << 20) /* tests may build with a smaller one */
#endif

typedef struct {
	size_t chunk;    /* bytes of records per log transaction boundary; 0 = LG_IMPORT_CHUNK */
	int any_schema;  /* do not compare the header's keys with the job's: the lines still must name exactly the job's key fields (a clone into an overridden schema) */
} lg_import_opts_t;

lg_err_t lg_import(lg_graph_t g, const void *doc, size_t len, const lg_import_opts_t *o, uint64_t *nodes, uint64_t *edges);

#endif
