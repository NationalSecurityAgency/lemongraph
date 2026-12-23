#ifndef LG_CLONE_H
#define LG_CLONE_H

#include <stddef.h>
#include <stdint.h>

#include "job.h"
#include "lg.h"

/*
 * Clone: a new job from an existing one. Two modes.
 *
 *   LG_CLONE_INITIAL  the job's start conditions, exactly: the log up to the job's boundary (everything up to and
 *                     including the first txn that enabled it), dumped and restored under a new ID. A never-enabled
 *                     source has no boundary yet: its whole current log is the initial input, and the copy has no
 *                     boundary either.
 *   LG_CLONE_QUERY    the selection: an export of queries/filter/stop/include/exclude/keep_depth/endpoints, imported into a new
 *                     job under the source's schema (or `keys`, see below), in chunks (import.h). Needs at least one query.
 *
 * Both copy the source's current meta, adapter configuration (flows, with fresh bookmarks) and settings (priority,
 * the other config values). Roles (users and their roles) are copied unless `no_roles`, or replaced by `roles` (validated first). Never copied: tasks, claim
 * state, counters, bookmarks. The copy is staged ($enabled false) unless `enabled`. A query clone's first enabling txn becomes
 * its own boundary; an initial clone carries the source's (none, if the source was never enabled). The source is opened read-only with `creds` (denied and missing are both LG_E_NOT_FOUND); the new job
 * has no access list unless the roles were copied. All-or-nothing: a failure leaves no job behind.
 */

typedef struct {
	enum { LG_CLONE_INITIAL, LG_CLONE_QUERY } mode;
	const char *const *queries; /* query mode: NULL-terminated, unioned (export.h) */
	const char *filter;
	uint64_t stop; /* query mode: 0 = the latest state, else as of this txn id (inclusive) */
	const char *const *include, *const *exclude;
	int keep_depth, endpoints;
	int no_roles;
	int enabled;
	const uint8_t *keys;   /* query mode: the copy's key schema in API form (a jsb object, no document end), replacing the source's; NULL keeps it. */
	size_t keys_len;       /* Same field names per list as the source's (no add, drop or rename), any order, types and nullability; entities that do not fit fail the clone */
	const uint8_t *roles;  /* replacement roles {user: [role, ...]} as a jsb object, validated like config roles; replaces the copied ones */
	size_t roles_len;
	const struct lg_change_who *who; /* change.h; NULL, or who made the copy, under which roles of the source, and why: the change row of the txn that writes its settings (change.h) */
} lg_clone_opts_t;

/* id may be NULL (generated); idout receives the final ID. LG_OK, or the error (LG_E_BAD_ARG for no query or a bad override, LG_E_NOT_FOUND
 * for a missing or denied source, else as lg_job_restore, lg_import and lg_export_open) */
lg_err_t lg_job_clone(lg_t *lg, const char *src_id, const lg_creds_t *creds, const lg_clone_opts_t *c,
                      const lg_graph_opts_t *opts, const char *id, char *idout);

#endif
