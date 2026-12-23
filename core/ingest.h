#ifndef LG_INGEST_H
#define LG_INGEST_H

#include <stddef.h>

#include "jbuf.h"
#include "lg.h"

/*
 * Applies a job POST body (one complete jsb document, trailing 0xff) to a write txn:
 *   meta     {key: value}: free-form job metadata, merged (see merge.h) into the graph property "meta". Its top-level '$' names
 *            are lg's: "$updateID" is a precondition (the body applies only if the meta's own $updateID, lg_job_meta_update_id,
 *            still is this number, judged as the graph stood before the body; else LG_E_CONFLICT and nothing is written),
 *            "$delete": [entries] removes members and set entries after the merge (as on a record, below), "$last_modified" is
 *            dropped so a meta read from lg can be posted again, and any other is LG_E_RESERVED_KEY. Deeper '$' names are data.
 *   config   {roles, enabled, priority, <settings>}: job configuration. A job is staged (disabled) until a write sets
 *            enabled true; the first such txn fixes the job's initial-input boundary. roles (see lg_job_roles), enabled (bool) and
 *            priority (integer 0-255) are validated and stored as graph properties of their own; the remaining members
 *            are merged into the graph property "config". Separate from "meta" so the two never collide.
 *            Its top-level '$' names are as meta's, with the config's own version (lg_job_config_update_id); its "$delete"
 *            takes roles away (["roles", user, role], ["roles", user], ["roles"], through lg_graph_roles_revoke) and removes
 *            settings; enabled, priority and paused always hold a value and cannot be named (LG_E_BAD_ARG).
 *   chains   [[node, edge, node, ...], ...]: odd length; edges take the neighboring nodes as src/tgt
 *   nodes    [{type, value, <props>} | {$ID, <props>}]
 *   edges    [{type, value?, $src, $tgt, <props>} | {$ID, <props>}], $src/$tgt being node objects
 *   keys     the job's key schema; accepted only when create_flag is set (the job is being created), else LG_E_BAD_ARG
 * Types and values are stored as jsb documents (any JSON value; exact-byte identity, so 1 and "1" differ).
 * "adapters" ({NAME: {query, ...}}, see flow.h) configures flows. Any other member is LG_E_BAD_ARG. A record's identity
 * members are the key fields of the job's schema (type and value by default); every other member is a property. Names
 * starting with '$' belong to lg: a record may carry $ID, $src and $tgt (edges), and the virtual names a read adds ($srcID,
 * $tgtID, $last_modified, the neighbor counts and lists), which are dropped so a record read from lg can be posted again;
 * $depth (nodes) and $cost (edges) are properties a client may write, a non-negative number (docs/GRAPH.md); any other '$'
 * name is refused with LG_E_RESERVED_KEY. $updateID is a precondition (below), not a value. "$delete" acts on a record of nodes or edges: true deletes the node or edge its identity
 * names (a node takes its edges; the record may carry nothing else; a missing key is skipped), and
 * "$delete": [entries] removes properties: a name, or a path [name, member..., member-or-set-entry] (see lg_value_remove); what is
 * not there is skipped. Deletions of entities run after all writes of the body, edges before nodes.
 *
 * An $ID that names a deleted node or edge is not an error: the record is dropped whole (a chain naming one, and an edge whose
 * $src or $tgt without an $ID does, are dropped whole too, before any of it is written), so a writer working from records read
 * earlier cannot fail on what has since been deleted; a key that names a deleted entity writes it anew. `skipped` (may be NULL)
 * is set to how many records were dropped (0 unless the call succeeds). An $ID that never named a node or edge of the kind
 * (or is not an ID) is LG_E_BAD_ARG. `skipped` is 0 on any failure, early ones included.
 *
 * $updateID on a node or edge record (also an endpoint, and a $delete) is a compare-and-swap on that entity: N >= 1 requires it to
 * exist live with lg_graph_entry_update_id equal to N (an $ID gone by deletion counts as missing, so it conflicts instead of being
 * dropped); 0 requires that it does not exist (LG_E_BAD_ARG together with an $ID). It is judged as the graph stood when the call began,
 * so a body that names an entity twice does not conflict with itself. A mismatch is LG_E_CONFLICT and the whole body is rolled back.
 *
 * All-or-nothing: the work happens in a nested txn that is aborted on any error. Returns LG_OK, LG_E_BAD_ARG (malformed body or
 * wrong shape, or an ID that never named a node/edge; the detail on lg says which), LG_E_RESERVED_KEY, LG_E_CONFLICT (a failed $updateID), or a storage error (also sticky on txn). create_flag marks a creation body: it admits "keys" and, unless the config says otherwise, enables the job.
 */
lg_err_t lg_ingest(lg_graph_txn_t txn, const void *doc, size_t len, int create_flag, size_t *skipped);

/* lg_ingest with the body size (bytes) from which values are pre-indexed made explicit; for tests and tuning */
lg_err_t lg_ingest_tuned(lg_graph_txn_t txn, const void *doc, size_t len, int create_flag, size_t analyze_min, size_t *skipped);

/*
 * The data-only form of lg_ingest, for callers that must not touch meta, config or adapters: the body may
 * only hold chains, nodes and edges (anything else is LG_E_BAD_ARG).
 */
lg_err_t lg_ingest_data(lg_graph_txn_t txn, const void *doc, size_t len, size_t *skipped);

/* The form for a task result: the members are chains, nodes and edges, plus the task's own state, details, touch and timeout,
 * which it ignores; anything else is refused with LG_E_BAD_ARG. */
lg_err_t lg_ingest_task(lg_graph_txn_t txn, const void *doc, size_t len, size_t *skipped);

/*
 * Views of the graph properties as of txn `asof` (0 = latest). Each appends one jsb object value (no
 * document end) to out. meta is {} when unset. config is the composed view: enabled (default true), priority
 * (default 100), roles (when set), then the other config settings.
 */
lg_err_t lg_job_meta_get(lg_graph_txn_t txn, lg_txnid_t asof, lg_jbuf_t *out);

/* The txn of the last change to the job meta as of `asof` (0 = latest): the meta's own version, so a change to the config, roles,
 * enabled, priority or paused does not move it. 0 when the meta was never written, or on failure (sticky on txn). */
lg_txnid_t lg_job_meta_update_id(lg_graph_txn_t txn, lg_txnid_t asof);

/* The meta as clients read it: lg_job_meta_get's object with "$updateID" (lg_job_meta_update_id) and, once there is one, its
 * "$last_modified" first, as on a node, so the object can be posted back as a conditional write. */
lg_err_t lg_job_meta_view(lg_graph_txn_t txn, lg_txnid_t asof, lg_jbuf_t *out);

/* The txn of the last change to the job config as of `asof` (0 = latest): the newest of its parts ($roles, $enabled, $priority,
 * $paused and the settings), so a meta change does not move it. 0 when none was ever written, or on failure (sticky on txn). */
lg_txnid_t lg_job_config_update_id(lg_graph_txn_t txn, lg_txnid_t asof);

/* The config as the middleware reads it: lg_job_config_get's view with "$updateID" (lg_job_config_update_id) and, once there is
 * one, its "$last_modified" first, so the object can be posted back as a conditional write. */
lg_err_t lg_job_config_view(lg_graph_txn_t txn, lg_txnid_t asof, lg_jbuf_t *out);
lg_err_t lg_job_config_get(lg_graph_txn_t txn, lg_txnid_t asof, lg_jbuf_t *out);

/* Native job settings, for embedders holding the write txn: the same validation and effects as the body's "config" and
 * "meta" members. A write of enabled ends the initial-input boundary like any other (see above). */
#define LG_JOB_SET_ENABLED  1u
#define LG_JOB_SET_PRIORITY 2u
#define LG_JOB_SET_PAUSED   4u
/* `set` says which fields apply. enabled is the operator's switch (config, through the middleware); paused the user's own
 * pause. A job hands out work only when it runs: enabled and not paused (lg_job_runs). */
typedef struct { unsigned set; int enabled; unsigned priority; int paused; } lg_job_settings_t;
lg_err_t lg_job_set(lg_graph_txn_t txn, const lg_job_settings_t *s);
/* The latest enabled, priority and paused (an unset enabled reads false, an unset priority 100, an unset paused false); every
 * bit of `set` is filled in */
lg_err_t lg_job_settings_get(lg_graph_txn_t txn, lg_job_settings_t *s);
static inline int lg_job_runs(const lg_job_settings_t *s){ return s->enabled && !s->paused; }
/* The access map as a flat list for the job index: `user NUL role NUL` per held role, appended to out (nothing when no roles
 * are set; a user with no role does not appear). */
lg_err_t lg_job_access_flat(lg_graph_txn_t txn, lg_jbuf_t *out);
/* obj: a jsb object value (a document end is accepted); merged into the job's meta as a POST would (see merge.h) */
lg_err_t lg_job_meta_merge(lg_graph_txn_t txn, const void *obj, size_t len);
/* obj: likewise, merged as the body's "config" member (roles, enabled, priority and the other settings; see lg_ingest) */
lg_err_t lg_job_config_merge(lg_graph_txn_t txn, const void *obj, size_t len);
/* obj: likewise, the body's "adapters" member {NAME: config, ...} with name NULL, else one adapter's config, whose '$' names
 * ($updateID: of the whole $adapters property) go with it (see flow.h) */
lg_err_t lg_job_adapters_merge(lg_graph_txn_t txn, const char *name, const void *obj, size_t len);

#endif
