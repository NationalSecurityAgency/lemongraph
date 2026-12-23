#ifndef LG_PROV_H
#define LG_PROV_H

#include <stddef.h>
#include <stdint.h>

#include "jbuf.h"
#include "lg.h"

/*
 * Provenance of a property value: which txns wrote what the value holds now (or held as of a txn).
 *
 * The target is named as a `$delete` path is (docs/GRAPH.md): an array whose first element is the property of a node or edge,
 * then object members to descend through, and last either a member of an object or an entry of a set. A path of just the
 * property names the whole value; anything not there names nothing.
 *
 * The target is broken into atoms: a scalar held under an object member (its path and its value), a member of a set (its path
 * to the set and the member), and an empty object or set. A set entry or member is one atom, a scalar member another, an
 * object is the atoms of what it holds. An atom's contributor is the txn that began the run of versions in which the atom has
 * been there unchanged up to now: the txn that wrote that value at that path, or put that member in the set. A write that
 * repeats what was already there contributes nothing; a value that was removed and written again is the later write; a
 * deletion of the property starts every run over. What a txn removed contributes nothing, so a removal shows only as the
 * absence of a txn.
 *
 * Versions are read from the log, newest first, each rebuilt whole (splices included), so the cost grows with the versions read
 * and the size of the target, not with the job. At most LG_PROV_VERSIONS versions are read; when atoms were still unresolved at
 * the oldest of them, they are credited to it and info->truncated says so.
 */
#define LG_PROV_VERSIONS 4096 /* versions of the property read, newest first */
#define LG_PROV_ATOMS    50000 /* atoms of one target; more is LG_E_TOO_LARGE */
#define LG_PROV_SAMPLE   8     /* atoms listed per contributing txn when the caller does not say */
#define LG_PROV_TARGETS  256   /* targets one request may name or expand to; more is LG_E_TOO_LARGE */

/*
 * The graph's own properties have owner 0. Only `meta` is traced (the job's meta object, set through the meta route and at creation): the others are settings and roles, which are not data. Its info->owner is LG_PROV_GRAPH.
 */
#define LG_PROV_GRAPH    0
#define LG_PROV_META     "meta"
#define LG_PROV_META_LEN 4

typedef struct {
	int owner;          /* LG_GRAPH_NODE, LG_GRAPH_EDGE or LG_PROV_GRAPH */
	int exists;         /* the target is there as of the position asked for */
	int truncated;      /* the version window ended before every run did */
	lg_txnid_t ended;   /* not there: the txn that took it away (it deleted the property or its owner, or rewrote the value without it); 0 if it never was there in the versions read */
	size_t atoms;       /* atoms the target holds */
} lg_prov_info_t;

/* One contributing txn: how many atoms it contributes, and up to `sample` of them (see lg_prov) as back-to-back jsb objects in `sample`:
 * {path: [member names down from the target], value | member: scalar | empty: "object" | "set"}. Return LG_OK to go on. */
typedef lg_err_t (*lg_prov_emit_t)(void *ud, lg_txnid_t txn, size_t natoms, const lg_jbuf_t *sample);

/*
 * Calls emit for each txn that contributes to the target as of `asof` (a txn id: the state before that txn began; 0 = now), in
 * txn order, with up to `sample` of its atoms (0 = LG_PROV_SAMPLE; LG_PROV_ATOMS lists them all). `path` is a jsb document holding the array (as lg_value_encode gives it for the JSON). LG_E_BAD_ARG for a path that
 * is not such an array (nothing in it but strings and scalars, the last one alone being a scalar other than a string, one
 * element at least); LG_E_BAD_ARG also for a graph path (owner 0) that is not under `meta`; LG_E_NOT_FOUND when owner is no node or edge (and not 0); LG_E_TOO_LARGE for a target of more than LG_PROV_ATOMS atoms;
 * LG_E_CORRUPT for a broken log. A target that is not there is not an error: info->exists is 0 and emit is not called.
 */
lg_err_t lg_prov(lg_graph_txn_t txn, lg_logid_t owner, const uint8_t *path, size_t plen, lg_txnid_t asof, size_t sample, lg_prov_emit_t emit, void *ud, lg_prov_info_t *info);

/*
 * Which kind of record `owner` is (*kind: LG_GRAPH_NODE, LG_GRAPH_EDGE or, for 0, LG_PROV_GRAPH; LG_E_NOT_FOUND when it is none), and, when `names`
 * is not NULL, appends to it the names of the properties it holds as of `asof`, each as a jsb string, back to back, in the order the job first saw
 * their names. Names starting with '$' (derived and system properties) are left out; the graph lists `meta` when it holds one.
 */
lg_err_t lg_prov_props(lg_graph_txn_t txn, lg_logid_t owner, lg_txnid_t asof, lg_jbuf_t *names, int *kind);

#endif
