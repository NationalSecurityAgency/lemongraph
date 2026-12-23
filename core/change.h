#ifndef LG_CHANGE_H
#define LG_CHANGE_H

/*
 * Not installed: the job's settings changes (core/change.c). One row per txn that changed a job setting ($roles, $enabled,
 * $priority, $paused, $config, $adapters; graph_sys.h), keyed by the txn id (a varint): which of them it changed (the
 * LG_GRAPH_SYS_F_* bits), who the write said made it (an actor, by its names id; 0 when none was given), the roles it was
 * made under (a count, then names ids: the roles the request named that the user held) and why (the reason, the rest of
 * the row). The graph layer writes the row when the txn's log segment closes, so every change has
 * one, whichever path made it, and a write that changes nothing has none. What changed is not stored: a listing reads
 * the settings as of the txn and the one after it from the log. Rows are never removed.
 */

#include <stddef.h>
#include <stdint.h>

#include "jbuf.h"
#include "lg.h"

#define LG_CHANGE_ACTOR_MAX  1024 /* bytes of an actor (as of a user, LG_USER_MAX); it is kept in the names table */
#define LG_CHANGE_REASON_MAX 256 /* bytes of a reason */
#define LG_CHANGE_LIST_LIMIT 1000 /* default page of lg_change_list */
#define LG_CHANGE_ROLES_MAX  64   /* roles a request may name (lg_req refuses more), and so a row may hold */

/* Who made a txn's settings changes, under which roles, and why: every member optional (NULL / 0). The graph txn borrows
 * it until commit (lg_graph_txn_set_who). Roles are (pointer, length) pairs, distinct. */
typedef struct lg_change_who {
	const char *actor, *reason;
	size_t an, rn;
	const char *const *roles;
	const size_t *rlens;
	size_t nroles;
} lg_change_who_t;

/* The LG_GRAPH_SYS_F_* bit of a setting's name as the API spells it (roles, enabled, priority, paused, config,
 * adapters); 0 for any other. */
unsigned lg_change_key_flag(const char *name, size_t n);

/* Writes the row of txn t (the graph layer, as a log segment closes). who may be NULL. */
lg_err_t lg_change_put(lg_graph_txn_t txn, lg_txnid_t t, unsigned flags, const lg_change_who_t *who);

/* Which rows a listing takes; each criterion is optional (0 / NULL = any) and all given ones must hold. */
typedef struct {
	unsigned keys;               /* LG_GRAPH_SYS_F_* bits: rows that changed any of them */
	const char *const *actors;   /* NULL-terminated; an empty list holds for no row */
	const char *const *roles;    /* NULL-terminated: rows made under any of them; an empty list holds for no row */
	int64_t since_us, until_us;  /* the txn was stamped in [since, until), microseconds since the epoch */
} lg_change_sel_t;

/* read txn ok: rows in txn order after txn `after` (0 = from the start), at most limit (0 = default), as back-to-back objects
 * {txn, timestamp, actor (absent: none given), roles (absent: none), reason (absent: none given), changes}. changes has a member per setting the
 * txn changed (roles, enabled, priority, paused, config, adapters, in that order), each what changed in it: {"old", "new"},
 * either absent when the setting was unset, for enabled, priority and paused; for roles and config, a member per user or
 * key that changed, each {"old", "new"}; for adapters the same per adapter, then per member of it (query, flows), then
 * per flow and per flow setting; down to those levels an object added or removed whole is listed member by member too, so
 * a pair has a side that is absent, not an object, or {}. *more when rows remain past the page; *last is the txn of the last
 * row written. */
lg_err_t lg_change_list(lg_graph_txn_t txn, uint64_t after, size_t limit, const lg_change_sel_t *sel, lg_jbuf_t *out, size_t *count, int *more, uint64_t *last);

/* ["g", {txn, flags, actor, roles, reason}] is one row in a dump (actor, roles and reason left out when there are none). lg_change_dump
 * emits at most `limit` rows after txn `after` (0 = from the start) and up to txn `upto` (0 = all), and reports the last
 * txn it wrote. */
lg_err_t lg_change_dump(lg_graph_txn_t txn, uint64_t after, uint64_t upto, size_t limit, lg_jbuf_t *out, size_t *count, uint64_t *last, int *more);

/* Restore takes the rows in ascending txn after the log has been replayed, which wrote every row again without its actor,
 * roles or reason. Each row must be there with the same flags and not yet restored; it gains them. LG_E_BAD_ARG
 * for a malformed or out-of-order element, LG_E_DIVERGED when the replayed log has no such row or other flags. *prev is
 * the txn of the last row restored (0 before the first). */
lg_err_t lg_change_restore(lg_graph_txn_t txn, const uint8_t *obj, size_t on, uint64_t *prev);

/* The number of rows (restore checks it against the elements it took). */
lg_err_t lg_change_count(lg_graph_txn_t txn, uint64_t *n);

#endif
