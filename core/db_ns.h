#ifndef LG_DB_NS_H
#define LG_DB_NS_H

#include <limits.h>
#include <stddef.h>
#include <stdint.h>

#include "lg_ctx.h"

/*
 * The namespace of database files, the other half of the storage seam beside db_be.h. Every job and the job index is one
 * database found by name in the job directory set on the lg_t (lg_set_dir); this is the only code that looks at that
 * directory. Names are plain (no '/'): "<uuid>.db", ".index.db", ".tmp.<uuid>.<tag>.db". A file database has a companion
 * "<name>-lock" (LMDB's reader table) that moves and goes with it.
 *
 * A name is taken away from a database (db_ns_rename, db_ns_remove) only under an exclusive flock on the file, and an open
 * holds a shared one on the file it found by name until LMDB, which opens by name again, has the same file (db_be_open):
 * an open that races a delete opens the job or finds none, and never meets a file that is not the one it began with.
 *
 * Everything returns lg_err_t, with the OS's text logged for the operator (no detail recorded; the caller adds its own).
 * This file is replaced together with db_lmdb.c: db_ns_path then names a database rather than a file.
 */

// room for any path db_ns_path makes (the directory, a "/" and a name of up to 255 bytes)
#define DB_NS_PATH_MAX (PATH_MAX + 256)

// where the database called name is, for db_init and lg_graph_open. LG_E_BAD_ARG with no directory set, LG_E_TOO_LARGE if cap is short.
lg_err_t db_ns_path(lg_t *lg, const char *name, char *out, size_t cap);
int db_ns_exists(lg_t *lg, const char *name);
// a value that differs when the name is made over (a deleted and re-created database), for caches: LG_E_NOT_FOUND if absent
lg_err_t db_ns_ident(lg_t *lg, const char *name, uint64_t *a, uint64_t *b);
// to appears with from's contents and from stays: LG_E_EXISTS if to is taken (and the first to publish wins)
lg_err_t db_ns_link(lg_t *lg, const char *from, const char *to);
// from becomes to, companion and all; the companion's move is best-effort. LG_E_NOT_FOUND if from is not there, LG_E_BUSY
// if the name kept changing hands while it waited for the opens in progress
lg_err_t db_ns_rename(lg_t *lg, const char *from, const char *to);
// one file, no companion, no error report: for sweeps and leftovers
lg_err_t db_ns_unlink(lg_t *lg, const char *name);
// the database and its companion, best effort (the companion only with the database: alone it may be a new one's)
void db_ns_remove(lg_t *lg, const char *name);
// flush to disk without opening the database (safe from any process or thread). LG_E_NOT_FOUND if absent
lg_err_t db_ns_sync(lg_t *lg, const char *name);
// modification time (seconds) of a regular file; LG_E_NOT_FOUND if there is none or it is something else
lg_err_t db_ns_mtime(lg_t *lg, const char *name, int64_t *sec);
// calls fn for every name in the directory, in no order; a nonzero result stops the walk and is the walk's result
typedef lg_err_t (*db_ns_fn)(const char *name, void *ud);
lg_err_t db_ns_list(lg_t *lg, db_ns_fn fn, void *ud);
// an exclusive advisory lock on name, made if need be, that goes with the process however it ends. LG_E_BUSY if held
lg_err_t db_ns_lock(lg_t *lg, const char *name, int *handle);
void db_ns_unlock(int handle);

#endif
