#ifndef LG_DB_BE_H
#define LG_DB_BE_H

#include "db.h"
#include "lg_error.h"

/*
 * What a storage implementation provides to db.c. db.c holds what every implementation shares (fault injection, the
 * cursor list, the updated flags, the iterators); the implementation supplies the transactions and the ordered tables.
 * Exactly one is linked into a build: db_lmdb.c, one LMDB file per database. To swap it, replace that file in
 * CORE_NAMES with one that defines these functions, the db_* functions declared in db.h that no db_be_* name stands for
 * (db_close, db_size, db_grow, db_get_mapsize, db_last_txn, db_snapshot_to_fd) and the namespace half (db_ns.h).
 *
 * txn->txn, cursor->cursor and db->env hold the implementation's own objects.
 */

// db_init's arguments after the generic fields (lg, padsize, maxsize, ... are already set on db)
int  db_be_open(db_t db, const char *path, int flags, int mode, int mdb_flags, int ndbi, dbi_t *dbis, unsigned int maxreaders);

int  db_be_txn_begin(db_t db, txn_t parent, int flags, void **out);
int  db_be_txn_commit(txn_t txn);
void db_be_txn_abort(txn_t txn);

int  db_be_cursor_open(txn_t txn, int dbi, void **out);
void db_be_cursor_close(cursor_t cursor);
int  db_be_cursor_get(cursor_t cursor, buffer_t *key, buffer_t *data, db_cursor_op op);
int  db_be_cursor_put(cursor_t cursor, buffer_t *key, buffer_t *data, unsigned int flags);
int  db_be_cursor_del(cursor_t cursor, unsigned int flags);
int  db_be_cursor_count(cursor_t cursor, size_t *count);

// the lg_err_t for a code only this implementation produces (its own, not an errno), or -1 for any other code
int  db_be_err(int raw);

int  db_be_get(txn_t txn, int dbi, buffer_t *key, buffer_t *data);
int  db_be_put(txn_t txn, int dbi, buffer_t *key, buffer_t *data, unsigned int flags);
int  db_be_del(txn_t txn, int dbi, buffer_t *key, buffer_t *data);

#endif
