#ifndef LG_DB_H
#define LG_DB_H

#ifndef _DEFAULT_SOURCE
#define _DEFAULT_SOURCE 1
#endif

#include<stddef.h>
#include<stdarg.h>

#include"lg_ctx.h"

// status codes
#define DB_SUCCESS 0
#define DB_KEYEXIST (-30799)
#define DB_NOTFOUND (-30798)
#define DB_VERSION_MISMATCH (-30794)
#define DB_MAP_FULL (-30792)
#define DB_INCOMPATIBLE (-30784)
#define DB_BAD_TXN (-30782)
#define DB_BAD_VALSIZE (-30781)
#define DB_BAD_DBI (-30780)

// env/txn flags
#define DB_NOSYNC      0x0010000
#define DB_RDONLY      0x0020000
#define DB_NOMETASYNC  0x0040000
#define DB_WRITEMAP    0x0080000
#define DB_NOTLS       0x0200000

// db flags
#define DB_DUPSORT     0x00004
#define DB_INTEGERKEY  0x00008
#define DB_DUPFIXED    0x00010
#define DB_INTEGERDUP  0x00020

// The longest key, and DUPSORT value, a write takes on any host. LMDB 1.0's own limit follows the
// page size of the file (1978 at 4 KB, more at 16 KB and 64 KB) and loses 8 bytes of it to the per-page tag of an encrypted
// file; holding every host, encrypted or not, to the smallest means a file or dump from one can always be written on another.
#define DB_KEY_MAX 1970

// write flags
#define DB_RESERVE     0x10000
#define DB_APPEND      0x20000
#define DB_APPENDDUP   0x40000

// the values are LMDB's (db_lmdb.c asserts it); the ones nothing here uses are left out
typedef enum db_cursor_op {
    DB_FIRST = 0,
    DB_GET_CURRENT = 4,
    DB_LAST = 6,
    DB_NEXT = 8,
    DB_NEXT_DUP = 9,
    DB_NEXT_NODUP = 11,
    DB_PREV = 12,
    DB_PREV_DUP = 13,
    DB_PREV_NODUP = 14,
    DB_SET = 15,
    DB_SET_KEY = 16,
    DB_SET_RANGE = 17,
} db_cursor_op;

typedef struct db_t * db_t;
typedef struct txn_t * txn_t;
typedef struct cursor_t * cursor_t;
typedef struct iter_t * iter_t;
typedef struct buffer_t buffer_t;
typedef int (*db_cmp_func)(const buffer_t *a, const buffer_t *b);

typedef const struct {
	const char *const name;
	const unsigned int flags;
	db_cmp_func cmp;
} dbi_t;

struct buffer_t {
	size_t size;   // size of the data item
	void  *data;   // address of the data item
};

// Base objects are initialized in place (*_init) and owned by whoever allocated them; the *_close/_end/_abort
// functions release LMDB resources but never free the struct itself.

// base database object
struct db_t{
	lg_t *lg; // not owned; may be NULL
	void *env; // the storage implementation's own object
	size_t padsize;
	size_t maxsize; // 0 = unlimited; the map is never grown past it
	int fd; // the LMDB file
	uint64_t dupsort; // bit i set when table i is DUPSORT (so at most 64 tables)
};

// base txn object
struct txn_t {
	cursor_t head; // must be first
	db_t db;
	txn_t parent;
	void *txn;
	unsigned ro : 1;
	unsigned rw : 1;
	unsigned updated : 1;
	int err; // the caller's (lg.c: first failure, an lg_err_t); this layer only zeroes it
};

// base cursor object
struct cursor_t {
	cursor_t next;  // must be first
	cursor_t prev;
	void *cursor;
	txn_t txn;
	unsigned dup : 1; // over a DUPSORT table
};

// base iterator object
struct iter_t {
	struct cursor_t cursor;
	buffer_t key, data;
	void *pfx;
	unsigned int pfxlen;
	db_cursor_op op;
	int r;
};

char *db_strerror(int err);

#ifdef LG_FAULT_INJECT
// test-only fault injector (see db.c): fail the nth (1-based) injectable call after this with err;
// n == 0 only counts. db_fi_count() is the number of injectable calls since the last arm.
void *db_fi_malloc(size_t n);
#include<stdlib.h>
#define malloc(n) db_fi_malloc(n) // allocations count as injectable calls and fail with ENOMEM
void db_fi_arm(unsigned long n, int err);
void db_fi_disarm(void);
unsigned long db_fi_count(void);
// test-only: db_be_open calls fn(stage, path, ud) at DB_FI_OPENED (the file is open by name, not yet locked) and at
// DB_FI_LOCKED (locked and its name checked, before LMDB opens it by name again), so a test can act in those windows.
// NULL removes it.
enum { DB_FI_OPENED = 1, DB_FI_LOCKED };
typedef void (*db_fi_open_fn)(int stage, const char *path, void *ud);
void db_fi_open_hook(db_fi_open_fn fn, void *ud);
void db_fi_open_stage(int stage, const char *path);
#endif

// With a cipher set on lg (crypto.h) the file is encrypted, under a key derived from the secret and a random salt that a
// new file gets and keeps in its first page (db_lmdb.c). A file that does not match (plain, encrypted, or under another
// key) fails to open. A new file is not safe to open from another process until this call returns: build it where nobody
// looks (a temporary name) and move it into place.
int db_init(lg_t *lg, db_t db, const char * const path, const int flags, const int mode, int mdb_flags, int ndbi, dbi_t *dbi, size_t padsize, size_t maxsize, unsigned int maxreaders);
int db_get(txn_t txn, int dbi, buffer_t *key, buffer_t *data);
int db_put(txn_t txn, int dbi, buffer_t *key, buffer_t *data, unsigned int flags);
int db_del(txn_t txn, int dbi, buffer_t *key, buffer_t *data);
void db_close(db_t db);
// bytes the file occupies
int db_size(db_t db, size_t *size);

// Double the map (capped at maxsize) after a txn failed with DB_MAP_FULL; abort that txn first.
// EBUSY if this process still has txns/snapshots open; DB_MAP_FULL if already at maxsize or the mmap fails.
int db_grow(db_t db);

// The current map size: the limit db_grow raises
int db_get_mapsize(db_t db, size_t *size);

// A cheap change stamp: a memory read, no transaction. It differs between two calls whenever a write txn committed in
// between (in any process sharing the file); it may also move for a write that aborted, so a change is "maybe".
int db_last_txn(db_t db, uint64_t *id);

// Writes a consistent copy of the database to fd (blocking); compact drops free pages. ENOTSUP for an encrypted file
int db_snapshot_to_fd(db_t db, int fd, int compact);

int db_txn_init(txn_t txn, db_t db, txn_t parent, int flags);
void txn_abort(txn_t txn);
int txn_commit(txn_t txn);

int txn_cursor_init(cursor_t cursor, txn_t txn, int dbi);

int cursor_get(cursor_t cursor, buffer_t *key, buffer_t *data, db_cursor_op op);
int cursor_put(cursor_t cursor, buffer_t *key, buffer_t *data, unsigned int flags);
int cursor_del(cursor_t cursor, unsigned int flags);
int cursor_count(cursor_t cursor, size_t *count);
void cursor_close(cursor_t cursor);

int txn_iter_init(iter_t iter, txn_t txn, int dbi, void *pfx, const unsigned int len);
int iter_seek(iter_t iter, void *pfx, const unsigned int len);
int iter_next(iter_t iter);
int iter_next_key(iter_t iter);
void iter_close(iter_t iter);

#endif
