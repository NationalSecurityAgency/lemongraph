#if defined(LG_FAULT_INJECT) && defined(__has_include)
# if __has_include(<execinfo.h>)
#  include <execinfo.h>
#  define LG_FI_HAVE_EXECINFO 1
# endif
#endif
#include<errno.h>
#include<stdio.h>
#include<stdlib.h>
#include<string.h>

#include"db_be.h"

#define TXN_ABORT 1

#ifdef LG_FAULT_INJECT
// Test-only fault injector: the Nth injectable call after db_fi_arm() returns the chosen error without
// reaching LMDB. Compiled out of normal builds.
static struct { unsigned long count, fail_at; int err; } _fi;

static int _fi_hit(const char *site){
	if(++_fi.count == _fi.fail_at){
		_fi.fail_at = 0;
		fprintf(stderr, "LG_FI fired at %s (call #%lu, err %d)\n", site, _fi.count, _fi.err);
		if(getenv("LG_FI_BT")){
#ifdef LG_FI_HAVE_EXECINFO
			void *bt[16];
			backtrace_symbols_fd(bt, backtrace(bt, 16), 2);
#else
			fputs("LG_FI_BT: backtrace unavailable (no execinfo.h)\n", stderr);
#endif
		}
		return _fi.err;
	}
	return 0;
}

static struct { db_fi_open_fn fn; void *ud; } _fi_open;

void db_fi_open_hook(db_fi_open_fn fn, void *ud){
	_fi_open.fn = fn;
	_fi_open.ud = ud;
}

void db_fi_open_stage(int stage, const char *path){
	if(_fi_open.fn)
		_fi_open.fn(stage, path, _fi_open.ud);
}

#undef malloc
void *db_fi_malloc(size_t n){
	if(_fi_hit("malloc")){
		errno = ENOMEM;
		return NULL;
	}
	return malloc(n);
}
#define malloc(n) db_fi_malloc(n)

void db_fi_arm(unsigned long n, int err){
	_fi.count = 0;
	_fi.fail_at = n;
	_fi.err = err;
}
void db_fi_disarm(void){ _fi.fail_at = 0; }
unsigned long db_fi_count(void){ return _fi.count; }

#define FI(site) do{ int _fe = _fi_hit(site); if(_fe) return _fe; }while(0)
#else
#define FI(site) ((void)0)
#endif

/*
 * What every storage implementation shares: fault injection, the cursor list, the updated flags and the iterators.
 * The tables themselves are the implementation's (db_lmdb.c), declared in db_be.h.
 */

// A write past DB_KEY_MAX is refused here, whatever the host's page size gives LMDB; an empty key (or DUPSORT value)
// is refused as LMDB does.
static inline int too_big(const buffer_t *key, const buffer_t *data, int dup){
	return key->size - 1 >= DB_KEY_MAX || (dup && data->size - 1 >= DB_KEY_MAX);
}

int cursor_get(cursor_t cursor, buffer_t *key, buffer_t *data, db_cursor_op op){
	FI("cursor_get");
	return cursor->prev ? db_be_cursor_get(cursor, key, data, op) : DB_BAD_TXN;
}

int cursor_put(cursor_t cursor, buffer_t *key, buffer_t *data, unsigned int flags){
	FI("cursor_put");
	if(cursor->prev && too_big(key, data, cursor->dup))
		return DB_BAD_VALSIZE;
	int ret = cursor->prev ? db_be_cursor_put(cursor, key, data, flags) : DB_BAD_TXN;
	if(DB_SUCCESS == ret)
		cursor->txn->updated = 1;
	return ret;
}

int cursor_del(cursor_t cursor, unsigned int flags){
	FI("cursor_del");
	int ret = cursor->prev ? db_be_cursor_del(cursor, flags) : DB_BAD_TXN;
	if(DB_SUCCESS == ret)
		cursor->txn->updated = 1;
	return ret;
}

int cursor_count(cursor_t cursor, size_t *count){
	FI("cursor_count");
	return cursor->prev ? db_be_cursor_count(cursor, count) : DB_BAD_TXN;
}

int db_get(txn_t txn, int dbi, buffer_t *key, buffer_t *data){
	FI("db_get");
	return db_be_get(txn, dbi, key, data);
}

int db_put(txn_t txn, int dbi, buffer_t *key, buffer_t *data, unsigned int flags){
	FI("db_put");
	if(too_big(key, data, (txn->db->dupsort >> dbi) & 1))
		return DB_BAD_VALSIZE;
	int ret = db_be_put(txn, dbi, key, data, flags);
	if(DB_SUCCESS == ret)
		txn->updated = 1;
	return ret;
}

int db_del(txn_t txn, int dbi, buffer_t *key, buffer_t *data){
	FI("db_del");
	int ret = db_be_del(txn, dbi, key, data);
	if(DB_SUCCESS == ret)
		txn->updated = 1;
	return ret;
}

int txn_cursor_init(cursor_t cursor, txn_t txn, int dbi){
	FI("txn_cursor_init");
	int r = db_be_cursor_open(txn, dbi, &cursor->cursor);
	if(DB_SUCCESS == r){
		// db txn object acts as it's own cursor list head
		cursor->next = txn->head;
		if(cursor->next)
			cursor->next->prev = cursor;
		cursor->prev = (cursor_t) txn;
		txn->head = cursor;
		cursor->txn = txn;
		cursor->dup = (txn->db->dupsort >> dbi) & 1;
	}
	return r;
}

static inline void _cursor_cancel(cursor_t cursor){
	cursor_t next = cursor->next;
	if(next)
		next->prev = cursor->prev;
	// we always have a prev
	cursor->prev->next = next;

	db_be_cursor_close(cursor);
	cursor->cursor = NULL;

	// mark as canceled
	cursor->prev = NULL;
}

void cursor_close(cursor_t cursor){
	if(cursor->prev)
		_cursor_cancel(cursor);
}

static int txn_end(txn_t txn, int flags){
	int r = DB_SUCCESS;
	while(txn->head)
		_cursor_cancel(txn->head);

	if(flags & TXN_ABORT){
		db_be_txn_abort(txn);
	}else{
#ifdef LG_FAULT_INJECT
		int _fe = _fi_hit("txn_commit");
		if(_fe){
			db_be_txn_abort(txn);
			r = _fe;
		}else
#endif
		r = db_be_txn_commit(txn);
		if(txn->parent && txn->updated && DB_SUCCESS == r)
			txn->parent->updated = 1;
	}

	((volatile txn_t)txn)->txn = NULL;

	return r;
}

void txn_abort(txn_t txn){
	txn_end(txn, TXN_ABORT);
}

int txn_commit(txn_t txn){
	return txn_end(txn, 0);
}

int db_txn_init(txn_t txn, db_t db, txn_t parent, int flags){
	txn->db = db;
	txn->parent = parent;
	txn->head = NULL;
	txn->ro = (flags & DB_RDONLY) ? 1 : 0;
	txn->rw = !txn->ro;
	txn->updated = 0;
	txn->err = 0;
	txn->txn = NULL;
	FI("txn_begin");
	return db_be_txn_begin(db, parent, flags, &txn->txn);
}

static int db_fields(lg_t *lg, db_t db, int ndbi, const dbi_t *dbis, size_t padsize, size_t maxsize){
	if(ndbi > 64)
		return EINVAL; // dupsort is a 64-bit mask
	// default pad: 128 MiB
	db->padsize = padsize ? padsize : (1<<27);
	db->maxsize = maxsize; // 0 = unlimited
	db->dupsort = 0;
	for(int i = 0; dbis && i < ndbi; i++)
		if(dbis[i].flags & DB_DUPSORT)
			db->dupsort |= (uint64_t)1 << i;

	db->lg = lg;
	db->env = NULL;
	db->fd = -1;
	return 0;
}

int db_init(lg_t *lg, db_t db, const char * const path, const int flags, const int mode, int mdb_flags, int ndbi, dbi_t *dbis, size_t padsize, size_t maxsize, unsigned int maxreaders){
	int r = db_fields(lg, db, ndbi, dbis, padsize, maxsize);
	if(r)
		return r;
	return db_be_open(db, path, flags, mode, mdb_flags, ndbi, dbis, maxreaders);
}

/*
 * cursor-based iterators
 */

int txn_iter_init(iter_t iter, txn_t txn, int dbi, void *pfx, const unsigned int len){
	// so iter_close is safe whichever way this fails
	iter->pfx = NULL;
	iter->cursor.prev = NULL;
	int r = txn_cursor_init((cursor_t)iter, txn, dbi);
	if(DB_SUCCESS == r){
		iter->r = DB_SUCCESS;
		iter->pfxlen = len;
		if(len){
			iter->pfx = malloc(len);
			if(!iter->pfx){
				cursor_close((cursor_t)iter);
				return ENOMEM;
			}

			memcpy(iter->pfx, pfx, len);
			iter->key.data = iter->pfx;
			iter->key.size = len;
			iter->op = DB_SET_RANGE;
		}else{
			iter->pfx = NULL;
			iter->op = DB_FIRST;
		}
	}
	return r;
}

// if this succeeds, subsequent calls to iter_next() may still fail
// if this fails, then subsequent calls to iter_next() will also fail
int iter_seek(iter_t iter, void *pfx, const unsigned int len){
	// the found key lands in iter->key, so the DB_SET below re-reads exactly that entry
	iter->key = (struct buffer_t){ .size = len, .data = pfx };
	iter->r = cursor_get((cursor_t)iter, &iter->key, NULL, DB_SET_RANGE);
	iter->op = DB_SET; // we really just want a noop here
	return iter->r;
}

static inline int _iter_next(iter_t iter, const int data){
	if(DB_SUCCESS != iter->r)
		return iter->r;

	// set/advance key
	iter->r = cursor_get((cursor_t)iter, &(iter->key), NULL, iter->op);
	iter->op = DB_NEXT;
	if(DB_SUCCESS != iter->r)
		return iter->r;

	// possibly check pfx on updated key
	if(iter->pfx && memcmp(iter->key.data, iter->pfx, iter->pfxlen))
		return (iter->r = DB_NOTFOUND);

	// maybe grab data too
	if(data)
		iter->r = cursor_get((cursor_t)iter, &(iter->key), &(iter->data), DB_GET_CURRENT);
	return iter->r;
}

int iter_next(iter_t iter){
	return _iter_next(iter, 1);
}

int iter_next_key(iter_t iter){
	return _iter_next(iter, 0);
}

void iter_close(iter_t iter){
	if(iter->pfx)
		free(iter->pfx);
	cursor_close((cursor_t)iter);
}

