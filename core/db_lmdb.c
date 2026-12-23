#include<errno.h>
#include<fcntl.h>
#include<limits.h>
#include<pthread.h>
#include<stdint.h>
#include<stdio.h>
#include<stdlib.h>
#include<string.h>
#include<sys/file.h>
#include<sys/stat.h>
#include<time.h>
#include<unistd.h>

#include"lmdb.h"
#include"db_be.h"
#include"crypto_int.h"
#include"hash.h"
#include"osal.h"

#include"static_assert.h"

#ifndef offsetof
#define offsetof(type, member) (size_t)(&((type *)NULL)->member - NULL)
#endif

#define sizeof_member(type, member) sizeof(((type *)NULL)->member)


// attempt to verify that buffer_t & MDB_val structs match
STATIC_ASSERT(sizeof(buffer_t) == sizeof(MDB_val), "mismatched buffer_t & MDB_val objects");
STATIC_ASSERT(offsetof(buffer_t, size) == offsetof(MDB_val, mv_size), "mismatched buffer_t & MDB_val objects");
STATIC_ASSERT(offsetof(buffer_t, data) == offsetof(MDB_val, mv_data), "mismatched buffer_t & MDB_val objects");
STATIC_ASSERT(sizeof_member(buffer_t, size) == sizeof_member(MDB_val, mv_size), "mismatched buffer_t & MDB_val objects");
STATIC_ASSERT(sizeof_member(buffer_t, data) == sizeof_member(MDB_val, mv_data), "mismatched buffer_t & MDB_val objects");

STATIC_ASSERT(DB_VERSION_MISMATCH == MDB_VERSION_MISMATCH, "mismatched DB_VERSION_MISMATCH");
STATIC_ASSERT(DB_MAP_FULL == MDB_MAP_FULL, "mismatched map-full codes");

// duplicate LMDB's compare func typedef, so that things break noisily if it ever changes
typedef int (*_db_cmp_func)(const MDB_val *a, const MDB_val *b);

// check status codes
STATIC_ASSERT(DB_SUCCESS      == MDB_SUCCESS,      "mismatched MDB_SUCCESS");
STATIC_ASSERT(DB_NOTFOUND     == MDB_NOTFOUND,     "mismatched MDB_NOTFOUND");
STATIC_ASSERT(DB_KEYEXIST     == MDB_KEYEXIST,     "mismatched MDB_KEYEXIST");
STATIC_ASSERT(DB_BAD_TXN      == MDB_BAD_TXN,      "mismatched MDB_BAD_TXN");
STATIC_ASSERT(DB_BAD_VALSIZE  == MDB_BAD_VALSIZE,  "mismatched MDB_BAD_VALSIZE");
STATIC_ASSERT(DB_BAD_DBI      == MDB_BAD_DBI,      "mismatched MDB_BAD_DBI");
STATIC_ASSERT(DB_INCOMPATIBLE == MDB_INCOMPATIBLE, "mismatched MDB_INCOMPATIBLE");

// check env flags
STATIC_ASSERT(DB_NOSYNC     == MDB_NOSYNC,     "mismatched MDB_NOSYNC");
STATIC_ASSERT(DB_RDONLY     == MDB_RDONLY,     "mismatched MDB_RDONLY");
STATIC_ASSERT(DB_NOMETASYNC == MDB_NOMETASYNC, "mismatched MDB_NOMETASYNC");
STATIC_ASSERT(DB_WRITEMAP   == MDB_WRITEMAP,   "mismatched MDB_WRITEMAP");
STATIC_ASSERT(DB_NOTLS      == MDB_NOTLS,      "mismatched MDB_NOTLS");

// check db flags
STATIC_ASSERT(DB_DUPSORT    == MDB_DUPSORT,    "mismatched MDB_DUPSORT");
STATIC_ASSERT(DB_INTEGERKEY == MDB_INTEGERKEY, "mismatched MDB_INTEGERKEY");
STATIC_ASSERT(DB_DUPFIXED   == MDB_DUPFIXED,   "mismatched MDB_DUPFIXED");
STATIC_ASSERT(DB_INTEGERDUP == MDB_INTEGERDUP, "mismatched MDB_INTEGERDUP");

// check write flags
STATIC_ASSERT(DB_RESERVE    == MDB_RESERVE,    "mismatched MDB_RESERVE");
STATIC_ASSERT(DB_APPEND     == MDB_APPEND,     "mismatched MDB_APPEND");
STATIC_ASSERT(DB_APPENDDUP  == MDB_APPENDDUP,  "mismatched MDB_APPENDDUP");

// check that db_cursor_op
STATIC_ASSERT((int) DB_FIRST          == (int) MDB_FIRST,          "mismatched MDB_FIRST");
STATIC_ASSERT((int) DB_GET_CURRENT    == (int) MDB_GET_CURRENT,    "mismatched MDB_GET_CURRENT");
STATIC_ASSERT((int) DB_LAST           == (int) MDB_LAST,           "mismatched MDB_LAST");
STATIC_ASSERT((int) DB_NEXT           == (int) MDB_NEXT,           "mismatched MDB_NEXT");
STATIC_ASSERT((int) DB_NEXT_DUP       == (int) MDB_NEXT_DUP,       "mismatched MDB_NEXT_DUP");
STATIC_ASSERT((int) DB_NEXT_NODUP     == (int) MDB_NEXT_NODUP,     "mismatched MDB_NEXT_NODUP");
STATIC_ASSERT((int) DB_PREV           == (int) MDB_PREV,           "mismatched MDB_PREV");
STATIC_ASSERT((int) DB_PREV_DUP       == (int) MDB_PREV_DUP,       "mismatched MDB_PREV_DUP");
STATIC_ASSERT((int) DB_PREV_NODUP     == (int) MDB_PREV_NODUP,     "mismatched MDB_PREV_NODUP");
STATIC_ASSERT((int) DB_SET            == (int) MDB_SET,            "mismatched MDB_SET");
STATIC_ASSERT((int) DB_SET_KEY        == (int) MDB_SET_KEY,        "mismatched MDB_SET_KEY");
STATIC_ASSERT((int) DB_SET_RANGE      == (int) MDB_SET_RANGE,      "mismatched MDB_SET_RANGE");

#define FAIL(cond, stash, val, label) if(cond) do{ stash=val; goto label; }while(0)

// What db->env holds for this backend. mutex/cond/txns serialize map resizes against this process's open txns.
typedef struct {
	MDB_env *env;
	MDB_dbi *handles;
	pthread_mutex_t mutex;
	pthread_cond_t cond;
	int txns;
	int encrypted;
} lenv;

// What LMDB keeps as the encryption key, and hands back to lm_crypt with every page: the cipher and this file's key
typedef struct {
	const lg_crypto_t *c;
	unsigned char key[LG_CRYPTO_MAX_KEY];
} lm_key;

// LMDB's page cipher. key[0] is an lm_key, key[1] the nonce (page number and transaction id as they sit in the clear in
// the page header), key[2] where the tag goes; src and dst are the page past its header and tag
static int lm_crypt(const MDB_val *src, MDB_val *dst, const MDB_val *key, int encdec){
	const lm_key *k = key[0].mv_data;
	if(key[0].mv_size != sizeof *k || key[2].mv_size != LG_CRYPTO_TAG || src->mv_size != dst->mv_size)
		return EINVAL;
	const unsigned char *nonce = key[1].mv_data;
#if SIZE_MAX < UINT64_MAX
	unsigned char wide_nonce[LG_CRYPTO_NONCE] = { 0 };
#endif
	if(key[1].mv_size != LG_CRYPTO_NONCE){
#if SIZE_MAX < UINT64_MAX
		if(key[1].mv_size != 2 * sizeof(uint32_t))
			return EINVAL;
		/* LMDB's page and transaction IDs are size_t. On 32-bit hosts,
		 * widen each ID to little-endian 64 bits for the 16-byte plugin ABI.
		 * The existing 64-bit representation is left untouched. */
		uint32_t ids[2];
		memcpy(ids, nonce, sizeof ids);
		for(unsigned id = 0; id < 2; id++)
			for(unsigned byte = 0; byte < sizeof(uint32_t); byte++)
				wide_nonce[8 * id + byte] = (unsigned char)(ids[id] >> (8 * byte));
		nonce = wide_nonce;
#else
		return EINVAL;
#endif
	}
	return k->c->crypt(k->c, k->key, nonce, src->mv_data, dst->mv_data, src->mv_size, key[2].mv_data, encdec);
}

// A file's key comes from the secret and a random salt, made when the file is. The salt sits in the clear at SALT_OFF in
// page 0, past the meta struct (a few hundred bytes after the page header), which LMDB never writes again after it makes
// the file: a meta commit rewrites only the struct's own fields. tests/core/crypto.c pins that for the bundled LMDB, so an
// update that starts using the space fails there, not on someone's data. The offset is the same at every page size.
#define SALT_OFF 1024
#define SALT_LEN LG_CRYPTO_SALT

// Gives env its page cipher, keyed for the file with this salt. 0 or an engine error.
static int lm_set_crypto(MDB_env *env, const lg_crypto_t *c, const void *secret, size_t secret_len, const unsigned char salt[SALT_LEN]){
	lm_key k = { .c = c };
	int r = c->derive(c, secret, secret_len, salt, k.key) ? MDB_CRYPTO_FAIL : 0;
	if(!r){
		MDB_val kv = { sizeof k, &k };
		r = mdb_env_set_encrypt(env, lm_crypt, &kv, LG_CRYPTO_TAG);
	}
	lg_wipe(&k, sizeof k);
	return r;
}

#define LE(db) ((lenv *)(db)->env)
#define TXN(txn) ((MDB_txn *)(txn)->txn)
#define TXN_dbi(txn, dbi) (LE((txn)->db)->handles[dbi])
#define CURSOR(cursor) ((MDB_cursor *)(cursor)->cursor)

char *db_strerror(int err){
	return mdb_strerror(err);
}

static size_t _page_floor(size_t n){
	size_t pg = (size_t)sysconf(_SC_PAGESIZE);
	return n / pg * pg;
}

static size_t _page_ceil(size_t n){
	size_t pg = (size_t)sysconf(_SC_PAGESIZE);
	return (n + pg - 1) / pg * pg;
}

static inline int _mdb_txn_begin(lg_t *lg, MDB_env *env, MDB_txn *parent, unsigned int flags, MDB_txn **txn){
	int r = mdb_txn_begin(env, parent, flags, txn);
	if(MDB_READERS_FULL == r){
		int r2, dead;
		r2 = mdb_reader_check(env, &dead);
		if(DB_SUCCESS == r2)
			lg_logf(lg, LG_SUB_DB, LG_LOG_INFO, "mdb_reader_check released %d stale entries", dead);
		else
			lg_logf(lg, LG_SUB_DB, LG_LOG_WARN, "mdb_reader_check: %s (%d)", mdb_strerror(r2), r2);
		r = mdb_txn_begin(env, parent, flags, txn);
	}
	return r;
}

static inline int _do_resize(db_t db, size_t size){
	lenv *le = LE(db);
	while(le->txns)
		pthread_cond_wait(&le->cond, &le->mutex);
	return mdb_env_set_mapsize(le->env, size);
}

static inline int _auto_resize(db_t db){
	MDB_envinfo info;
	struct stat st;
	if(fstat(db->fd, &st))
		return errno;
	size_t size = st.st_size;

	int r = mdb_env_info(LE(db)->env, &info);
	if(DB_SUCCESS != r)
		return r;

	if(size + db->padsize > info.me_mapsize){
		size = ((size / (db->padsize)) + 2) * db->padsize;
		if(db->maxsize && size > db->maxsize)
			size = db->maxsize;
		if(size > info.me_mapsize) // never shrink; at the cap there is nothing to do
			r = _do_resize(db, size);
	}
	return r;
}

int db_be_txn_begin(db_t db, txn_t parent, int flags, void **out){
	lenv *le = LE(db);
	MDB_txn *p = parent ? parent->txn : NULL, *t = NULL;
	int r;

	// Here's the deal - we need to grow the mapsize if:
	//  * we are a write transaction, and there is less than padsize of headroom
	//  * txn fails with MDB_MAP_RESIZED
	// However, mapsize may only be altered if there are no active txns in this process.
	pthread_mutex_lock(&le->mutex);
	if(flags & MDB_RDONLY){
		// don't care about overhead for readonly txns
		r = _mdb_txn_begin(db->lg, le->env, p, flags, &t);
		while(MDB_MAP_RESIZED == r){
			r = _do_resize(db, 0);
			if(DB_SUCCESS == r)
				r = _mdb_txn_begin(db->lg, le->env, p, flags, &t);
		}
	}else if(p){
		// cannot resize map for nested txns
		r = _mdb_txn_begin(db->lg, le->env, p, flags, &t);
	}else{
		// ensure we have room for growth prior to opening write txns
		do{
			r = _auto_resize(db);
			if(DB_SUCCESS == r)
				r = _mdb_txn_begin(db->lg, le->env, p, flags, &t);
		}while(MDB_MAP_RESIZED == r);
	}
	if(DB_SUCCESS == r)
		le->txns++;
	else
		pthread_cond_broadcast(&le->cond); // whoever was waiting behind this begin
	pthread_mutex_unlock(&le->mutex);

	*out = t;
	return r;
}

// Waiters on cond wait for different counts (a resize for none, a snapshot for its own one only), so every end wakes
// them all to look again: signaling only at zero left a snapshot waiting for one to end asleep for good.
static inline void _txn_done(db_t db){
	lenv *le = LE(db);
	pthread_mutex_lock(&le->mutex);
	le->txns--;
	pthread_cond_broadcast(&le->cond);
	pthread_mutex_unlock(&le->mutex);
}

int db_be_txn_commit(txn_t txn){
	int r = mdb_txn_commit(TXN(txn));
	_txn_done(txn->db);
	return r;
}

void db_be_txn_abort(txn_t txn){
	mdb_txn_abort(TXN(txn));
	_txn_done(txn->db);
}

int db_be_cursor_open(txn_t txn, int dbi, void **out){
	MDB_cursor *c = NULL;
	int r = mdb_cursor_open(TXN(txn), TXN_dbi(txn, dbi), &c);
	*out = c;
	return r;
}

void db_be_cursor_close(cursor_t cursor){
	mdb_cursor_close(CURSOR(cursor));
}

int db_be_cursor_get(cursor_t cursor, buffer_t *key, buffer_t *data, db_cursor_op op){
	return mdb_cursor_get(CURSOR(cursor), (MDB_val *)key, (MDB_val *)data, (MDB_cursor_op)op);
}

int db_be_cursor_put(cursor_t cursor, buffer_t *key, buffer_t *data, unsigned int flags){
	return mdb_cursor_put(CURSOR(cursor), (MDB_val *)key, (MDB_val *)data, flags);
}

int db_be_cursor_del(cursor_t cursor, unsigned int flags){
	return mdb_cursor_del(CURSOR(cursor), flags);
}

int db_be_cursor_count(cursor_t cursor, size_t *count){
	return mdb_cursor_count(CURSOR(cursor), count);
}

int db_be_err(int raw){
	switch(raw){
		case MDB_NOTFOUND:
			return LG_E_NOT_FOUND;
		case MDB_MAP_FULL:
			return LG_E_AGAIN;
		case MDB_TXN_FULL: case MDB_CURSOR_FULL: case MDB_PAGE_FULL: case MDB_DBS_FULL:
			return LG_E_LIMIT;
		case MDB_BAD_VALSIZE:
			return LG_E_TOO_LARGE;
		case MDB_READERS_FULL:
			return LG_E_READERS_FULL;
		case MDB_CORRUPTED: case MDB_PAGE_NOTFOUND: case MDB_PANIC: case MDB_INVALID:
			return LG_E_CORRUPT;
		case MDB_CRYPTO_FAIL: case MDB_ENV_ENCRYPTION: case MDB_BAD_CHECKSUM:
			return LG_E_CRYPTO;
		case MDB_VERSION_MISMATCH:
			return LG_E_VERSION;
		case MDB_KEYEXIST:
			return LG_E_EXISTS;
		case MDB_MAP_RESIZED: case MDB_BAD_TXN: case MDB_BAD_DBI: case MDB_INCOMPATIBLE: case MDB_BAD_RSLOT:
			return LG_E_INTERNAL;
		default:
			return -1;
	}
}

int db_be_get(txn_t txn, int dbi, buffer_t *key, buffer_t *data){
	return mdb_get(TXN(txn), TXN_dbi(txn, dbi), (MDB_val *)key, (MDB_val *)data);
}

int db_be_put(txn_t txn, int dbi, buffer_t *key, buffer_t *data, unsigned int flags){
	return mdb_put(TXN(txn), TXN_dbi(txn, dbi), (MDB_val *)key, (MDB_val *)data, flags);
}

int db_be_del(txn_t txn, int dbi, buffer_t *key, buffer_t *data){
	return mdb_del(TXN(txn), TXN_dbi(txn, dbi), (MDB_val *)key, (MDB_val *)data);
}

int db_size(db_t db, size_t *size){
	struct stat st;
	if(fstat(db->fd, &st)){
		*size = 0;
		return errno;
	}
	*size = st.st_size;
	return DB_SUCCESS;
}

int db_get_mapsize(db_t db, size_t *size){
	MDB_envinfo info;
	int r = mdb_env_info(LE(db)->env, &info);
	*size = r ? 0 : info.me_mapsize;
	return r;
}

int db_last_txn(db_t db, uint64_t *id){
	MDB_envinfo info;
	int r = mdb_env_info(LE(db)->env, &info);
	*id = r ? 0 : info.me_last_txnid;
	return r;
}

int db_grow(db_t db){
	lenv *le = LE(db);
	MDB_envinfo info;
	int r;
	pthread_mutex_lock(&le->mutex);
	if(le->txns){
		r = EBUSY;
	}else if(DB_SUCCESS == (r = mdb_env_info(le->env, &info))){
		size_t size = info.me_mapsize, grown = size * 2;
		if(grown <= size) // overflow on 32-bit
			grown = _page_floor((size_t)-1);
		if(db->maxsize && grown > db->maxsize)
			grown = db->maxsize;
		if(grown <= size){
			r = DB_MAP_FULL;
		}else{
			r = mdb_env_set_mapsize(le->env, grown);
			if(DB_SUCCESS == r)
				lg_logf(db->lg, LG_SUB_DB, LG_LOG_INFO, "map grown %zu -> %zu", size, grown);
			else if(ENOMEM == r)
				r = DB_MAP_FULL; // address space exhausted: same answer to the caller as hitting the cap
		}
	}
	pthread_mutex_unlock(&le->mutex);
	return r;
}

// Writes a consistent copy to fd (blocking). No helper thread: the forking server calls this directly on the
// connection's socket, and embedders can pass a file or pipe.
int db_snapshot_to_fd(db_t db, int fd, int compact){
	lenv *le = LE(db);
	int r;
	if(le->encrypted)
		return ENOTSUP; // a copy would carry the pages' nonces under the same key as the original: dump the job instead
	pthread_mutex_lock(&le->mutex);
	le->txns++;
	pthread_mutex_unlock(&le->mutex);

	r = mdb_env_copyfd2(le->env, fd, compact ? MDB_CP_COMPACT : 0);
	while(MDB_MAP_RESIZED == r){
		pthread_mutex_lock(&le->mutex);
		while(le->txns > 1)
			pthread_cond_wait(&le->cond, &le->mutex);
		r = mdb_env_set_mapsize(le->env, 0);
		pthread_mutex_unlock(&le->mutex);
		if(r) // cannot adopt the new size: stop rather than copy-and-resize forever
			break;
		r = mdb_env_copyfd2(le->env, fd, compact ? MDB_CP_COMPACT : 0);
	}

	_txn_done(db);
	return r;
}

void db_close(db_t db){
	lenv *le = LE(db);
	free(le->handles);
	mdb_env_close(le->env);
	pthread_cond_destroy(&le->cond);
	pthread_mutex_destroy(&le->mutex);
	free(le);
	db->env = NULL;
}

/* Fault-only diagnostics for a failing database open; do not touch vendored LMDB. */
#ifdef LG_FAULT_INJECT
static void fi_open_error(const char *step, int rc){
	if(rc == EINVAL && getenv("LG_FAULT_TRACE_OPEN"))
		fprintf(stderr, "LG_FI db open EINVAL at %s\n", step);
}
#else
#define fi_open_error(step, rc) ((void)0)
#endif

/* makes and opens the LMDB env in le->env; on failure le->env is closed and NULL */
static int env_open(lenv *le, const char *path, int mdb_flags, int mode, int ndbi, unsigned int maxreaders, size_t mapsize, const lg_crypto_t *crypto, const void *secret, size_t secret_len, const unsigned char salt[SALT_LEN]){
	int r = mdb_env_create(&le->env);
	fi_open_error("mdb_env_create", r);
	if(r){
		le->env = NULL;
		return r;
	}
	r = mdb_env_set_maxdbs(le->env, ndbi);
	fi_open_error("mdb_env_set_maxdbs", r);
	if(!r && maxreaders){
		r = mdb_env_set_maxreaders(le->env, maxreaders);
		fi_open_error("mdb_env_set_maxreaders", r);
	}
	if(!r && crypto){
		r = lm_set_crypto(le->env, crypto, secret, secret_len, salt);
		fi_open_error("lm_set_crypto", r);
	}
	if(!r){
		r = mdb_env_set_mapsize(le->env, mapsize);
		fi_open_error("mdb_env_set_mapsize", r);
	}
	if(!r){
		r = mdb_env_open(le->env, path, mdb_flags, mode);
		fi_open_error("mdb_env_open", r);
	}
	if(r){
		mdb_env_close(le->env);
		le->env = NULL;
	}
	return r;
}

int db_be_open(db_t db, const char *path, int flags, int mode, int mdb_flags, int ndbi, dbi_t *dbis, unsigned int maxreaders){
	int init_status = 0;
	int fd = -1, created = 0, err = 0xdeadbeef;
	const void *secret = NULL;
	size_t secret_len = 0;
	const lg_crypto_t *crypto = NULL;
	unsigned char salt[SALT_LEN];
	int fresh = 0; // a new encrypted file: LMDB makes it, then we stamp its salt
	struct stat st, named, made;

	// always do this
	mdb_flags |= MDB_NOSUBDIR;
#if SIZE_MAX < UINT64_MAX
	/* A plain 1 GiB job map may not fit in a 32-bit address space. Map
	 * individual chunks instead, as the encrypted path already does. */
	mdb_flags |= MDB_REMAP_CHUNKS;
#endif

	int r;
	// ignore MDB_RDONLY - key off of OS flags
	// see docs for open() - O_RDONLY is not a bit!
	if((flags & (O_RDONLY|O_WRONLY|O_RDWR)) == O_RDONLY){
		mdb_flags |= MDB_RDONLY;
		// disable NOSYNC/NOMETASYNC for readonly, as that burns another file descriptor
		mdb_flags &= ~(MDB_NOSYNC|MDB_NOMETASYNC);
	}else{
		mdb_flags &= ~MDB_RDONLY;
	}

	if(db->maxsize)
		db->maxsize = _page_floor(db->maxsize);

	lenv *le = malloc(sizeof(*le));
	if(!le){
		errno = ENOMEM;
		return ENOMEM;
	}
	memset(le, 0, sizeof(*le));
	db->env = le;

	r = pthread_mutex_init(&le->mutex, NULL);
	FAIL(r, err, r, fail);
	init_status++;

	r = pthread_cond_init(&le->cond, NULL);
	FAIL(r, err, r, fail);
	init_status++;

	// unless MDB_RDONLY is specified, lmdb will automatically create non-existant databases,
	// which is not what I want. Try to emulate standard unix open() flags:
	fd = open(path, flags, mode);
	FAIL(-1 == fd, err, errno, fail);
	created = (flags & (O_CREAT|O_EXCL)) == (O_CREAT|O_EXCL); // the file is ours: a failed open must not leave it behind
#ifdef LG_FAULT_INJECT
	db_fi_open_stage(DB_FI_OPENED, path);
#endif

	// LMDB opens by name again, so the name must keep pointing at this file until it has: a shared lock on the file holds
	// off whatever takes a name away (db_ns.c locks exclusively first), and the name is checked once the lock is held,
	// since a delete may have taken it between our open and the lock. Closing fd, below, lets go.
	while((r = flock(fd, LOCK_SH)) && EINTR == errno)
		;
	FAIL(r, err, errno, fail);
	r = fstat(fd, &st);
	FAIL(r, err, errno, fail);
	if(stat(path, &named) || named.st_ino != st.st_ino || named.st_dev != st.st_dev){
		created = 0; // the name is no longer ours to clean up
		FAIL(1, err, ENOENT, fail);
	}
#ifdef LG_FAULT_INJECT
	db_fi_open_stage(DB_FI_LOCKED, path);
#endif

	crypto = lg_crypto_get(db->lg, &secret, &secret_len);
	if(crypto){
		fresh = !st.st_size && !(mdb_flags & MDB_RDONLY);
		if(fresh){
			r = lg_random(salt, sizeof salt) ? EIO : 0;
		}else{
			// A plain file, or one that is not LMDB's, reads as whatever is at the offset; LMDB's own checks refuse it
			ssize_t n = pread(fd, salt, sizeof salt, SALT_OFF);
			r = n == (ssize_t)sizeof salt ? 0 : n < 0 ? errno : MDB_INVALID;
		}
		FAIL(r, err, r, fail);
		le->encrypted = 1;
	}

	// pad out such that we have at least padsize of headroom
	size_t mapsize = (1 + st.st_size / db->padsize) * db->padsize;
	if(db->maxsize && mapsize > db->maxsize)
		mapsize = db->maxsize > (size_t)st.st_size ? db->maxsize : _page_ceil(st.st_size); // never map less than the file

	// The file is open and locked above, so it cannot be what is missing when the open fails with ENOENT: that is a named
	// lock LMDB looks up (macOS keeps its locks as named POSIX semaphores), removed by another process's close between that
	// process finding itself the last user and this open finding the lock file in use. A fresh env either finds the
	// semaphores or makes them; the window is a few instructions wide, so a few attempts are plenty.
	for(int tries = 1; ENOENT == (r = env_open(le, path, mdb_flags, mode, ndbi, maxreaders, mapsize, crypto, secret, secret_len, salt)) && tries < 100; tries++){
		struct timespec pause = { 0, 1000000 };
		nanosleep(&pause, NULL);
	}

	// mdb_env_open can return EAGAIN somehow, but I think it really means:
	if(EAGAIN == r)
		r = EMFILE;
	FAIL(r, err, r, fail);

	r = mdb_env_get_fd(le->env, &db->fd);
	FAIL(r, err, r, fail);

	// the same file, under the lock above, unless something that ignores it moved the name (then nothing here is ours)
	r = fstat(db->fd, &made);
	FAIL(r, err, errno, fail);
	if(made.st_ino != st.st_ino || made.st_dev != st.st_dev){
		created = 0;
		FAIL(1, err, ENOENT, fail);
	}
	init_status++;

	if(fresh){
		// before the first commit writes an encrypted page
		ssize_t n = pwrite(fd, salt, sizeof salt, SALT_OFF);
		r = n == (ssize_t)sizeof salt ? 0 : n < 0 ? errno : EIO;
		if(!r && !(mdb_flags & (MDB_NOSYNC|MDB_NOMETASYNC)))
			r = OSAL_FDATASYNC(fd) ? errno : 0;
		FAIL(r, err, r, fail);
	}
	close(fd);
	fd = -1;

	r = mdb_env_get_maxkeysize(le->env) < DB_KEY_MAX ? EINVAL : 0; // pages too small for the one key limit every host shares
	FAIL(r, err, r, fail);

	if(dbis && ndbi){
		struct txn_t _txn;
		txn_t txn = &_txn;

		le->handles = malloc(sizeof(le->handles[0]) * ndbi);
		FAIL(!le->handles, err, errno, fail);
		init_status++;

		// open the indexes - try read-only first
		unsigned int txn_flags = MDB_RDONLY;
		r = db_txn_init(txn, db, NULL, txn_flags);
		FAIL(r, err, r, fail);

		int i;
		for(i = 0; i < ndbi; i++){
			int dbflags = dbis[i].flags;
			if(!dbis[i].name){
				r = EINVAL; // a NULL name would open the unnamed main DB, which holds the sub-db catalog
				txn_abort(txn);
				FAIL(r, err, r, fail);
			}
retry:
			dbflags = (txn_flags & MDB_RDONLY) ? (dbflags & ~MDB_CREATE) : (dbflags | MDB_CREATE);
			r = mdb_dbi_open(TXN(txn), dbis[i].name, dbflags, &le->handles[i]);
			if(DB_SUCCESS != r){
				if(MDB_NOTFOUND == r && (txn_flags & MDB_RDONLY)){
					// we were in read-only and a sub-db was missing
					// end txn
					txn_commit(txn);
					// switch to read-write
					txn_flags &= ~MDB_RDONLY;
					r = db_txn_init(txn, db, NULL, txn_flags);
					FAIL(r, err, r, fail);

					// and pick up where we left off
					goto retry;
				}else{
					txn_abort(txn);
				}
				FAIL(r, err, r, fail);
			}
			if(dbis[i].cmp){
				r = mdb_set_compare(TXN(txn), le->handles[i], (_db_cmp_func)dbis[i].cmp);
				if(r)
					txn_abort(txn);
				FAIL(r, err, r, fail);
			}
		}
		r = txn_commit(txn);
		FAIL(r, err, r, fail);
	}

	return DB_SUCCESS;

fail:
	fi_open_error("db_be_open fail", err);
	if(init_status < 3 && le->env){ // created, but the open (or an earlier step) failed: LMDB still wants it closed
		mdb_env_close(le->env);
		le->env = NULL;
	}
	switch(init_status){
		case 4:  free(le->handles);
			// fall through
		case 3:  mdb_env_close(le->env);
			// fall through
		case 2:  pthread_cond_destroy(&le->cond);
			// fall through
		case 1:  pthread_mutex_destroy(&le->mutex);
		default: break;
	}
	free(le);
	db->env = NULL;
	if(err == MDB_ENV_ENCRYPTION)
		lg_logf(db->lg, LG_SUB_DB, LG_LOG_ERROR, "%s: %s", path, crypto ? "not an encrypted file" : "an encrypted file, and no cipher is set");
	else if(err == MDB_CRYPTO_FAIL)
		lg_logf(db->lg, LG_SUB_DB, LG_LOG_ERROR, "%s: the pages do not decrypt: wrong key or cipher, or a damaged file", path);
	if(fd != -1)
		close(fd);
	if(created){
		char lock[PATH_MAX];
		unlink(path);
		if(snprintf(lock, sizeof lock, "%s-lock", path) < (int)sizeof lock)
			unlink(lock);
	}
	errno = err;
	return err;
}
