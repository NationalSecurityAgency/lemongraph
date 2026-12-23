#include<errno.h>
#include<dirent.h>
#include<fcntl.h>
#include<inttypes.h>
#include<limits.h>
#include<pthread.h>
#include<stdarg.h>
#include<stdio.h>
#include<stdlib.h>
#include<string.h>
#include<sys/stat.h>
#include<time.h>
#include<unistd.h>

#include<lg.h>

#include"static_assert.h"
#include"db.h"
#include"graph_int.h"
#include"hash.h"
#include"value.h"
#include"valcmp.h"
#include"lg_error_int.h"
#include"change.h"
#include"derive.h"
#include"flow_int.h"
#include"graph_sys.h"
#include"tbl.h"
#include"keys.h"
#include"jsb.h"
#include"lgutil.h"
#include "vint.h"
#include"merge.h"
#include"splice.h"

STATIC_ASSERT(sizeof(uint64_t) == sizeof(lg_txnid_t), "");
STATIC_ASSERT(sizeof(uint64_t) == sizeof(lg_logid_t), "");
STATIC_ASSERT(sizeof(uint64_t) == sizeof(lg_strid_t), "");
STATIC_ASSERT(LG_RDONLY == DB_RDONLY, "public flag out of step with db.h");

// stack room for the usual record _delete rewrites; a longer one (many key fields, a splice payload) takes the heap
#define MAX_LOGBUF (1 + esizeof(lg_strid_t) * 2 + esizeof(lg_logid_t) * 3)

#include"uic.h"

#define esizeof(x) (sizeof(x)+1)

// here's the deal - the actual key in the db is comprised of 3 serialized uints:
//	txnID: incrementing sequence of transaction numbers, starting at 1
//	       each write txn that caused the log to grow will get it's own txnID
//	start: first logID in the txn, will be >= 1
//	count: number of logIDs accumulated in the txn, will be >= 1
//
// when this function is called, at least one of the params will be an actual key as above
// if the txnID for the other decodes to zero, then it is a query operation. Decoding the second uint determines
//	whether the 3rd uint should be tested against (0) the txnID or (non-zero) the start/count range
//
// with one btree, this lets us quickly:
//	map txnID to logID range
//	map logID to containing txnID
static int magic_txnlog_cmp(const buffer_t *a, const buffer_t *b){
	int ia = 0, ib = 0;
	uint64_t ta, tb; // raw key fields: a txn id or a log id, by position
	decode(ta, a->data, ia);
	decode(tb, b->data, ib);
	if(!ta){
		// a is query, b is actual key in db
		decode(ta, a->data, ia);
		if(ta){
			decode(ta, a->data, ia);
			uint64_t start, count;
			decode(start, b->data, ib);
			if(ta < start)
				return -1;
			decode(count, b->data, ib);
			return ta >= (start + count);
		}
		// txnID query
		decode(ta, a->data, ia);
	}else if(!tb){
		// I don't believe this happens today, but just in case ...
		return - magic_txnlog_cmp(b, a);
	}
	return ta < tb ? -1 : ta > tb ? 1 : 0;
}

#define DBS (sizeof(DB_INFO)/sizeof(*DB_INFO))

// dense indices only: a gap would be a zeroed (NULL-named) entry, which opens the unnamed main DB holding the sub-db catalog
#define DB_LOG          0
#define DB_SCALAR       1
#define DB_SCALAR_IDX   2
#define DB_NODE_IDX     3
#define DB_EDGE_IDX     4
#define DB_PROP_IDX     5
#define DB_SRCNODE_IDX  6
#define DB_TGTNODE_IDX  7
#define DB_FLOW         LG_GRAPH_TBL_FLOW
#define DB_TASK         LG_GRAPH_TBL_TASK
#define DB_OPEN         LG_GRAPH_TBL_OPEN
#define DB_QUEUE        LG_GRAPH_TBL_QUEUE
#define DB_REPORT       LG_GRAPH_TBL_REPORT
#define DB_NAMES        LG_GRAPH_TBL_NAMES
#define DB_NAMES_IDX    LG_GRAPH_TBL_NAMES_IDX
#define DB_CLAIM        LG_GRAPH_TBL_CLAIM
#define DB_CHANGE       LG_GRAPH_TBL_CHANGE
#define DB_TXNLOG      17
#define DB_META        18
#define DB_PROPVAL     19
#define DB_OWNER_IDX   20
#define DB_DETAIL      LG_GRAPH_TBL_DETAIL
#define DB_DETAIL_IDX  LG_GRAPH_TBL_DETAIL_IDX

static dbi_t DB_INFO[] = {
	// lg_strid_t strID => bytes (append-only)
	[DB_SCALAR] = { "scalar", DB_INTEGERKEY, NULL },

	// uint64_t hash (8 bytes big-endian, seeded XXH3-64) => lg_strid_t strIDs[]
	[DB_SCALAR_IDX] = { "scalar_idx", DB_DUPSORT|DB_DUPFIXED|DB_INTEGERDUP, NULL },

	// varint_t logID => lg_entry_t (appends & updates)
	[DB_LOG] = { "log", 0, NULL },

	// varint_t [type, val, logID] => ''
	[DB_NODE_IDX] = { "node_idx", 0, NULL },

	// varint_t [type, val, src, tgt, logID]
	[DB_EDGE_IDX] = { "edge_idx", 0, NULL },

	// varint_t pid, key, logID => ''
	[DB_PROP_IDX] = { "prop_idx", 0, NULL },

	// varint_t node, type, edge => ''
	[DB_SRCNODE_IDX] = { "srcnode_idx", 0, NULL },

	// varint_t node, type, edge => ''
	[DB_TGTNODE_IDX] = { "tgtnode_idx", 0, NULL },

	// the flow and task state (core/flow.c and task.c; LG_GRAPH_TBL_* in tbl.h)
	// adapter id (uic varint, see names) then fid (varint) => the flow's varints, query, filter
	[DB_FLOW] = { "flow", 0, NULL },

	// task id (16 bytes) then a row type byte => the task's header (0: varints and its query), details (1: a jsb document) or
	// records (2: varints); see task_store. Separate rows so that the claims, touches and results that rewrite the header do not
	// rewrite the rest, and adjacent ones so that a task is one place in one tree
	[DB_TASK] = { "task", 0, NULL },

	// adapter id (uic varint), ready time (varint), task id (16 bytes) => the query of that open task; an adapter's open tasks
	// come in the order they become claimable
	[DB_OPEN] = { "open", 0, NULL },

	// the flow's key (adapter id, fid) then the sequence (varint) => the buffered record ids of one match (varints)
	[DB_QUEUE] = { "queue", 0, NULL },

	// report sequence (varint, job-wide, ascending) => who reported which task when, and the txn range it wrote
	// (core/audit.c; the audit trail)
	[DB_REPORT] = { "report", 0, NULL },

	// kind byte, varint_t id (from 1, ascending, never reused per kind) => the string (core/names.c: adapter names, the instance
	// strings adapters give); rows elsewhere name a string by its id
	[DB_NAMES] = { "names", 0, NULL },

	// kind byte, the string => varint_t id
	[DB_NAMES_IDX] = { "names_idx", 0, NULL },

	// claim sequence (varint, job-wide, ascending) => which adapter (and instance) claimed which task when (core/audit.c)
	[DB_CLAIM] = { "claim", 0, NULL },

	// txnID (varint) => which settings that txn changed, who changed them (names id) and why (core/change.c)
	[DB_CHANGE] = { "change", 0, NULL },

	// varint_t [txnID, start, count] => varint_t [node_count, edge_count] (append only)
	[DB_TXNLOG] = { "txnlog", 0, magic_txnlog_cmp },

	// ascii name => value; see META_* keys
	[DB_META] = { "meta", 0, NULL },

	// varint_t logID of a property's current splice-kind version => varint_t splices_since_checkpoint, varint_t
	// splice_bytes_since_checkpoint, then the whole current value (jsb). Exactly one entry per spliced property.
	[DB_PROPVAL] = { "propval", 0, NULL },

	// varint_t [owner, logID] => '': the property changes (a version, or a deletion of the property) of a node, an edge or
	// the job (owner 0), one per owner per log segment, leaving out an owner created in that segment. With the entity's own
	// record and its next (its deletion), the newest entry before a position gives its $updateID there in one seek, however
	// many properties it has.
	[DB_OWNER_IDX] = { "owner_idx", 0, NULL },

	// detailID (uint64_t) => a stored details value (core/detail.c: an encoding byte, then the jsb value, deflated or not);
	// append-only, each distinct value once. Audit rows and tasks name their details by this id
	[DB_DETAIL] = { "detail", DB_INTEGERKEY, NULL },

	// uint64_t hash (8 bytes big-endian, seeded XXH3-64) of the stored bytes => detailIDs[], as scalar_idx
	[DB_DETAIL_IDX] = { "detail_idx", DB_DUPSORT|DB_DUPFIXED|DB_INTEGERDUP, NULL }
};
STATIC_ASSERT(DB_DETAIL_IDX + 1 == sizeof(DB_INFO)/sizeof(*DB_INFO), "DB_INFO has a gap");

typedef uint64_t (*lg_graph_hash_fn)(const void *data, size_t len, uint64_t seed);

struct lg_graph_t{
	struct db_t db;
	lg_graph_hash_fn hash;
	uint64_t hash_seed; // per-job secret from meta; keeps hash collisions unpredictable to clients
	// the key schema (core/keys.h), read once at open: it never changes. [0] nodes, [1] edges
	uint8_t *keys;      // compact form, owned
	size_t keys_len;
	size_t nk[2];       // field counts
	char kcode[2][LG_KEYS_MAX];   // 's', 'n' or 'b'
	uint8_t knull[2][LG_KEYS_MAX]; // 1: the field may be null
	lg_keyfield_t kf[2][LG_KEYS_MAX]; // parsed fields; names point into keys
};

#define TXN_LG(txn) (((txn_t)(txn))->db->lg)
#define TXN_RW(txn) ((txn)->txn.rw)
#define TXN_RO(txn) ((txn)->txn.ro)
#define TXN_PARENT(txn) ((lg_graph_txn_t)(((txn_t)(txn))->parent))

// one row of the txnlog: txn `id` logged [start, start + count); nodes/edges are the graph's totals after it
typedef struct txn_info_t * txn_info_t;
struct txn_info_t{
	lg_txnid_t id;
	lg_logid_t start;
	lg_logid_t count;
	uint64_t nodes;
	uint64_t edges;
	uint64_t stamp; // microseconds since the epoch
};

struct lg_graph_txn_t{
	// everything after 'txn' is copied to a parent txn on commit success
	struct txn_t txn; // txn.err: the first failure (sticky), an lg_err_t
	lg_err_t last;    // the latest failure, sticky or not: what an argument error leaves behind

	lg_strid_t next_strID;
	uint64_t next_detailID;
	lg_logid_t next_logID;
	lg_logid_t begin_nextID;
	int64_t node_delta;
	int64_t edge_delta;
	lg_logid_t derive_pos;  // first log entry the derived-property pass has not seen (0 = begin_nextID)
	int64_t stamp_us;    // the stamp this txn's log is recorded with (the txnlog's), fixed on first use
	unsigned restore;    // LG_GRAPH_TXN_RESTORE: no derive pass, commits leave `modified` alone
	unsigned noncanonical; // LG_GRAPH_TXN_NONCANONICAL: raw setters skip the canonical-value assertion (tests)
	unsigned boundary_armed; // $enabled=true was written; the outermost commit records the boundary (once)
	unsigned sys_flags;      // the settings this txn's open log segment changed (LG_GRAPH_SYS_F_*): its change row (change.h)
	const lg_change_who_t *who; // borrowed until commit: who made the settings changes, under which roles, and why (NULL: not given)
	// the owner index's last entry from this txn: an owner changed again in the same log segment needs no second entry
	lg_logid_t owner_last, owner_at; // owner_at 0: none

	// one-entry caches of txnlog reads (a row never changes once written): the last row read, and the last as-of resolved
	struct txn_info_t row; // id 0: none
	lg_txnid_t asof_id;    // 0: none
	lg_logid_t asof_log;

	// everything from prev_id down may be copied to a parent txn on commit fail/abort
	// (iff the parent didn't already have it)
	lg_txnid_t prev_id;
	lg_logid_t prev_start;
	lg_logid_t prev_count;
	uint64_t prev_nodes;
	uint64_t prev_edges;
};

// copies the txn state from member offset `from` on (the members after `txn` are the state a nested txn shares with its parent)
static INLINE void _txn_copy_tail(lg_graph_txn_t dst, lg_graph_txn_t src, size_t from){
	memcpy((unsigned char *)dst + from, (unsigned char *)src + from, sizeof(*src) - from);
}

// Raw results (errno values, engine codes) become an lg_err_t here, once; the txn and everything above it holds lg_err_t only.
// _fail takes a raw result, _failc an lg_err_t; either records the first failure against the txn (commit refuses a txn
// with one). _arg is for a bad argument: reported, but the txn stays usable.
#define RAW_RECORDED (-1) // a raw stand-in for "the failure is already on the txn" (corruption if somehow it is not)

static inline lg_err_t _failc(lg_graph_txn_t txn, lg_err_t c){
	if(c){
		if(!txn->txn.err)
			txn->txn.err = c;
		txn->last = c;
	}
	return c;
}

static inline lg_err_t _fail(lg_graph_txn_t txn, int raw){
	return _failc(txn, RAW_RECORDED == raw ? (txn->txn.err ? (lg_err_t)txn->txn.err : LG_E_CORRUPT) : lg_err_from_raw(raw));
}

static inline lg_err_t _arg(lg_graph_txn_t txn, lg_err_t c){
	txn->last = c;
	return c;
}

lg_err_t lg_graph_txn_arg(lg_graph_txn_t txn, lg_err_t c){
	return _arg(txn, c);
}

// return 0 on error
static INLINE uint64_t _nextID(lg_graph_txn_t txn, const int consume, uint64_t * const cache, const int db1, const int venc){
	if(consume && TXN_RO(txn)){
		_arg(txn, LG_E_BAD_ARG);
		return 0;
	}

	int r;
	unsigned int i;
	uint64_t id = *cache;
	if(0 == id){
		struct cursor_t c;
		buffer_t key;
		r = txn_cursor_init(&c, (txn_t)txn, db1);
		if(DB_SUCCESS == r){
			r = cursor_get(&c, &key, NULL, DB_LAST);
			cursor_close(&c);
		}
		switch(r){
			case DB_SUCCESS:
				if(venc){
					i = 0;
					decode(id, key.data, i);
					if(i != key.size){
						_failc(txn, LG_E_CORRUPT);
						return 0;
					}
				}else{
					if(sizeof(id) != key.size){
						_failc(txn, LG_E_CORRUPT);
						return 0;
					}
					memcpy(&id, key.data, sizeof(id));
				}
				// fall through
			case DB_NOTFOUND:
				*cache = ++id;
				break;
			default:
				_fail(txn, r);
				return 0;
		}
	}
	if(consume && id && 0 == ++(*cache)){
		*cache = id;
		_arg(txn, LG_E_LIMIT);
		id = 0;
	}
	return id;
}

static INLINE lg_logid_t _graph_log_nextID(lg_graph_txn_t txn, int consume){
	return _nextID(txn, consume, &txn->next_logID, DB_LOG, 1);
}

// returns 1 for success; 0 if not found (readonly) or on error (txn error recorded)
static INLINE int __resolve_blob(lg_graph_txn_t txn, uint64_t *ret, char const *data, const size_t len, const int readonly, uint64_t * const cache, int db1, int db2){
	if(!data){
		_arg(txn, LG_E_BAD_ARG);
		return 0;
	}

	int r;
	size_t count;
	uint64_t id;
	uint8_t chk[8];
	int retval = 1;

	struct cursor_t c, idx;
	buffer_t val, vkey, ival, ikey = { .data = chk, .size = sizeof(chk) };

	*ret = 0;
	r = txn_cursor_init(&c, (txn_t)txn, db1);
	if(DB_SUCCESS != r){
		_fail(txn, r);
		return 0;
	}
	r = txn_cursor_init(&idx, (txn_t)txn, db2);
	if(DB_SUCCESS != r){
		_fail(txn, r);
		cursor_close(&c);
		return 0;
	}

	// the hash only picks the candidate list; every hit is confirmed by comparing the full bytes
	{
		lg_graph_t g = (lg_graph_t)txn->txn.db;
		be64_put(chk, g->hash(data, len, g->hash_seed));
	}

	r = cursor_get(&idx, &ikey, &ival, DB_SET_KEY);
	if(DB_SUCCESS == r){
		r = cursor_count(&idx, &count);
		if(DB_SUCCESS != r)
			goto fail;
		// initialize vkey to the first dup's strID once before the loop;
		// inside the loop DB_NEXT_DUP advances it.
		memcpy(&vkey, &ival, sizeof(ival));
		while(1){
			// query main db
			r = cursor_get(&c, &vkey, &val, DB_SET_KEY);
			if(DB_SUCCESS != r){
				if(DB_NOTFOUND == r)
					r = EILSEQ; // the index names a string that is not stored
				goto fail;
			}
			if(val.size == len && memcmp(val.data, data, len) == 0){
				if(sizeof(*ret) != vkey.size){
					r = EILSEQ;
					goto fail;
				}
				memcpy(ret, vkey.data, sizeof(*ret));
				goto done;
			}
			if(0 == --count)
				break;
			r = cursor_get(&idx, &ikey, &vkey, DB_NEXT_DUP);
			if(DB_SUCCESS != r){
				if(DB_NOTFOUND == r)
					r = EILSEQ; // fewer entries than the index counted
				goto fail;
			}
		}
		r = DB_NOTFOUND;
	}
	if(DB_NOTFOUND != r)
		goto fail;

	// no key at all, or no matching strings

	// bail out now for read-only requests
	if(readonly){
		retval = 0;
		goto done;
	}

	// figure out next ID to use
	id = _nextID(txn, 1, cache, db1, 0);
	if(!id){
		// _nextID recorded the failure
		retval = 0;
		goto done;
	}
	*ret = id;

	// store new string in db
	vkey.size = sizeof(id);
	vkey.data = &id;
	val.size = len;
	r = cursor_put(&c, &vkey, &val, DB_APPEND|DB_RESERVE);
	if(DB_SUCCESS != r)
		goto fail;
	memcpy(val.data, data, len);

	// and add index entry
	ikey.data = chk;
	ikey.size = sizeof(chk);
	r = cursor_put(&idx, &ikey, &vkey, DB_APPENDDUP);
	if(DB_SUCCESS != r)
		goto fail;

done:
	cursor_close(&c);
	cursor_close(&idx);
	return retval;
fail:
	_fail(txn, r);
	*ret = 0;
	retval = 0;
	goto done;
}

static INLINE int _string_resolve(lg_graph_txn_t txn, lg_strid_t *ret, void const *data, const size_t len, int readonly){
	if(NULL == data){
		if(len){
			_arg(txn, LG_E_BAD_ARG);
			return 0;
		}
		*ret = 0;
		return 1;
	}
	return __resolve_blob(txn, ret, data, len, readonly, &txn->next_strID, DB_SCALAR, DB_SCALAR_IDX);
}

// 0 and *x set, or -1 if the varint runs past the buffer
static int _uget(const uint8_t *p, size_t size, size_t *i, uint64_t *x){
	if(*i >= size || *i + enclen(p, *i) > size)
		return -1;
	decode(*x, p, *i);
	return 0;
}

/* The newest record of index db_idx under the prefix kbuf (klen bytes) as of asof: e's id, rectype and next, and the record's
 * bytes after rectype and next (their length in *rest), or NULL with e->id 0 when there is none or on failure (on the txn). */
static INLINE uint8_t *__lookup(lg_graph_txn_t txn, lg_entry_t *e, const int db_idx, uint8_t *kbuf, size_t klen, const lg_txnid_t asof, size_t *rest){
	const lg_logid_t before = lg_graph_asof_log(txn, asof);
	struct cursor_t idx;
	buffer_t key = { klen, kbuf }, data = { 0, NULL };
	db_cursor_op op = -1;
	uint8_t *logbuf = NULL;

	e->id = 0;

	int r = txn_cursor_init(&idx, (txn_t)txn, db_idx);
	if(DB_SUCCESS != r){
		_fail(txn, r);
		return NULL;
	}

	// use before to seek just past our target
	if(before)
		encode(before, kbuf, key.size);
	else
		kbuf[key.size++] = 0xff;
	r = cursor_get(&idx, &key, &data, DB_SET_RANGE);
	if(DB_SUCCESS == r){ // back up one record
		op = DB_PREV;
	}else if(DB_NOTFOUND == r){ // no records larger than target - try last record
		op = DB_LAST;
	}else{
		goto fail;
	}

	r = cursor_get(&idx, &key, &data, op);
	if(DB_SUCCESS == r){
		r = cursor_get(&idx, &key, &data, DB_GET_CURRENT);
		if(DB_SUCCESS != r)
			goto fail;
		// the record before can be another owner's, with a shorter key: only a longer one can share the prefix
		if(key.size > klen && memcmp(key.data, kbuf, klen) == 0){
			uint8_t buf[esizeof(e->id)];

			// harvest id: the rest of the key
			size_t at = klen;
			if(_uget(key.data, key.size, &at, &e->id) || at != key.size || !e->id){
				e->id = 0;
				r = EILSEQ;
				goto fail;
			}

			// now pull log entry to fill in .next
			key.size = 0;
			key.data = buf;
			encode(e->id, buf, key.size);
			r = db_get((txn_t)txn, DB_LOG, &key, &data);
			if(DB_SUCCESS != r){
				e->id = 0;
				if(DB_NOTFOUND == r)
					r = EILSEQ; // the index names a log record that is not stored
				goto fail;
			}
			const uint8_t rt = data.size ? *(uint8_t *)data.data : 0;
			if(!data.size || (e->rectype != rt && !(LG_GRAPH_PROP == e->rectype && LG_GRAPH_SPLICE == rt))){
				e->id = 0;
				r = EILSEQ;
				goto fail;
			}
			e->rectype = rt;
			klen = 1;
			if(_uget(data.data, data.size, &klen, &e->next)){
				e->id = 0;
				r = EILSEQ;
				goto fail;
			}
			if(e->next && (0 == before || e->next < before)){
				e->id = 0;
			}else{
				logbuf = &((uint8_t *)data.data)[klen];
				*rest = data.size - klen;
				e->is_new = 0;
			}
		}
	}else if(DB_NOTFOUND != r){
		goto fail;
	}

	cursor_close(&idx);
	return logbuf;
fail:
	_fail(txn, r);
	e->id = 0;
	cursor_close(&idx);
	return NULL;
}

#define KEYBUF_NODE (LG_KEYS_MAX * esizeof(lg_strid_t) + esizeof(lg_logid_t))
#define KEYBUF_EDGE (LG_KEYS_MAX * esizeof(lg_strid_t) + 3 * esizeof(lg_logid_t))

static INLINE size_t _nk(lg_graph_txn_t txn, int edges){
	return ((lg_graph_t)txn->txn.db)->nk[edges];
}

#define NODE_SIZE(nk) (offsetof(struct lg_node_t, key) + (nk) * sizeof(lg_strid_t))
#define EDGE_SIZE(nk) (offsetof(struct lg_edge_t, key) + (nk) * sizeof(lg_strid_t))

// the identity key fields of a node (edges = 0) or an edge, as varints appended to buf at *len
static INLINE void _keys_encode(lg_graph_txn_t txn, int edges, const lg_strid_t *key, uint8_t *buf, size_t *len){
	for(size_t i = 0, nk = _nk(txn, edges); i < nk; i++)
		encode(key[i], buf, *len);
}

// -1 when the fields run past the size bytes at buf
static INLINE int _keys_decode(lg_graph_txn_t txn, int edges, lg_strid_t *key, const uint8_t *buf, size_t size, size_t *len){
	for(size_t i = 0, nk = _nk(txn, edges); i < nk; i++)
		if(_uget(buf, size, len, &key[i]))
			return -1;
	return 0;
}

static INLINE lg_logid_t _node_lookup(lg_graph_txn_t txn, lg_node_t *e, lg_txnid_t asof){
	uint8_t kbuf[KEYBUF_NODE];
	size_t klen = 0;
	_keys_encode(txn, 0, e->key, kbuf, &klen);
	size_t rest;
	__lookup(txn, (lg_entry_t *)e, DB_NODE_IDX, kbuf, klen, asof, &rest);
	return e->id;
}

static INLINE lg_logid_t _edge_lookup(lg_graph_txn_t txn, lg_edge_t *e, lg_txnid_t asof){
	uint8_t kbuf[KEYBUF_EDGE];
	size_t klen = 0;
	_keys_encode(txn, 1, e->key, kbuf, &klen);
	encode(e->src,  kbuf, klen);
	encode(e->tgt,  kbuf, klen);
	size_t rest;
	__lookup(txn, (lg_entry_t *)e, DB_EDGE_IDX, kbuf, klen, asof, &rest);
	return e->id;
}

static INLINE lg_logid_t _prop_lookup(lg_graph_txn_t txn, lg_prop_t *e, lg_txnid_t asof){
	uint8_t *logbuf, kbuf[esizeof(e->pid) + esizeof(e->key) + esizeof(e->id)];
	size_t klen = 0;
	encode(e->pid, kbuf, klen);
	encode(e->key, kbuf, klen);
	size_t rest = 0;
	logbuf = __lookup(txn, (lg_entry_t *)e, DB_PROP_IDX, kbuf, klen, asof, &rest);
	if(logbuf && LG_GRAPH_SPLICE == e->rectype){
		e->val = LG_VAL_SPLICE;
	}else if(logbuf){
		uint64_t skip;
		klen = 0;
		if(_uget(logbuf, rest, &klen, &skip) || _uget(logbuf, rest, &klen, &skip) || _uget(logbuf, rest, &klen, &e->val)){ // pid, key, then the value
			_failc(txn, LG_E_CORRUPT);
			e->id = 0;
		}
	}
	e->rectype = LG_GRAPH_PROP;
	return e->id;
}

static INLINE lg_graph_iter_t _graph_entry_idx(lg_graph_txn_t txn, int dbi, lg_logid_t id, lg_txnid_t asof);
lg_graph_iter_t lg_graph_iter_concat(unsigned int count, ...);

// records that record id, a property version or a property's deletion, changed owner (a node, an edge, or 0 for the job);
// 0 on success, else the error (recorded on the txn). $updateID needs the txn of an owner's newest change, not each
// record, so one entry per owner per log segment is enough: an owner created in this segment needs none (its own record
// gives the txn), and a record of the owner the txn indexed last, in the same segment, adds none. (A nested txn starts
// with its parent's memory of that and hands it back only when it commits, so an aborted child's entry is never counted on.)
static INLINE lg_err_t _owner_index(lg_graph_txn_t txn, lg_logid_t owner, lg_logid_t id){
	if(owner >= txn->begin_nextID || (txn->owner_at && txn->owner_at >= txn->begin_nextID && txn->owner_last == owner))
		return 0;
	txn->owner_last = owner;
	txn->owner_at = id;
	uint8_t kbuf[2 * esizeof(id)];
	buffer_t key = { 0, kbuf }, data = { 0, NULL };
	encode(owner, kbuf, key.size);
	encode(id, kbuf, key.size);
	int r = db_put((txn_t)txn, DB_OWNER_IDX, &key, &data, 0);
	return r ? _fail(txn, r) : 0;
}

// Marks record oldrecID replaced or deleted by newrecID. deletion: newrecID is a deletion record naming oldrecID itself,
// which the owner index takes when oldrecID is a property (a node or edge has its deletion in its own next, and so do
// the edges and properties a deletion takes with it; a replacing version indexes itself). Returns 0 on success, else the
// error (also recorded against the txn).
static lg_err_t _delete(lg_graph_txn_t txn, const lg_logid_t newrecID, const lg_logid_t oldrecID, const int deletion){
	uint8_t kbuf[esizeof(newrecID)], stack[MAX_LOGBUF], *mem = stack;
	buffer_t key = { 0, kbuf }, olddata, newdata = { 1, NULL };
	int r, tail, tlen;
	lg_err_t e = LG_OK;
	lg_graph_iter_t iter;
	lg_entry_t *child;

	// update existing log entry - first fetch current
	encode(oldrecID, kbuf, key.size);
	r = db_get((txn_t)txn, DB_LOG, &key, &olddata);
	if(DB_SUCCESS != r)
		return _fail(txn, r);

	// a property's deletion changes its owner: the node, edge or job
	const uint8_t oldrt = olddata.size ? *(uint8_t *)olddata.data : 0xff;
	if(deletion && (LG_GRAPH_PROP == oldrt || LG_GRAPH_SPLICE == oldrt)){
		lg_logid_t owner;
		size_t at = 1;
		uint64_t next;
		if(_uget(olddata.data, olddata.size, &at, &next) || _uget(olddata.data, olddata.size, &at, &owner))
			return _failc(txn, LG_E_CORRUPT);
		if(_owner_index(txn, owner, newrecID))
			return txn->txn.err;
		// the put may have moved the map's pages: read the record again
		r = db_get((txn_t)txn, DB_LOG, &key, &olddata);
		if(DB_SUCCESS != r)
			return _fail(txn, r);
	}

	// a splice record carries its payload: the rewritten copy needs room for it
	if(olddata.size + esizeof(newrecID) > sizeof(stack)){
		mem = lg_mem_alloc(TXN_LG(txn), olddata.size + esizeof(newrecID));
		if(!mem)
			return _failc(txn, LG_E_NOMEM);
	}
	newdata.data = mem;

	// copy rectype (size already set to 1)
	const uint8_t rectype = *mem = *(uint8_t *)olddata.data;

	// fill in new nextID
	encode(newrecID, mem, newdata.size);

	// append remainder of original record
	tail = 1 + enclen(olddata.data, 1);
	tlen = olddata.size - tail;
	memcpy(&mem[newdata.size], &((uint8_t *)olddata.data)[tail], tlen);
	newdata.size += tlen;

	// store
	r = db_put((txn_t)txn, DB_LOG, &key, &newdata, 0);
	if(mem != stack)
		lg_mem_free(mem);
	if(DB_SUCCESS != r)
		return _fail(txn, r);

	// a superseded or deleted splice version is no longer the current one: its materialized value goes
	if(LG_GRAPH_SPLICE == rectype){
		r = db_del((txn_t)txn, DB_PROPVAL, &key, NULL);
		if(DB_SUCCESS != r && DB_NOTFOUND != r)
			return _fail(txn, r);
	}

	// recursively delete item properties, and edges if item is a node
	if(LG_GRAPH_NODE == rectype){
		iter = lg_graph_iter_concat(3,
			_graph_entry_idx(txn, DB_PROP_IDX, oldrecID, 0),
			_graph_entry_idx(txn, DB_SRCNODE_IDX, oldrecID, 0),
			_graph_entry_idx(txn, DB_TGTNODE_IDX, oldrecID, 0));
		txn->node_delta--;
	}else{
		if(LG_GRAPH_EDGE == rectype)
			txn->edge_delta--;
		iter = _graph_entry_idx(txn, DB_PROP_IDX, oldrecID, 0);
	}
	if(!iter)
		return _fail(txn, RAW_RECORDED);
	while((child = lg_graph_iter_next(iter))){
		e = _delete(txn, newrecID, child->id, 0); // the deleted entity's next covers its edges and properties
		lg_mem_free(child);
		if(e)
			break;
	}
	lg_graph_iter_close(iter);
	return e ? e : (lg_err_t)txn->txn.err;
}

static INLINE lg_logid_t _log_append(lg_graph_txn_t txn, uint8_t *dbuf, size_t dlen, lg_logid_t delID){
	int r;
	lg_logid_t id;
	uint8_t kbuf[esizeof(id)];
	buffer_t key = { 0, kbuf }, data = { dlen, dbuf };

	id = _graph_log_nextID(txn, 1);
	if(!id)
		return 0;

	if(delID){
		if(_delete(txn, id, delID, LG_GRAPH_DELETION == dbuf[0]))
			return 0;
	}

	encode(id, kbuf, key.size);

	r = db_put((txn_t)txn, DB_LOG, &key, &data, DB_APPEND);
	if(DB_SUCCESS != r){
		_fail(txn, r);
		return 0;
	}
	return id;
}

// A root property record (a whole value, a splice or a deletion) of a setting marks it changed in the txn's open log
// segment, so its change row (change.h) follows the log, whichever path wrote the record, a restore's replay included.
static void _sys_mark(lg_graph_txn_t txn, const lg_prop_t *e){
	size_t n;
	const char *k;
	if(e->pid || !(k = lg_graph_string(txn, e->key, &n)))
		return; // a failed read is on the txn
	txn->sys_flags |= lg_graph_sys_flag(k, n);
}

// '$' keys are virtual fields or system settings; like a write, an unset refuses them unless it came through a sys entry point
static INLINE void _entry_unset_k(lg_graph_txn_t txn, lg_logid_t id, const void *key, size_t klen, int sys){
	if(!sys && klen && '$' == *(const char *)key){
		_arg(txn, LG_E_RESERVED_KEY);
		return;
	}
	struct lg_prop_t p = { .pid = id, .rectype = LG_GRAPH_PROP };
	if(_string_resolve(txn, &p.key, key, klen, 1)){
		if(_prop_lookup(txn, &p, 0))
			lg_graph_delete(txn, (lg_entry_t *)&p);
	}
}

static INLINE void _entry_unset(lg_graph_txn_t txn, lg_logid_t id, const void *key, size_t klen){
	_entry_unset_k(txn, id, key, klen, 0);
}

// whether a log record is still current (nothing replaced or deleted it); -1 if it cannot be read, with the txn failed
static int _log_live(lg_graph_txn_t txn, lg_logid_t id){
	uint8_t kbuf[esizeof(id)];
	buffer_t key = { 0, kbuf }, data;
	lg_logid_t next;
	size_t i = 1; // past the rectype

	encode(id, kbuf, key.size);
	int r = db_get((txn_t)txn, DB_LOG, &key, &data);
	if(DB_SUCCESS != r){
		_fail(txn, r);
		return -1;
	}
	if(data.size < 2)
		return 1;
	decode(next, data.data, i);
	return !next;
}

static INLINE lg_logid_t _entry_delete(lg_graph_txn_t txn, lg_logid_t delID){
	uint8_t dbuf[1 + esizeof(delID)];
	size_t dlen = 0;

	// deleting a record twice would rewrite its `next` and skew the node/edge counts; refuse before an id is consumed
	if(TXN_RW(txn) && !txn->txn.err){
		const int live = _log_live(txn, delID);
		if(live < 0)
			return 0;
		if(!live){
			_arg(txn, LG_E_NOT_FOUND);
			return 0;
		}
	}

	dbuf[dlen++] = LG_GRAPH_DELETION;
	encode(delID, dbuf, dlen);

	return _log_append(txn, dbuf, dlen, delID);
}

static INLINE lg_logid_t _node_append(lg_graph_txn_t txn, lg_node_t *e, lg_logid_t delID){
	uint8_t dbuf[1 + esizeof(e->next) + LG_KEYS_MAX * esizeof(lg_strid_t)];
	size_t dlen = 0;

	dbuf[dlen++] = e->rectype;
	encode(e->next, dbuf, dlen);
	_keys_encode(txn, 0, e->key, dbuf, &dlen);

	return e->id = _log_append(txn, dbuf, dlen, delID);
}

static INLINE lg_logid_t _edge_append(lg_graph_txn_t txn, lg_edge_t *e, lg_logid_t delID){
	uint8_t dbuf[1 + esizeof(e->next) + LG_KEYS_MAX * esizeof(lg_strid_t) + esizeof(e->src) + esizeof(e->tgt)];
	size_t dlen = 0;

	dbuf[dlen++] = e->rectype;
	encode(e->next, dbuf, dlen);
	_keys_encode(txn, 1, e->key, dbuf, &dlen);
	encode(e->src,  dbuf, dlen);
	encode(e->tgt,  dbuf, dlen);

	return e->id = _log_append(txn, dbuf, dlen, delID);
}

static INLINE lg_logid_t _prop_append(lg_graph_txn_t txn, lg_prop_t *e, lg_logid_t delID){
	uint8_t dbuf[1 + esizeof(e->next) + esizeof(e->pid) + esizeof(e->key) + esizeof(e->val)];
	size_t dlen = 0;

	dbuf[dlen++] = e->rectype;
	encode(e->next, dbuf, dlen);
	encode(e->pid,  dbuf, dlen);
	encode(e->key,  dbuf, dlen);
	encode(e->val,  dbuf, dlen);

	if((e->id = _log_append(txn, dbuf, dlen, delID)))
		_sys_mark(txn, e);
	return e->id;
}


// index writers return 0 on success, else the error (also recorded against the txn)
static INLINE lg_err_t _node_index(lg_graph_txn_t txn, lg_node_t *e){
	uint8_t kbuf[KEYBUF_NODE];
	buffer_t key = { 0, kbuf };
	buffer_t data = { 0, NULL };

	_keys_encode(txn, 0, e->key, kbuf, &key.size);
	encode(e->id,   kbuf, key.size);
	int r = db_put((txn_t)txn, DB_NODE_IDX, &key, &data, 0);
	return r ? _fail(txn, r) : 0;
}

static INLINE lg_err_t _edge_index(lg_graph_txn_t txn, lg_edge_t *e){
	uint8_t kbuf[KEYBUF_EDGE];
	buffer_t key = { 0, kbuf };
	buffer_t data = { 0, NULL };
	int r;

	_keys_encode(txn, 1, e->key, kbuf, &key.size);
	encode(e->src,  kbuf, key.size);
	encode(e->tgt,  kbuf, key.size);
	encode(e->id,   kbuf, key.size);
	r = db_put((txn_t)txn, DB_EDGE_IDX, &key, &data, 0);
	if(r)
		return _fail(txn, r);

	key.size = 0;
	encode(e->src, kbuf, key.size);
	encode(e->key[0], kbuf, key.size);
	encode(e->id,  kbuf, key.size);
	r = db_put((txn_t)txn, DB_SRCNODE_IDX, &key, &data, 0);
	if(r)
		return _fail(txn, r);

	key.size = 0;
	encode(e->tgt, kbuf, key.size);
	encode(e->key[0], kbuf, key.size);
	encode(e->id,  kbuf, key.size);
	r = db_put((txn_t)txn, DB_TGTNODE_IDX, &key, &data, 0);
	return r ? _fail(txn, r) : 0;
}

static INLINE lg_err_t _prop_index(lg_graph_txn_t txn, lg_prop_t *e){
	uint8_t kbuf[esizeof(e->pid) + esizeof(e->key) + esizeof(e->id)];
	buffer_t key = { 0, kbuf };
	buffer_t data = { 0, NULL };

	encode(e->pid, kbuf, key.size);
	encode(e->key, kbuf, key.size);
	encode(e->id,  kbuf, key.size);
	int r = db_put((txn_t)txn, DB_PROP_IDX, &key, &data, 0);
	if(r)
		return _fail(txn, r);
	return _owner_index(txn, e->pid, e->id);
}


// ---- property values: whole-value records and splices ----
//
// A property's value is one jsb document. A version is stored either whole (a LG_GRAPH_PROP record naming a scalar-table
// string) or as a LG_GRAPH_SPLICE record: `next pid key parent` and then its regions (splice.h), meaning "the value of the
// version logged at `parent`, with each region's bytes replaced by its payload". The current spliced
// version also keeps its whole value in DB_PROPVAL, so reads and writes of current values never walk a chain; older
// versions are rebuilt from the nearest whole-value record (a checkpoint) by applying the splices forward.
#define SPLICE_MIN_VALUE 256 // smaller values are cheap to keep whole
#ifndef SPLICE_CKPT_N
#define SPLICE_CKPT_N    4096 // a whole-value record at least every this many splices (tests may build with a smaller one) ...
#endif
// ... or sooner, once the splices since the last one total as many bytes as the value: bounds as-of read cost and the
// log's growth at a small multiple of the value size

#define SPLICE_REGION_COST 24 // what a region is reckoned to cost on top of its payload, deciding between a splice and a whole value
#define SPLICE_MAX_REGIONS 256 // a write that needs more is stored whole

typedef struct { uint64_t next, pid, key, parent; const uint8_t *regs; size_t rn; } splice_t;

static int _splice_parse(const buffer_t *d, splice_t *s){
	const uint8_t *p = d->data;
	size_t i = 1;
	uint64_t *f[] = { &s->next, &s->pid, &s->key, &s->parent };
	if(!d->size || LG_GRAPH_SPLICE != p[0])
		return EILSEQ;
	for(size_t k = 0; k < sizeof(f) / sizeof(*f); k++)
		if(_uget(p, d->size, &i, f[k]))
			return EILSEQ;
	s->regs = p + i;
	s->rn = d->size - i; // checked against the parent's value when applied
	return 0;
}

// the materialized value of a current splice-kind version; DB_NOTFOUND if there is none
static int _propval_get(lg_graph_txn_t txn, lg_logid_t id, lg_pv_t *pv, uint64_t *nsplice, uint64_t *nbytes){
	uint8_t kbuf[esizeof(id)];
	buffer_t key = { 0, kbuf }, data;
	encode(id, kbuf, key.size);
	int r = db_get((txn_t)txn, DB_PROPVAL, &key, &data);
	if(DB_SUCCESS != r)
		return r;
	size_t i = 0;
	uint64_t a, b;
	if(_uget(data.data, data.size, &i, &a) || _uget(data.data, data.size, &i, &b))
		return EILSEQ;
	if(nsplice)
		*nsplice = a;
	if(nbytes)
		*nbytes = b;
	pv->p = (const uint8_t *)data.data + i;
	pv->n = data.size - i;
	pv->own = NULL;
	return DB_SUCCESS;
}

typedef struct { const uint8_t *p; size_t n; } piece_t;

static void _piece_add(piece_t *a, size_t *n, const uint8_t *p, size_t len){
	if(len){
		a[*n].p = p;
		a[(*n)++].n = len;
	}
}

// appends the bytes [from, to) of the value the pieces pa make to pb; the cursor (piece *j, which starts at byte *at) only
// moves forward, so the calls for one splice must come in byte order
static void _pieces_copy(const piece_t *pa, size_t np, size_t *j, size_t *at, size_t from, size_t to, piece_t *pb, size_t *nb){
	while(from < to && *j < np){
		const size_t end = *at + pa[*j].n;
		if(end <= from){
			*at = end;
			(*j)++;
			continue;
		}
		const size_t stop = to < end ? to : end;
		_piece_add(pb, nb, pa[*j].p + (from - *at), stop - from);
		from = stop;
	}
}

// rebuilds the value of the version logged at id: walks parent pins back to a whole-value record, then applies the
// splices oldest first on a piece list, so the value is copied once however many splices there are
static lg_err_t _pv_rebuild(lg_graph_txn_t txn, lg_logid_t id, lg_pv_t *pv){
	int r = _propval_get(txn, id, pv, NULL, NULL);
	if(DB_NOTFOUND != r)
		return r ? _fail(txn, r) : 0;
	splice_t *st = NULL;
	piece_t *pa = NULL, *pb = NULL, *pbase = NULL;
	size_t cnt = 0, cap = 0, blen = 0, nreg = 0;
	const uint8_t *base = NULL;
	lg_logid_t cur = id;
	for(;;){
		uint8_t kb[esizeof(cur)];
		buffer_t key = { 0, kb }, d;
		encode(cur, kb, key.size);
		r = db_get((txn_t)txn, DB_LOG, &key, &d);
		if(DB_SUCCESS != r){
			r = DB_NOTFOUND == r ? EILSEQ : r;
			goto fail;
		}
		if(!d.size){
			r = EILSEQ;
			goto fail;
		}
		const uint8_t rt = *(const uint8_t *)d.data;
		if(LG_GRAPH_PROP == rt){
			size_t i = 1;
			uint64_t f[4]; // next pid key val
			for(int k = 0; k < 4; k++){
				if(_uget(d.data, d.size, &i, &f[k])){
					r = EILSEQ;
					goto fail;
				}
			}
			if(f[3]){
				base = (const uint8_t *)lg_graph_string(txn, f[3], &blen);
				if(!base){
					r = RAW_RECORDED;
					goto fail;
				}
			}
			break;
		}
		if(LG_GRAPH_SPLICE != rt){
			r = EILSEQ;
			goto fail;
		}
		if(cnt == cap){
			cap = cap ? cap * 2 : 16;
			splice_t *n = lg_mem_alloc(TXN_LG(txn), cap * sizeof(*st));
			if(!n){
				r = ENOMEM;
				goto fail;
			}
			if(cnt)
				memcpy(n, st, cnt * sizeof(*st));
			lg_mem_free(st);
			st = n;
		}
		size_t k;
		if((r = _splice_parse(&d, &st[cnt])) || !st[cnt].parent || st[cnt].parent >= cur || lg_splice_check(st[cnt].regs, st[cnt].rn, SIZE_MAX, NULL, NULL, &k)){
			r = EILSEQ;
			goto fail;
		}
		nreg += k;
		cur = st[cnt++].parent;
	}
	// each region adds its payload and splits at most one piece: 1 + 2 * nreg pieces at most
	pbase = pa = lg_mem_alloc(TXN_LG(txn), 2 * (2 * nreg + 3) * sizeof(*pa));
	if(!pa){
		r = ENOMEM;
		goto fail;
	}
	pb = pa + 2 * nreg + 3;
	size_t np = 0, total = blen;
	_piece_add(pa, &np, base, blen);
	for(size_t k = cnt; k-- > 0;){
		const splice_t *s = &st[k];
		size_t vn;
		if(lg_splice_check(s->regs, s->rn, total, &vn, NULL, NULL)){
			r = EILSEQ;
			goto fail;
		}
		size_t nb = 0, j = 0, at = 0, pos = 0;
		const uint8_t *q = s->regs;
		lg_splice_region_t g;
		while(lg_splice_next(&q, s->regs + s->rn, &g) > 0){
			_pieces_copy(pa, np, &j, &at, pos, pos + g.gap, pb, &nb);
			_piece_add(pb, &nb, g.pay, g.plen);
			pos += g.gap + g.len;
		}
		_pieces_copy(pa, np, &j, &at, pos, total, pb, &nb);
		piece_t *t = pa;
		pa = pb;
		pb = t;
		np = nb;
		total = vn;
	}
	uint8_t *out = lg_mem_alloc(TXN_LG(txn), total ? total : 1);
	if(!out){
		r = ENOMEM;
		goto fail;
	}
	for(size_t j = 0, o = 0; j < np; o += pa[j++].n)
		memcpy(out + o, pa[j].p, pa[j].n);
	pv->p = out;
	pv->n = total;
	pv->own = out;
	r = 0;
fail:
	lg_mem_free(st);
	lg_mem_free(pbase);
	return r ? _fail(txn, r) : 0;
}

lg_err_t lg_graph_prop_value(lg_graph_txn_t txn, lg_prop_t *p, lg_pv_t *pv){
	pv->p = NULL;
	pv->n = 0;
	pv->own = NULL;
	if(LG_VAL_SPLICE == p->val)
		return _pv_rebuild(txn, p->id, pv);
	if(!p->val)
		return LG_OK;
	pv->p = (const uint8_t *)lg_graph_string(txn, p->val, &pv->n);
	return pv->p ? LG_OK : _fail(txn, RAW_RECORDED);
}

void lg_graph_pv_free(lg_pv_t *pv){
	lg_mem_free(pv->own);
	pv->p = NULL;
	pv->n = 0;
	pv->own = NULL;
}

char *lg_graph_prop_json(lg_graph_txn_t txn, lg_prop_t *p, size_t *len){
	lg_pv_t pv;
	char *json = NULL;
	size_t jlen;
	if(lg_graph_prop_value(txn, p, &pv))
		return NULL;
	if(!pv.p){
		_arg(txn, LG_E_BAD_ARG);
	}else{
		lg_err_t r = lg_value_decode(TXN_LG(txn), pv.p, pv.n, &json, &jlen);
		if(r){
			_arg(txn, LG_E_BAD_ARG == r ? LG_E_CORRUPT : r);
			json = NULL;
		}else{
			*len = jlen;
		}
	}
	lg_graph_pv_free(&pv);
	return json;
}

// Appends the splice record (parent oldid, then the encoded regions: rn bytes at regs, pay of them payload) and the
// materialized value v. e has pid and key.
static lg_logid_t _prop_splice(lg_graph_txn_t txn, lg_prop_t *e, lg_logid_t oldid, const uint8_t *regs, size_t rn, size_t pay,
                            const uint8_t *v, size_t vlen, uint64_t nsp, uint64_t nbytes){
	uint8_t hdr[2 * 9], *dbuf = lg_mem_alloc(TXN_LG(txn), 1 + 4 * 9 + rn);
	size_t dlen = 0, hlen = 0;
	if(!dbuf){
		_failc(txn, LG_E_NOMEM);
		return e->id = 0;
	}
	dbuf[dlen++] = LG_GRAPH_SPLICE;
	encode((uint64_t)0, dbuf, dlen);
	encode((uint64_t)e->pid, dbuf, dlen);
	encode((uint64_t)e->key, dbuf, dlen);
	encode((uint64_t)oldid, dbuf, dlen);
	memcpy(dbuf + dlen, regs, rn);
	dlen += rn;
	const lg_logid_t id = _log_append(txn, dbuf, dlen, oldid);
	lg_mem_free(dbuf);
	if(!id)
		return e->id = 0;
	e->id = id;
	e->val = LG_VAL_SPLICE;
	e->next = 0;
	e->is_new = 1;
	_sys_mark(txn, e);

	encode(nsp + 1, hdr, hlen);
	encode(nbytes + pay, hdr, hlen);
	uint8_t kbuf[esizeof(id)];
	buffer_t key = { 0, kbuf }, data = { hlen + vlen, NULL };
	encode(id, kbuf, key.size);
	int r = db_put((txn_t)txn, DB_PROPVAL, &key, &data, DB_RESERVE);
	if(DB_SUCCESS != r){
		_fail(txn, r);
		return e->id = 0;
	}
	memcpy(data.data, hdr, hlen);
	memcpy((uint8_t *)data.data + hlen, v, vlen);
	if(_prop_index(txn, e))
		return e->id = 0;
	return id;
}

// Writes the new value of the property (e->pid, e->key set; val is a jsb document or NULL for unset). The value goes in as
// a splice of the current version when both are containers of one type, big enough to matter, and the changed region is
// a small part of the new value; otherwise whole. Equal values write nothing.
static lg_logid_t _prop_write(lg_graph_txn_t txn, lg_prop_t *e, const uint8_t *v, size_t vlen){
	(void)_prop_lookup(txn, e, 0);
	if(txn->txn.err)
		return e->id = 0;
	const lg_logid_t oldid = e->id;
	lg_pv_t old = { NULL, 0, NULL };
	uint64_t nsp = 0, nbytes = 0;
	if(oldid){
		int r = 0;
		if(LG_VAL_SPLICE == e->val){
			r = _propval_get(txn, oldid, &old, &nsp, &nbytes);
			if(DB_NOTFOUND == r)
				r = EILSEQ;
		}else if(e->val){
			old.p = (const uint8_t *)lg_graph_string(txn, e->val, &old.n);
			if(!old.p)
				r = RAW_RECORDED;
		}
		if(r){
			_fail(txn, r);
			return e->id = 0;
		}
		if(old.p == NULL ? v == NULL : (v && old.n == vlen && !memcmp(old.p, v, vlen))){
			e->is_new = 0;
			return e->id;
		}
	}

	// a splice of the stored value when both are containers of one type, big enough to matter, and the regions that change
	// cost a small part of the new value; otherwise whole
	lg_splice_edit_t ed[SPLICE_MAX_REGIONS];
	size_t ne = 0, pay = 0;
	int splice = 0;
	if(!txn->restore && old.p && v && vlen >= SPLICE_MIN_VALUE && old.n >= SPLICE_MIN_VALUE && old.p[0] == v[0] && (JSB_OBJ == v[0] || JSB_ARR == v[0]) &&
	   nsp + 1 < SPLICE_CKPT_N && !lg_splice_diff(old.p, old.n - 1, v, vlen - 1, ed, SPLICE_MAX_REGIONS, &ne) && ne){
		for(size_t k = 0; k < ne; k++)
			pay += ed[k].plen;
		splice = pay + SPLICE_REGION_COST * ne <= vlen / 4 && nbytes + pay < vlen;
	}

	if(!splice){
		lg_strid_t val;
		if(!_string_resolve(txn, &val, v, vlen, 0))
			return e->id = 0;
		e->val = val;
		e->next = 0;
		e->is_new = 1;
		if(!_prop_append(txn, e, oldid) || _prop_index(txn, e))
			return e->id = 0;
		return e->id;
	}

	const size_t rn = lg_splice_size(ed, ne);
	uint8_t *regs = lg_mem_alloc(TXN_LG(txn), rn);
	if(!regs){
		_failc(txn, LG_E_NOMEM);
		return e->id = 0;
	}
	lg_splice_put(regs, ed, ne, v);
	const lg_logid_t id = _prop_splice(txn, e, oldid, regs, rn, pay, v, vlen, nsp, nbytes);
	lg_mem_free(regs);
	return id;
}

lg_err_t lg_graph_prop_splice(lg_graph_txn_t txn, lg_logid_t id, lg_splice_t *sp){
	uint8_t kb[esizeof(id)];
	buffer_t key = { 0, kb }, d;
	encode(id, kb, key.size);
	int r = db_get((txn_t)txn, DB_LOG, &key, &d);
	splice_t s;
	if(DB_SUCCESS != r)
		return DB_NOTFOUND == r ? _arg(txn, LG_E_NOT_FOUND) : _fail(txn, r);
	if(d.size && LG_GRAPH_SPLICE != *(const uint8_t *)d.data)
		return _arg(txn, LG_E_BAD_ARG);
	if(_splice_parse(&d, &s))
		return _failc(txn, LG_E_CORRUPT);
	*sp = (lg_splice_t){ s.pid, s.key, s.parent, s.regs, s.rn };
	return LG_OK;
}

lg_prop_t *lg_graph_prop_restore_splice(lg_graph_txn_t txn, lg_logid_t owner, const void *key, size_t klen, lg_logid_t parent, const uint8_t *regs,
                                 size_t rn, const char **why){
	*why = NULL;
	lg_prop_t *e = lg_mem_alloc(TXN_LG(txn), sizeof(*e));
	if(!e){
		_failc(txn, LG_E_NOMEM);
		return NULL;
	}
	uint8_t *v = NULL;
	e->rectype = LG_GRAPH_PROP;
	e->pid = owner;
	if(!_string_resolve(txn, &e->key, key, klen, 0))
		goto fail;
	(void)_prop_lookup(txn, e, 0);
	if(txn->txn.err)
		goto fail;
	if(!e->id || e->id != parent){
		*why = "splice parent is not the current version of the same owner and key";
		goto bad;
	}
	lg_pv_t old = { NULL, 0, NULL };
	uint64_t nsp = 0, nbytes = 0;
	int r = 0;
	if(LG_VAL_SPLICE == e->val){
		r = _propval_get(txn, e->id, &old, &nsp, &nbytes);
		if(DB_NOTFOUND == r)
			r = EILSEQ;
	}else if(e->val){
		old.p = (const uint8_t *)lg_graph_string(txn, e->val, &old.n);
		if(!old.p)
			r = RAW_RECORDED;
	}
	if(r){
		_fail(txn, r);
		goto fail;
	}
	size_t vlen, pay;
	if(!old.p || old.n < 2 || (JSB_OBJ != old.p[0] && JSB_ARR != old.p[0]) || lg_splice_check(regs, rn, old.n, &vlen, &pay, NULL)){
		*why = "splice regions are out of order, change nothing, or lie outside the parent value";
		goto bad;
	}
	if(nsp + 1 >= SPLICE_CKPT_N || nbytes + pay >= vlen){
		*why = "splice chain is longer than a checkpoint interval allows";
		goto bad;
	}
	v = lg_mem_alloc(TXN_LG(txn), vlen);
	if(!v){
		_failc(txn, LG_E_NOMEM);
		goto fail;
	}
	lg_splice_apply(regs, rn, old.p, old.n, v);
	lg_jw_t w = { v, v + vlen - 1, NULL };
	const uint8_t *top;
	size_t tn;
	if(v[vlen - 1] != JSB_DOC_END || !lg_jw_value(&w, &top, &tn) || top != v || tn != vlen - 1 || lg_value_check_stored(v, vlen - 1)){
		*why = "the value a splice rebuilds is malformed, or holds an unsorted or repeating array, a container in an array, or a repeated key";
		goto bad;
	}
	if(!_prop_splice(txn, e, parent, regs, rn, pay, v, vlen, nsp, nbytes))
		goto fail;
	lg_mem_free(v);
	return e;
bad:
	_arg(txn, LG_E_BAD_ARG);
fail:
	lg_mem_free(v);
	lg_mem_free(e);
	return NULL;
}

static INLINE lg_logid_t __prop_resolve(lg_graph_txn_t txn, lg_prop_t *e, lg_txnid_t asof){
	_prop_lookup(txn, e, asof);
	return e->id;
}

static INLINE lg_logid_t __node_resolve(lg_graph_txn_t txn, lg_node_t *e, lg_txnid_t asof, int readonly){
	if(_node_lookup(txn, e, asof) || readonly)
		return e->id;
	if(txn->txn.err)
		return e->id = 0;

	if(asof){ // only readonly lookups may be bounded
		_arg(txn, LG_E_BAD_ARG);
		return e->id = 0;
	}
	e->next = 0;
	e->is_new = 1;
	txn->node_delta++;
	if(!_node_append(txn, e, e->id) || _node_index(txn, e))
		return e->id = 0;
	return e->id;
}

static INLINE lg_logid_t __edge_resolve(lg_graph_txn_t txn, lg_edge_t *e, lg_txnid_t asof, int readonly){
	if(_edge_lookup(txn, e, asof) || readonly)
		return e->id;
	if(txn->txn.err)
		return e->id = 0;

	if(asof){ // only readonly lookups may be bounded
		_arg(txn, LG_E_BAD_ARG);
		return e->id = 0;
	}
	e->next = 0;
	e->is_new = 1;
	txn->edge_delta++;
	if(!_edge_append(txn, e, e->id) || _edge_index(txn, e))
		return e->id = 0;
	return e->id;
}


// Checks one identity value (field i of a node's or edge's key schema) against its field's type and interns it (canonical
// spelling for numbers). Returns 1 with *id filled in, or 0: a bad value is LG_E_BAD_ARG, non-sticky; with readonly, a
// value never seen is 0 with no error.
static int _key_resolve(lg_graph_txn_t txn, int edges, size_t i, const lg_keyval_t *k, lg_strid_t *id, int readonly){
	lg_graph_t g = (lg_graph_t)txn->txn.db;
	const uint8_t *p = k->p;
	size_t n = k->n;
	if(!p){
		if(n || !g->knull[edges][i]){
			_arg(txn, LG_E_BAD_ARG);
			return 0;
		}
		*id = 0;
		return 1;
	}
	uint8_t stack[256], *buf = NULL;
	switch(g->kcode[edges][i]){
	case 's':
		if(n < 2 || p[0] != JSB_STR || p[n - 1] != JSB_DOC_END){
			_arg(txn, LG_E_BAD_ARG);
			return 0;
		}
		break;
	case 'b':
		if(n != 2 || (p[0] != JSB_TRUE && p[0] != JSB_FALSE) || p[1] != JSB_DOC_END){
			_arg(txn, LG_E_BAD_ARG);
			return 0;
		}
		break;
	default: { // 'n'
		if(n < 3 || n > SIZE_MAX - 64){
			_arg(txn, LG_E_BAD_ARG);
			return 0;
		}
		buf = n + 40 <= sizeof stack ? stack : malloc(n + 40);
		if(!buf){
			_failc(txn, LG_E_NOMEM);
			return 0;
		}
		size_t cn = lg_value_canon_number(p, n, buf);
		if(!cn){
			if(buf != stack)
				free(buf);
			_arg(txn, LG_E_BAD_ARG);
			return 0;
		}
		p = buf;
		n = cn;
	}
	}
	int ok = _string_resolve(txn, id, p, n, readonly);
	if(buf && buf != stack)
		free(buf);
	return ok;
}

// _key_resolve for each of the nk values (all the fields, or the leading ones with prefix)
static int _keys_resolve(lg_graph_txn_t txn, int edges, const lg_keyval_t *k, size_t nk, lg_strid_t *ids, int readonly, int prefix){
	lg_graph_t g = (lg_graph_t)txn->txn.db;
	if((prefix ? nk > g->nk[edges] : nk != g->nk[edges]) || (nk && !k)){
		_arg(txn, LG_E_BAD_ARG);
		return 0;
	}
	for(size_t i = 0; i < nk; i++)
		if(!_key_resolve(txn, edges, i, &k[i], &ids[i], readonly))
			return 0;
	return 1;
}

lg_err_t lg_graph_key_strid(lg_graph_txn_t txn, int edges, size_t field, const lg_keyval_t *v, lg_strid_t *id){
	lg_graph_t g = (lg_graph_t)txn->txn.db;
	*id = 0;
	if(field >= g->nk[!!edges] || !v->p)
		return _arg(txn, LG_E_BAD_ARG);
	txn->last = LG_OK;
	if(_key_resolve(txn, !!edges, field, v, id, 1))
		return LG_OK;
	*id = 0;
	return lg_graph_txn_error(txn) ? lg_graph_txn_error(txn) : txn->last == LG_E_BAD_ARG ? LG_E_BAD_ARG : LG_OK;
}

static INLINE lg_node_t *_node_resolve(lg_graph_txn_t txn, const lg_keyval_t *k, size_t nk, lg_txnid_t asof, int readonly){
	lg_node_t *e = lg_mem_alloc(TXN_LG(txn), NODE_SIZE(_nk(txn, 0)));
	if(!e){
		_failc(txn, LG_E_NOMEM);
		return NULL;
	}
	e->rectype = LG_GRAPH_NODE;
	if(_keys_resolve(txn, 0, k, nk, e->key, readonly, 0) &&
	   __node_resolve(txn, e, asof, readonly) ){
		return e;
	}
	lg_mem_free(e);
	return NULL;
}

static INLINE lg_edge_t *_edge_resolve(lg_graph_txn_t txn, lg_node_t *src, lg_node_t *tgt, const lg_keyval_t *k, size_t nk, lg_txnid_t asof, int readonly){
	lg_edge_t *e = lg_mem_alloc(TXN_LG(txn), EDGE_SIZE(_nk(txn, 1)));
	if(!e){
		_failc(txn, LG_E_NOMEM);
		return NULL;
	}
	e->rectype = LG_GRAPH_EDGE;
	if(!src || !tgt){
		lg_mem_free(e);
		_arg(txn, LG_E_BAD_ARG);
		return NULL;
	}
	e->src = src->id;
	e->tgt = tgt->id;
	if(_keys_resolve(txn, 1, k, nk, e->key, readonly, 0) &&
	   __edge_resolve(txn, e, asof, readonly) ){
		return e;
	}
	lg_mem_free(e);
	return NULL;
}

static INLINE lg_prop_t *_prop_resolve_k(lg_graph_txn_t txn, lg_entry_t *parent, const void *key, size_t klen, const void *val, size_t vlen, lg_txnid_t asof, int readonly, int sys){
	if(!readonly && !sys && klen && '$' == *(const char *)key){
		_arg(txn, LG_E_RESERVED_KEY); // argument failure, not sticky; '$' keys are virtual fields
		return NULL;
	}
	lg_prop_t *e = lg_mem_alloc(TXN_LG(txn), sizeof(*e));
	if(!e){
		_failc(txn, LG_E_NOMEM);
		return NULL;
	}
	e->rectype = LG_GRAPH_PROP;
	e->pid = parent->id;
	if(!readonly){
		if(!txn->noncanonical)
			lg_value_assert_stored(val, vlen);
		if(!val && vlen)
			_arg(txn, LG_E_BAD_ARG);
		else if(_string_resolve(txn, &e->key, key, klen, 0) && _prop_write(txn, e, val, vlen))
			return e;
		lg_mem_free(e);
		return NULL;
	}
	if(_string_resolve(txn, &e->key, key, klen, readonly) &&
	   _string_resolve(txn, &e->val, val, vlen, readonly) &&
	   __prop_resolve(txn, e, asof)){
		return e;
	}
	lg_mem_free(e);
	return NULL;
}

static INLINE lg_prop_t *_prop_resolve(lg_graph_txn_t txn, lg_entry_t *parent, const void *key, size_t klen, const void *val, size_t vlen, lg_txnid_t asof, int readonly){
	return _prop_resolve_k(txn, parent, key, klen, val, vlen, asof, readonly, 0);
}

static INLINE lg_prop_t *_prop_get_strid(lg_graph_txn_t txn, lg_entry_t *parent, lg_strid_t key, lg_txnid_t asof){
	lg_prop_t *e = lg_mem_alloc(TXN_LG(txn), sizeof(*e));
	if(!e){
		_failc(txn, LG_E_NOMEM);
		return NULL;
	}
	e->rectype = LG_GRAPH_PROP;
	e->pid = parent->id;
	e->key = key;
	e->val = 0;
	if(__prop_resolve(txn, e, asof))
		return e;
	lg_mem_free(e);
	return NULL;
}

lg_entry_t *lg_graph_entry(lg_graph_txn_t txn, const lg_logid_t id){
	static const int recsizes[] = {
		[LG_GRAPH_DELETION] = sizeof(struct lg_entry_t),
		[LG_GRAPH_NODE]     = 0, // sized by the key schema below
		[LG_GRAPH_EDGE]     = 0,
		[LG_GRAPH_PROP]     = sizeof(struct lg_prop_t),
		[LG_GRAPH_SPLICE]   = sizeof(struct lg_prop_t),
	};
	uint8_t buf[esizeof(id)];
	buffer_t key = { 0, buf }, data;
	lg_entry_t *e = NULL;
	int r;
	encode(id, buf, key.size);
	r = db_get((txn_t)txn, DB_LOG, &key, &data);
	if(DB_SUCCESS != r){
		if(DB_NOTFOUND != r)
			_fail(txn, r);
	}else{
		const uint8_t rectype = data.size ? *(uint8_t *)data.data : 0xff;
		if(rectype >= sizeof(recsizes) / sizeof(*recsizes)){
			_failc(txn, LG_E_CORRUPT);
			return NULL;
		}
		size_t klen = 1;
		e = lg_mem_alloc(TXN_LG(txn), rectype == LG_GRAPH_NODE ? NODE_SIZE(_nk(txn, 0)) : rectype == LG_GRAPH_EDGE ? EDGE_SIZE(_nk(txn, 1)) : (size_t)recsizes[rectype]);
		if(!e){
			_failc(txn, LG_E_NOMEM);
			return NULL;
		}
		e->id = id;
		e->rectype = rectype;
		const uint8_t *d = data.data;
		const size_t n = data.size;
		int bad = _uget(d, n, &klen, &e->next); // every field inside the record: a short one is corruption, not a read past it
		switch(rectype){
			case LG_GRAPH_NODE:
				bad = bad || _keys_decode(txn, 0, ((lg_node_t *)e)->key, d, n, &klen);
				break;
			case LG_GRAPH_EDGE:
				bad = bad || _keys_decode(txn, 1, ((lg_edge_t *)e)->key, d, n, &klen) ||
				      _uget(d, n, &klen, &((lg_edge_t *)e)->src) || _uget(d, n, &klen, &((lg_edge_t *)e)->tgt);
				break;
			case LG_GRAPH_PROP:
				bad = bad || _uget(d, n, &klen, &((lg_prop_t *)e)->pid) || _uget(d, n, &klen, &((lg_prop_t *)e)->key) ||
				      _uget(d, n, &klen, &((lg_prop_t *)e)->val);
				break;
			case LG_GRAPH_SPLICE:
				bad = bad || _uget(d, n, &klen, &((lg_prop_t *)e)->pid) || _uget(d, n, &klen, &((lg_prop_t *)e)->key);
				((lg_prop_t *)e)->val = LG_VAL_SPLICE;
				e->rectype = LG_GRAPH_PROP;
				break;
		}
		if(bad){
			lg_mem_free(e);
			_failc(txn, LG_E_CORRUPT);
			return NULL;
		}
	}
	return e;
}


static INLINE lg_logid_t _iter_idx_nextID(lg_graph_iter_t iter);

lg_txnid_t lg_graph_entry_update_id(lg_graph_txn_t txn, lg_entry_t *e, lg_txnid_t asof){
	const lg_logid_t before = lg_graph_asof_log(txn, asof);
	// the entry's own record and its replacement or deletion, counting only what exists before before (0 = now) ...
	lg_logid_t maxID = e->next && (!before || e->next < before) ? e->next : e->id;
	// ... and the newest change the owner index holds for it before then: one seek
	uint8_t kbuf[2 * esizeof(before)];
	buffer_t key = { 0, kbuf }, data = { 0, NULL };
	encode(e->id, kbuf, key.size);
	const size_t klen = key.size;
	if(before)
		encode(before, kbuf, key.size);
	else
		kbuf[key.size++] = 0xff;
	struct cursor_t c;
	int r = txn_cursor_init(&c, (txn_t)txn, DB_OWNER_IDX);
	if(DB_SUCCESS != r){
		_fail(txn, r);
		return 0;
	}
	r = cursor_get(&c, &key, &data, DB_SET_RANGE);
	if(DB_SUCCESS == r || DB_NOTFOUND == r)
		r = cursor_get(&c, &key, &data, DB_SUCCESS == r ? DB_PREV : DB_LAST);
	if(DB_SUCCESS == r && key.size > klen && !memcmp(key.data, kbuf, klen)){
		lg_logid_t id;
		size_t at = klen;
		if(_uget(key.data, key.size, &at, &id) || at != key.size)
			r = EILSEQ;
		else if(id > maxID)
			maxID = id;
	}
	cursor_close(&c);
	if(DB_SUCCESS != r && DB_NOTFOUND != r){
		_fail(txn, r);
		return 0;
	}
	return txn->txn.err ? 0 : lg_graph_log_txnid(txn, maxID);
}

lg_txnid_t lg_graph_update_id(lg_graph_txn_t txn, lg_txnid_t asof){
	struct lg_entry_t top = { .id = 0, .next = 0 };
	return lg_graph_entry_update_id(txn, &top, asof);
}

lg_txnid_t lg_graph_node_update_id(lg_graph_txn_t txn, lg_node_t *n, lg_txnid_t asof){
	return lg_graph_entry_update_id(txn, (lg_entry_t *)n, asof);
}

lg_txnid_t lg_graph_edge_update_id(lg_graph_txn_t txn, lg_edge_t *e, lg_txnid_t asof){
	return lg_graph_entry_update_id(txn, (lg_entry_t *)e, asof);
}

lg_txnid_t lg_graph_prop_update_id(lg_graph_txn_t txn, lg_prop_t *p, lg_txnid_t asof){
	return lg_graph_entry_update_id(txn, (lg_entry_t *)p, asof);
}

static lg_err_t _string_call(lg_graph_txn_t txn, lg_strid_t *id, void const *data, const size_t len, int readonly){
	txn->last = LG_OK;
	if(_string_resolve(txn, id, data, len, readonly))
		return LG_OK;
	return txn->last ? txn->last : LG_E_NOT_FOUND;
}

lg_err_t lg_graph_string_lookup(lg_graph_txn_t txn, lg_strid_t *id, void const *data, const size_t len){
	return _string_call(txn, id, data, len, 1);
}

lg_err_t lg_graph_string_resolve(lg_graph_txn_t txn, lg_strid_t *id, void const *data, const size_t len){
	return _string_call(txn, id, data, len, 0);
}

lg_logid_t lg_graph_log_next_id(lg_graph_txn_t txn){
	return _graph_log_nextID(txn, 0);
}


lg_logid_t lg_graph_delete(lg_graph_txn_t txn, lg_entry_t *e){
	lg_logid_t id = _entry_delete(txn, e->id);
	if(id && LG_GRAPH_PROP == e->rectype)
		_sys_mark(txn, (const lg_prop_t *)e);
	return id;
}

lg_prop_t *lg_graph_prop(lg_graph_txn_t txn, const lg_logid_t id){
	lg_prop_t *e = (lg_prop_t *) lg_graph_entry(txn, id);
	if(e && LG_GRAPH_PROP != e->rectype){
		lg_mem_free(e);
		e = NULL;
	}
	return e;
}

// JSON-facing setters: malformed JSON is an argument error (LG_E_BAD_ARG, txn not poisoned). Arrays are canonicalized
// exactly as a request's merge does it (sorted, duplicate-free, a repeated object key keeps its last value); an array holding
// an object or array is refused the same way (LG_E_BAD_ARG, detail via lg_last_error, txn not poisoned).
static lg_prop_t *_set_json(lg_graph_txn_t txn, lg_entry_t *parent, const void *key, size_t klen, const void *json, size_t jlen){
	uint8_t *bin, *canon = NULL;
	size_t blen, clen = 0;
	lg_err_t r = lg_value_encode(TXN_LG(txn), json, jlen, &bin, &blen);
	if(r){
		_arg(txn, r);
		return NULL;
	}
	if(bin[0] == JSB_ARR || bin[0] == JSB_OBJ){ // scalars are canonical as they are
		char name[64]; // path prefix for the error detail
		snprintf(name, sizeof name, "%.*s", (int)(klen < 63 ? klen : 63), (const char *)key);
		r = lg_value_merge_key(TXN_LG(txn), name, NULL, 0, bin, blen, &canon, &clen);
		lg_mem_free(bin);
		if(r){
			_arg(txn, r);
			return NULL;
		}
		bin = canon;
		blen = clen;
	}
	struct lg_entry_t root = { .id = 0 };
	lg_prop_t *p = _prop_resolve(txn, parent ? parent : &root, key, klen, bin, blen, 0, 0);
	lg_mem_free(bin);
	return p;
}

lg_prop_t *lg_graph_set_json(lg_graph_txn_t txn, const void *key, size_t klen, const void *json, size_t jlen){
	return _set_json(txn, NULL, key, klen, json, jlen);
}

lg_prop_t *lg_graph_node_set_json(lg_graph_txn_t txn, lg_node_t *node, const void *key, size_t klen, const void *json, size_t jlen){
	return _set_json(txn, (lg_entry_t *)node, key, klen, json, jlen);
}

lg_prop_t *lg_graph_edge_set_json(lg_graph_txn_t txn, lg_edge_t *edge, const void *key, size_t klen, const void *json, size_t jlen){
	return _set_json(txn, (lg_entry_t *)edge, key, klen, json, jlen);
}

// returns the stored value as malloc'd JSON, or NULL (LG_E_CORRUPT in the txn's last error if the stored bytes are not valid jsb)
char *lg_graph_string_json(lg_graph_txn_t txn, lg_strid_t id, size_t *len){
	size_t blen, jlen;
	char *bin = lg_graph_string(txn, id, &blen), *json;
	if(!bin)
		return NULL;
	lg_err_t r = lg_value_decode(TXN_LG(txn), bin, blen, &json, &jlen);
	if(r){
		_arg(txn, LG_E_BAD_ARG == r ? LG_E_CORRUPT : r);
		return NULL;
	}
	if(len)
		*len = jlen;
	return json;
}

lg_prop_t *lg_graph_get(lg_graph_txn_t txn, const void *key, size_t klen, lg_txnid_t asof){
	struct lg_entry_t parent = { .id = 0 };
	return _prop_resolve(txn, &parent, key, klen, NULL, 0, asof, 1);
}

lg_prop_t *lg_graph_set(lg_graph_txn_t txn, const void *key, size_t klen, const void *val, size_t vlen){
	struct lg_entry_t parent = { .id = 0 };
	return _prop_resolve(txn, &parent, key, klen, val, vlen, 0, 0);
}

unsigned lg_graph_sys_flag(const void *key, size_t klen){
	static const char *const keys[] = { LG_GRAPH_SYS_ROLES, LG_GRAPH_SYS_ENABLED, LG_GRAPH_SYS_PRIORITY, LG_GRAPH_SYS_PAUSED, LG_GRAPH_SYS_CONFIG,
	                                    LG_GRAPH_SYS_ADAPTERS }; // in the order of the LG_GRAPH_SYS_F_* bits
	for(size_t i = 0; i < sizeof(keys) / sizeof(*keys); i++)
		if(klen == strlen(keys[i]) && !memcmp(key, keys[i], klen))
			return 1u << i;
	return 0;
}

int lg_graph_sys_key(const void *key, size_t klen){
	return lg_graph_sys_flag(key, klen) != 0;
}

int lg_graph_sys_entity_key(const void *key, size_t klen){
	static const char *const keys[] = { LG_GRAPH_SYS_DEPTH, LG_GRAPH_SYS_COST };
	for(size_t i = 0; i < sizeof(keys) / sizeof(*keys); i++)
		if(klen == strlen(keys[i]) && !memcmp(key, keys[i], klen))
			return 1;
	return 0;
}

lg_prop_t *lg_graph_sys_entity_set(lg_graph_txn_t txn, lg_entry_t *owner, const void *key, size_t klen, const void *val, size_t vlen){
	if(!lg_graph_sys_entity_key(key, klen)){
		_arg(txn, LG_E_RESERVED_KEY);
		return NULL;
	}
	return _prop_resolve_k(txn, owner, key, klen, val, vlen, 0, 0, 1);
}

lg_prop_t *lg_graph_sys_set(lg_graph_txn_t txn, const void *key, size_t klen, const void *val, size_t vlen){
	if(!lg_graph_sys_key(key, klen)){
		_arg(txn, LG_E_RESERVED_KEY);
		return NULL;
	}
	struct lg_entry_t parent = { .id = 0 };
	return _prop_resolve_k(txn, &parent, key, klen, val, vlen, 0, 0, 1);
}

void lg_graph_unset(lg_graph_txn_t txn, const void *key, size_t klen){
	_entry_unset(txn, 0, key, klen);
}

void lg_graph_sys_unset(lg_graph_txn_t txn, const void *key, size_t klen){
	if(!lg_graph_sys_key(key, klen)){
		_arg(txn, LG_E_RESERVED_KEY);
		return;
	}
	_entry_unset_k(txn, 0, key, klen, 1);
}

void lg_graph_txn_set_who(lg_graph_txn_t txn, const lg_change_who_t *who){
	txn->who = who;
}


lg_node_t *lg_graph_node(lg_graph_txn_t txn, const lg_logid_t id){
	lg_node_t *e = (lg_node_t *) lg_graph_entry(txn, id);
	if(e && LG_GRAPH_NODE != e->rectype){
		lg_mem_free(e);
		e = NULL;
	}
	return e;
}

size_t lg_graph_key_count(lg_graph_txn_t txn, int edges){
	return _nk(txn, edges != 0);
}

lg_node_t *lg_graph_node_lookup(lg_graph_txn_t txn, const lg_keyval_t *k, size_t nk, lg_txnid_t asof){
	return _node_resolve(txn, k, nk, asof, 1);
}

lg_node_t *lg_graph_node_resolve(lg_graph_txn_t txn, const lg_keyval_t *k, size_t nk){
	return _node_resolve(txn, k, nk, 0, 0);
}

lg_prop_t *lg_graph_node_get(lg_graph_txn_t txn, lg_node_t *node, const void *key, size_t klen, lg_txnid_t asof){
	return _prop_resolve(txn, (lg_entry_t *)node, key, klen, NULL, 0, asof, 1);
}

lg_prop_t *lg_graph_node_get_strid(lg_graph_txn_t txn, lg_node_t *node, lg_strid_t key, lg_txnid_t asof){
	return _prop_get_strid(txn, (lg_entry_t *)node, key, asof);
}

lg_prop_t *lg_graph_node_set(lg_graph_txn_t txn, lg_node_t *node, const void *key, size_t klen, const void *val, size_t vlen){
	return _prop_resolve(txn, (lg_entry_t *)node, key, klen, val, vlen, 0, 0);
}

void lg_graph_node_unset(lg_graph_txn_t txn, lg_node_t *e, const void *key, size_t klen){
	_entry_unset(txn, e->id, key, klen);
}


lg_edge_t *lg_graph_edge(lg_graph_txn_t txn, const lg_logid_t id){
	lg_edge_t *e = (lg_edge_t *) lg_graph_entry(txn, id);
	if(e && LG_GRAPH_EDGE != e->rectype){
		lg_mem_free(e);
		e = NULL;
	}
	return e;
}

lg_edge_t *lg_graph_edge_lookup(lg_graph_txn_t txn, lg_node_t *src, lg_node_t *tgt, const lg_keyval_t *k, size_t nk, lg_txnid_t asof){
	return _edge_resolve(txn, src, tgt, k, nk, asof, 1);
}

lg_edge_t *lg_graph_edge_resolve(lg_graph_txn_t txn, lg_node_t *src, lg_node_t *tgt, const lg_keyval_t *k, size_t nk){
	return _edge_resolve(txn, src, tgt, k, nk, 0, 0);
}

lg_prop_t *lg_graph_edge_get(lg_graph_txn_t txn, lg_edge_t *edge, const void *key, size_t klen, lg_txnid_t asof){
	return _prop_resolve(txn, (lg_entry_t *)edge, key, klen, NULL, 0, asof, 1);
}

lg_prop_t *lg_graph_edge_get_strid(lg_graph_txn_t txn, lg_edge_t *edge, lg_strid_t key, lg_txnid_t asof){
	return _prop_get_strid(txn, (lg_entry_t *)edge, key, asof);
}

lg_prop_t *lg_graph_edge_set(lg_graph_txn_t txn, lg_edge_t *edge, const void *key, size_t klen, const void *val, size_t vlen){
	return _prop_resolve(txn, (lg_entry_t *)edge, key, klen, val, vlen, 0, 0);
}

void lg_graph_edge_unset(lg_graph_txn_t txn, lg_edge_t *e, const void *key, size_t klen){
	_entry_unset(txn, e->id, key, klen);
}

struct lg_graph_iter_t{
	struct iter_t iter;
	lg_graph_txn_t txn;
	lg_logid_t before;
	lg_graph_iter_t next;
	int head_active;
};


lg_graph_iter_t lg_graph_iter_new(lg_graph_txn_t txn, int dbi, void *pfx, size_t pfxlen, lg_txnid_t asof){
	lg_graph_iter_t gi = malloc(sizeof(*gi));
	if(gi){
		int r = txn_iter_init((iter_t)gi, (txn_t)txn, dbi, pfx, pfxlen);
		if(DB_SUCCESS == r){
			gi->before = lg_graph_asof_log(txn, asof);
			gi->txn = txn;
			gi->next = NULL;
			gi->head_active = 1;
		}else{
			free(gi);
			gi = NULL;
			_fail(txn, r);
		}
	}else{
		_failc(txn, LG_E_NOMEM);
	}
	return gi;
}

lg_graph_iter_t lg_graph_iter_concat(unsigned int count, ...){
	lg_graph_iter_t head = NULL, tail = NULL;
	va_list ap;
	va_start(ap, count);
	while(count--){
		lg_graph_iter_t current = va_arg(ap, lg_graph_iter_t);
		if(!current)
			continue;
		if(tail)
			tail->next = current;
		else
			head = tail = current;
		while(tail->next)
			tail = tail->next;
	}
	va_end(ap);
	return head;
}

// returns 0 (never a valid logID) if the index key is malformed
static INLINE lg_logid_t _parse_idx_logID(uint8_t *buf, size_t buflen){
	size_t i = 0, len = 0;
	lg_logid_t id;

	do{
		i += len;
		len = enclen(buf, i);
	}while(i + len < buflen);
	if(i + len != buflen)
		return 0;
	decode(id, buf, i);
	return id;
}

static INLINE lg_logid_t _blarf(lg_graph_iter_t iter){
	lg_logid_t ret = 0;
	int r;
	while((r = iter_next_key((iter_t)iter)) == DB_SUCCESS){
		lg_logid_t id = _parse_idx_logID(((iter_t)iter)->key.data, ((iter_t)iter)->key.size);
		if(!id){
			_failc(iter->txn, LG_E_CORRUPT);
			break;
		}
		if(0 == iter->before || id < iter->before){
			ret = id;
			goto done;
		}
	}
	if(DB_NOTFOUND != r)
		_fail(iter->txn, r);
done:
	return ret;
}

// scans index and returns logIDs < before (if before applies)
// caller is responsible for filtering out overwritten IDs
static INLINE lg_logid_t _iter_idx_nextID(lg_graph_iter_t gi){
	lg_logid_t id = 0;
	if(gi->head_active){
		// head is still active - try it
		if((id = _blarf(gi)))
			goto done;

		// exhaused - deactivate head
		gi->head_active = 0;
	}
	while(gi->next){
		if((id = _blarf(gi->next)))
			goto done;

		// exhausted - remove chained iterator
		lg_graph_iter_t tmp = gi->next;
		gi->next = tmp->next;
		iter_close((iter_t)tmp);
		free(tmp);
	}

done:
	return id;
}

lg_entry_t *lg_graph_iter_next(lg_graph_iter_t gi){
	if(gi){
		lg_logid_t id;
		while((id = _iter_idx_nextID(gi))){
			lg_entry_t *e = lg_graph_entry(gi->txn, id);
			if(!e){
				// index points at a missing or unreadable log entry - end the scan
				if(!gi->txn->txn.err)
					_failc(gi->txn, LG_E_CORRUPT);
				break;
			}
			if(e->next == 0 || (gi->before && e->next >= gi->before))
				return e;
			lg_mem_free(e);
		}
	}
	return NULL;
}

void lg_graph_iter_close(lg_graph_iter_t gi){
	while(gi){
		lg_graph_iter_t next = gi->next;
		iter_close((iter_t)gi);
		free(gi);
		gi = next;
	}
}

static INLINE lg_graph_iter_t _graph_entry_idx(lg_graph_txn_t txn, int dbi, lg_logid_t id, lg_txnid_t asof){
	uint8_t buf[esizeof(id)];
	size_t buflen = 0;
	encode(id, buf, buflen);
	return lg_graph_iter_new(txn, dbi, buf, buflen, asof);
}

lg_graph_iter_t lg_graph_nodes(lg_graph_txn_t txn, lg_txnid_t asof){
	return lg_graph_iter_new(txn, DB_NODE_IDX, "", 0, asof);
}

lg_graph_iter_t lg_graph_edges(lg_graph_txn_t txn, lg_txnid_t asof){
	return lg_graph_iter_new(txn, DB_EDGE_IDX, "", 0, asof);
}

static lg_graph_iter_t _graph_prefix(lg_graph_txn_t txn, int edges, const lg_keyval_t *k, size_t nk, lg_txnid_t asof){
	lg_strid_t ids[LG_KEYS_MAX];
	uint8_t kbuf[LG_KEYS_MAX * esizeof(lg_strid_t)];
	size_t klen = 0;
	if(!nk || nk > _nk(txn, edges)){
		_arg(txn, LG_E_BAD_ARG);
		return NULL;
	}
	// readonly: an identity never stored cannot match, and nothing is interned
	if(!_keys_resolve(txn, edges, k, nk, ids, 1, 1))
		return NULL;
	for(size_t i = 0; i < nk; i++)
		encode(ids[i], kbuf, klen);
	return lg_graph_iter_new(txn, edges ? DB_EDGE_IDX : DB_NODE_IDX, kbuf, klen, asof);
}

lg_graph_iter_t lg_graph_nodes_prefix(lg_graph_txn_t txn, const lg_keyval_t *k, size_t nk, lg_txnid_t asof){
	return _graph_prefix(txn, 0, k, nk, asof);
}

lg_graph_iter_t lg_graph_edges_prefix(lg_graph_txn_t txn, const lg_keyval_t *k, size_t nk, lg_txnid_t asof){
	return _graph_prefix(txn, 1, k, nk, asof);
}

lg_graph_iter_t lg_graph_node_edges_in(lg_graph_txn_t txn, lg_node_t *node, lg_txnid_t asof){
	return _graph_entry_idx(txn, DB_TGTNODE_IDX, node->id, asof);
}

lg_graph_iter_t lg_graph_node_edges_out(lg_graph_txn_t txn, lg_node_t *node, lg_txnid_t asof){
	return _graph_entry_idx(txn, DB_SRCNODE_IDX, node->id, asof);
}

lg_graph_iter_t lg_graph_node_edges(lg_graph_txn_t txn, lg_node_t *node, lg_txnid_t asof){
	return lg_graph_iter_concat(2,
		lg_graph_node_edges_in(txn, node, asof),
		lg_graph_node_edges_out(txn, node, asof));
}

lg_graph_iter_t lg_graph_node_edges_before(lg_graph_txn_t txn, lg_node_t *node, lg_logid_t before){
	lg_graph_iter_t head = lg_graph_node_edges(txn, node, 0);
	for(lg_graph_iter_t p = head; p; p = p->next)
		p->before = before;
	return head;
}

lg_err_t lg_graph_prop_versions(lg_graph_txn_t txn, lg_logid_t pid, lg_strid_t key, lg_txnid_t asof, lg_logid_t **ids, size_t *n){
	uint8_t kbuf[esizeof(pid) + esizeof(key)];
	size_t klen = 0, cnt = 0, cap = 0;
	lg_logid_t *v = NULL, id;
	*ids = NULL;
	*n = 0;
	encode(pid, kbuf, klen);
	encode(key, kbuf, klen);
	lg_graph_iter_t it = lg_graph_iter_new(txn, DB_PROP_IDX, kbuf, klen, asof);
	if(!it)
		return lg_graph_txn_error(txn) ? lg_graph_txn_error(txn) : LG_E_INTERNAL;
	while((id = _iter_idx_nextID(it))){
		if(cnt == cap){
			cap = cap ? cap * 2 : 16;
			lg_logid_t *g = lg_mem_alloc(TXN_LG(txn), cap * sizeof *g);
			if(!g){
				lg_graph_iter_close(it);
				lg_mem_free(v);
				return _failc(txn, LG_E_NOMEM);
			}
			if(cnt)
				memcpy(g, v, cnt * sizeof *g);
			lg_mem_free(v);
			v = g;
		}
		v[cnt++] = id;
	}
	lg_graph_iter_close(it);
	const lg_err_t r = lg_graph_txn_error(txn);
	if(r){
		lg_mem_free(v);
		return r;
	}
	*ids = v;
	*n = cnt;
	return LG_OK;
}

lg_graph_iter_t lg_graph_node_edges_dir(lg_graph_txn_t txn, lg_node_t *node, unsigned int direction, lg_txnid_t asof){
	lg_graph_iter_t it;
	switch(direction){
		case LG_GRAPH_DIR_IN:
			it = lg_graph_node_edges_in(txn, node, asof);
			break;
		case LG_GRAPH_DIR_OUT:
			it = lg_graph_node_edges_out(txn, node, asof);
			break;
		default:
			it = lg_graph_node_edges(txn, node, asof);
	}
	return it;
}

// lookup edges within a node by type
static INLINE lg_graph_iter_t _graph_node_edges_type(lg_graph_txn_t txn, int dbi, lg_logid_t id, lg_strid_t typeID, lg_txnid_t asof){
	uint8_t kbuf[esizeof(id) + esizeof(typeID)];
	size_t klen = 0;
	encode(id, kbuf, klen);
	encode(typeID, kbuf, klen);
	return lg_graph_iter_new(txn, dbi, kbuf, klen, asof);
}

// The identities of the values an edge's first key field may equal, sorted and without duplicates. A value that was never
// stored matches no edge and is dropped. ids has room for nk; returns how many were kept (0 with the transaction's error set
// if resolving failed).
size_t lg_graph_edge_first_ids(lg_graph_txn_t txn, const lg_keyval_t *k, size_t nk, lg_strid_t *ids){
	size_t n = 0;
	for(size_t i = 0; i < nk; i++){
		txn->last = LG_OK;
		if(_keys_resolve(txn, 1, &k[i], 1, &ids[n], 1, 1))
			n++;
		else if(LG_E_BAD_ARG == txn->last)
			return _failc(txn, LG_E_BAD_ARG), 0; // a value the key field cannot hold is an error, not "matches nothing"
		else if(lg_graph_txn_error(txn))
			return 0;
	}
	return u64_uniq(ids, n);
}

// Edges come back in the order a full adjacency read gives (first-field string id, then log id), each direction's edges
// together, inbound first. ids is what lg_graph_edge_first_ids returned.
lg_graph_iter_t lg_graph_node_edges_dir_ids(lg_graph_txn_t txn, lg_node_t *node, unsigned int direction, const lg_strid_t *ids, size_t n, lg_txnid_t asof){
	lg_graph_iter_t head = NULL;
	for(int pass = 0; pass < 2; pass++){
		unsigned want = pass ? LG_GRAPH_DIR_OUT : LG_GRAPH_DIR_IN;
		if(!(direction & want))
			continue;
		for(size_t i = 0; i < n; i++)
			head = lg_graph_iter_concat(2, head, _graph_node_edges_type(txn, pass ? DB_SRCNODE_IDX : DB_TGTNODE_IDX, node->id, ids[i], asof));
	}
	return head;
}

lg_graph_iter_t lg_graph_node_edges_dir_keys(lg_graph_txn_t txn, lg_node_t *node, unsigned int direction, const lg_keyval_t *k, size_t nk, lg_txnid_t asof){
	lg_strid_t stack[16], *ids = nk <= 16 ? stack : malloc(nk * sizeof *ids);
	if(!ids){
		_failc(txn, LG_E_NOMEM);
		return NULL;
	}
	size_t n = lg_graph_edge_first_ids(txn, k, nk, ids);
	lg_graph_iter_t it = lg_graph_txn_error(txn) ? NULL : lg_graph_node_edges_dir_ids(txn, node, direction, ids, n, asof);
	if(ids != stack)
		free(ids);
	return it;
}

lg_graph_iter_t lg_graph_props(lg_graph_txn_t txn, lg_txnid_t asof){
	return _graph_entry_idx(txn, DB_PROP_IDX, 0, asof);
}

lg_graph_iter_t lg_graph_node_props(lg_graph_txn_t txn, lg_node_t *node, lg_txnid_t asof){
	return _graph_entry_idx(txn, DB_PROP_IDX, node->id, asof);
}

lg_graph_iter_t lg_graph_edge_props(lg_graph_txn_t txn, lg_edge_t *edge, lg_txnid_t asof){
	return _graph_entry_idx(txn, DB_PROP_IDX, edge->id, asof);
}

// Any change to key layout, comparators or encodings (including the string-intern hash) bumps this.
#define LG_FORMAT_VERSION 1
#define META_VERSION "version"
#define META_CREATED "created"
#define META_MODIFIED "modified"
#define META_HASHSEED "hashseed"
#define META_FLAGS "flags"
#define META_KEYS "keys"
#define META_BOUNDARY "boundary"

// meta values are varints (vint.h); timestamps are int64 microseconds since the Unix epoch (UTC) from the lg_t clock
static int _meta_put_u64(txn_t t, const char *name, uint64_t v){
	uint8_t b[VINT_MAX];
	buffer_t key = { strlen(name), (void *)name }, data = { vint_put(b, v), b };
	return db_put(t, DB_META, &key, &data, 0);
}

static int _meta_get_u64(txn_t t, const char *name, uint64_t *v){
	buffer_t key = { strlen(name), (void *)name }, data;
	int r = db_get(t, DB_META, &key, &data);
	if(DB_SUCCESS != r)
		return r;
	const uint8_t *p = data.data;
	if(!vint_get(&p, p + data.size, v) || p != (const uint8_t *)data.data + data.size)
		return EILSEQ;
	return DB_SUCCESS;
}

// modified = max(previous, now): a backwards clock step never reorders values
static int _touch_modified(txn_t t){
	uint64_t prev = 0, now = (uint64_t)lg_now(t->db->lg);
	int r = _meta_get_u64(t, META_MODIFIED, &prev);
	if(DB_SUCCESS != r && DB_NOTFOUND != r)
		return r;
	return _meta_put_u64(t, META_MODIFIED, now > prev ? now : prev);
}

lg_err_t lg_graph_txn_times(lg_graph_txn_t txn, int64_t *created, int64_t *modified){
	uint64_t c = 0, m = 0;
	int r = _meta_get_u64((txn_t)txn, META_CREATED, &c);
	if(DB_SUCCESS == r)
		r = _meta_get_u64((txn_t)txn, META_MODIFIED, &m);
	if(DB_SUCCESS == r){
		if(created) *created = (int64_t)c;
		if(modified) *modified = (int64_t)m;
	}
	return lg_err_from_raw(r);
}

lg_err_t lg_graph_txn_restore_times(lg_graph_txn_t txn, int64_t created, int64_t modified){
	txn_t t = (txn_t)txn;
	if(!TXN_RW(txn) || created < 0 || modified < created)
		return _arg(txn, LG_E_BAD_ARG);
	if(txn->txn.err)
		return txn->txn.err;
	int r = _meta_put_u64(t, META_CREATED, (uint64_t)created);
	if(DB_SUCCESS == r)
		r = _meta_put_u64(t, META_MODIFIED, (uint64_t)modified);
	return _fail(txn, r);
}

static int _boundary_get(lg_graph_txn_t txn, lg_txnid_t *end){
	uint64_t n;
	int r = _meta_get_u64((txn_t)txn, META_BOUNDARY, &n);
	if(DB_NOTFOUND == r){
		*end = 0;
		return DB_SUCCESS;
	}
	if(DB_SUCCESS == r)
		*end = n;
	return r;
}

// the initial-input boundary: the txn after the first one that enabled the job; 0 = not yet
lg_err_t lg_graph_txn_boundary(lg_graph_txn_t txn, lg_txnid_t *end){
	return lg_err_from_raw(_boundary_get(txn, end));
}

lg_err_t lg_graph_txn_restore_boundary(lg_graph_txn_t txn, lg_txnid_t end){
	txn_t t = (txn_t)txn;
	if(!TXN_RW(txn) || end > INT64_MAX)
		return _arg(txn, LG_E_BAD_ARG);
	if(txn->txn.err)
		return txn->txn.err;
	return _fail(txn, end ? _meta_put_u64(t, META_BOUNDARY, end) : DB_SUCCESS);
}

// $enabled was written: true arms the boundary for the outermost commit, false disarms it (the final value in the txn wins)
void lg_graph_txn_note_enabled(lg_graph_txn_t txn, int on){
	txn->boundary_armed = on != 0;
}

lg_err_t lg_graph_job_flags(lg_graph_txn_t txn, unsigned *flags){
	uint64_t f;
	int r = _meta_get_u64((txn_t)txn, META_FLAGS, &f);
	if(DB_NOTFOUND == r)
		r = EILSEQ;
	if(DB_SUCCESS == r)
		*flags = (unsigned)f;
	return lg_err_from_raw(r);
}

// the schema never changes after creation, so the pointer is stable for the life of the graph
lg_err_t lg_graph_keys(lg_graph_txn_t txn, const void **p, size_t *n){
	lg_graph_t g = (lg_graph_t)txn->txn.db;
	*p = g->keys;
	*n = g->keys_len;
	return LG_OK;
}

size_t lg_graph_key_fields(lg_graph_txn_t txn, int edges, const lg_keyfield_t **fl){
	lg_graph_t g = (lg_graph_t)txn->txn.db;
	*fl = g->kf[edges != 0];
	return g->nk[edges != 0];
}

static int _keys_load(lg_graph_t g, txn_t t){
	buffer_t key = { sizeof(META_KEYS) - 1, META_KEYS }, data;
	int r = db_get(t, DB_META, &key, &data);
	if(DB_NOTFOUND == r)
		return EILSEQ;
	if(DB_SUCCESS != r)
		return r;
	if(lg_keys_valid(data.data, data.size))
		return EILSEQ;
	g->keys = malloc(data.size);
	if(!g->keys)
		return ENOMEM;
	memcpy(g->keys, data.data, data.size);
	g->keys_len = data.size;
	for(int e = 0; e < 2; e++){
		lg_keyit_t it;
		lg_keyfield_t f;
		size_t n = 0;
		lg_keys_iter(&it, g->keys, g->keys_len, e);
		while(lg_keys_next(&it, &f)){
			g->kcode[e][n] = f.code;
			g->knull[e][n] = f.nullable != 0;
			g->kf[e][n] = f;
			n++;
		}
		g->nk[e] = n;
	}
	return DB_SUCCESS;
}

// the stored version: a varint, compared byte for byte (an encoding has one reading)
static size_t _version_bytes(uint8_t v[VINT_MAX]){ return vint_put(v, LG_FORMAT_VERSION); }

// writes the version stamp and the creation-time meta rows of a brand new graph
static lg_err_t _stamp_new(lg_graph_t g, struct txn_t *t, unsigned job_flags, const void *keys, size_t keys_len){
	uint8_t vbuf[VINT_MAX], seed[8];
	buffer_t vkey = { sizeof(META_VERSION) - 1, META_VERSION }, vdata = { _version_bytes(vbuf), vbuf };
	buffer_t kkey = { sizeof(META_KEYS) - 1, META_KEYS }, kdata = { keys_len, (void *)keys };
	buffer_t skey = { sizeof(META_HASHSEED) - 1, META_HASHSEED }, sdata = { sizeof seed, seed };
	const uint64_t now = (uint64_t)lg_now(g->db.lg);
	int r;
	lg_err_t e = lg_random(seed, sizeof seed);
	if(LG_OK != e)
		return e;
	if((r = db_put(t, DB_META, &vkey, &vdata, 0))
	   || (r = _meta_put_u64(t, META_CREATED, now))
	   || (r = _meta_put_u64(t, META_MODIFIED, now))
	   || (r = _meta_put_u64(t, META_FLAGS, job_flags))
	   || (r = db_put(t, DB_META, &kkey, &kdata, 0)))
		return lg_err_from_raw(r);
	return lg_err_from_raw(db_put(t, DB_META, &skey, &sdata, 0));
}

// an unstamped graph is only acceptable when brand new (an empty log): stamp it, else LG_E_VERSION
static lg_err_t _stamp_if_empty(lg_graph_t g, struct txn_t *t, unsigned job_flags, const void *keys, size_t keys_len){
	struct cursor_t c;
	buffer_t k, d;
	int r = txn_cursor_init(&c, t, DB_LOG);
	if(DB_SUCCESS != r)
		return lg_err_from_raw(r);
	r = cursor_get(&c, &k, &d, DB_FIRST);
	cursor_close(&c);
	if(DB_NOTFOUND == r)
		return _stamp_new(g, t, job_flags, keys, keys_len);
	return DB_SUCCESS == r ? LG_E_VERSION : lg_err_from_raw(r);
}

static int _load_hash_seed(lg_graph_t g, struct txn_t *t){
	buffer_t skey = { sizeof(META_HASHSEED) - 1, META_HASHSEED }, sdata;
	int r = db_get(t, DB_META, &skey, &sdata);
	if(DB_NOTFOUND == r || (DB_SUCCESS == r && sdata.size != 8))
		return EILSEQ; // a stamped graph always has a seed
	if(DB_SUCCESS != r)
		return r;
	g->hash_seed = be64_get(sdata.data);
	return DB_SUCCESS;
}

static lg_err_t _check_format_txn(lg_graph_t g, struct txn_t *t, int writable, unsigned job_flags, const void *keys, size_t keys_len){
	uint8_t vbuf[VINT_MAX];
	buffer_t key = { sizeof(META_VERSION) - 1, META_VERSION }, data = { 0, NULL };
	const size_t vn = _version_bytes(vbuf);
	int r = db_get(t, DB_META, &key, &data);
	lg_err_t e;
	if(DB_SUCCESS == r)
		e = (data.size == vn && !memcmp(data.data, vbuf, vn)) ? LG_OK : LG_E_VERSION;
	else if(DB_NOTFOUND == r)
		e = writable ? _stamp_if_empty(g, t, job_flags, keys, keys_len) : LG_E_VERSION;
	else
		e = lg_err_from_raw(r);
	if(LG_OK != e)
		return e;
	if(DB_SUCCESS == (r = _load_hash_seed(g, t))) // the version is good (or freshly stamped)
		r = _keys_load(g, t);
	return lg_err_from_raw(r);
}

// Stamps a fresh (empty) graph with the format version; refuses anything else.
static lg_err_t _check_format(lg_graph_t g, int writable, unsigned job_flags, const void *keys, size_t keys_len){
	struct txn_t t;
	int r = db_txn_init(&t, (db_t)g, NULL, writable ? 0 : DB_RDONLY);
	if(DB_SUCCESS != r)
		return lg_err_from_raw(r);
	lg_err_t e = _check_format_txn(g, &t, writable, job_flags, keys, keys_len);
	if(LG_OK == e)
		return lg_err_from_raw(txn_commit(&t));
	txn_abort(&t);
	return e;
}

static lg_err_t open_graph(lg_t *lg, const char *path, const unsigned int lgflags, const lg_graph_opts_t *opts, lg_graph_t *out){
	int r;
	lg_err_t e;
	size_t keys_len = 0;
	*out = NULL;
	if((opts && opts->sync > LG_SYNC_NONE) || (lgflags & ~(LG_RDONLY | LG_OPEN_CREATE | LG_OPEN_EXCL))){
		lg_set_error(lg, LG_E_BAD_ARG, "open: bad flags or options");
		return LG_E_BAD_ARG;
	}
	const int rdonly = !!(lgflags & LG_RDONLY);
	int db_flags = rdonly ? DB_RDONLY : 0;
	int flags = rdonly ? O_RDONLY : O_RDWR;
	if(lgflags & LG_OPEN_CREATE)
		flags |= O_CREAT;
	if(lgflags & LG_OPEN_EXCL)
		flags |= O_EXCL;
	const int mode = opts && opts->mode ? (int)opts->mode : 0660;
	// before db_init: a bad schema must not leave a freshly created file behind
	const void *keys = opts && opts->keys ? opts->keys : lg_keys_default(&keys_len);
	if(opts && opts->keys)
		keys_len = opts->keys_len;
	if(lg_keys_valid(keys, keys_len)){
		lg_set_error(lg, LG_E_BAD_ARG, "open: invalid key schema");
		return LG_E_BAD_ARG;
	}
	lg_graph_t g = malloc(sizeof(*g));
	if(!g)
		return LG_E_NOMEM;
	if(opts && opts->sync)
		db_flags |= DB_NOSYNC;
	g->hash = lg_hash64;
	g->hash_seed = 0;
	g->keys = NULL;
	g->keys_len = 0;
	memset(g->nk, 0, sizeof g->nk);
	// mdb_env_open was seen to hand back a busted env that fails with EINVAL, where a fresh attempt works; a persistent
	// EINVAL (bad flags, bad table) must not spin forever. No cause is known and the suite never triggers it (not the
	// open/delete race either), so a retry says so: if it happens, the log is the lead.
	int attempts = 0;
	do{
		if(attempts)
			lg_logf(lg, LG_SUB_DB, LG_LOG_WARN, "open: EINVAL from the database, retrying (attempt %d)", attempts + 1);
		// explicitly disable DB_WRITEMAP - lg_graph_txn_reset current depends on nested write txns
		size_t pad = opts && opts->pad_size ? opts->pad_size : (size_t)1 << 30, max = opts ? opts->max_size : 0;
		r = db_init(lg, (db_t)g, path, flags, mode, db_flags & ~DB_WRITEMAP, DBS, DB_INFO, pad, max, opts ? opts->max_readers : 0);
	}while(EINVAL == r && ++attempts < 5);
	if(DB_SUCCESS == r){
		e = _check_format(g, !rdonly, opts ? opts->job_flags & LG_JOB_FLAGS_ALL : 0, keys, keys_len);
		if(LG_OK == e){
			if(opts && opts->keys && !lg_keys_equal(g->keys, g->keys_len, opts->keys, opts->keys_len))
				lg_logf(lg, LG_SUB_DB, LG_LOG_WARN, "open: the supplied key schema differs from the one this graph was created with; the stored schema is used");
			*out = g;
			return LG_OK;
		}
		db_close((db_t)g);
		lg_logf(lg, LG_SUB_DB, LG_LOG_ERROR, "open: %s", lg_err_name(e));
	}else{
		e = lg_err_logged(lg, DB_NOTFOUND == r ? DB_VERSION_MISMATCH : r, "open"); // a missing sub-db means a file from another format
	}
	free(g->keys);
	free(g);
	return e;
}

lg_err_t lg_graph_open(lg_t *lg, const char *path, unsigned int flags, const lg_graph_opts_t *opts, lg_graph_t *out){
	return open_graph(lg, path, flags, opts, out);
}

lg_err_t lg_graph_txn_begin(lg_graph_t g, lg_graph_txn_t parent, unsigned int flags, lg_graph_txn_t *out){
	const unsigned restore = flags & LG_GRAPH_TXN_RESTORE, noncanonical = flags & LG_GRAPH_TXN_NONCANONICAL;
	flags &= ~(LG_GRAPH_TXN_RESTORE | LG_GRAPH_TXN_NONCANONICAL);
	*out = NULL;
	lg_graph_txn_t txn = malloc(sizeof(*txn));
	if(!txn)
		return LG_E_NOMEM;
	int r = db_txn_init((txn_t)txn, (db_t)g, (txn_t)parent, flags);
	if(DB_SUCCESS != r){
		free(txn);
		return lg_err_from_raw(r);
	}
	if(parent){
		// for child write txns, take snapshot of parent data
		_txn_copy_tail(txn, parent, offsetof(struct lg_graph_txn_t, last));
	}else{
		// for parent write txns, we need to harvest the nextID
		txn->next_strID = txn->next_detailID = txn->next_logID = txn->node_delta = txn->edge_delta = 0;
		txn->derive_pos = 0;
		txn->row.id = txn->asof_id = 0;
		txn->stamp_us = 0;
		txn->boundary_armed = 0;
		txn->sys_flags = 0;
		txn->who = NULL;
		txn->owner_at = 0;
		txn->restore = restore;
		txn->noncanonical = noncanonical;
		txn->begin_nextID = TXN_RW(txn) ? _graph_log_nextID(txn, 0) : 0;
		if(TXN_RW(txn) && !txn->begin_nextID){
			lg_err_t e = txn->txn.err ? txn->txn.err : LG_E_INTERNAL;
			txn_abort((txn_t)txn);
			free(txn);
			return e;
		}

		// other prev_* fields are only valid if prev_start is non-zero
		txn->prev_start = 0;
	}
	txn->last = LG_OK; // a child starts clean, not with the parent's last failure
	*out = txn;
	return LG_OK;
}

static INLINE int _fetch_info(lg_graph_txn_t txn){
	if(!txn->prev_start){
		struct cursor_t c;
		int r = txn_cursor_init(&c, (txn_t)txn, DB_TXNLOG);
		if(DB_SUCCESS != r){
			_fail(txn, r);
			return 0;
		}
		r = cursor_get(&c, NULL, NULL, DB_LAST);
		if(DB_SUCCESS == r){
			buffer_t data, key;
			r = cursor_get(&c, &key, &data, DB_GET_CURRENT);
			if(DB_SUCCESS == r){
				size_t i = 0;
				decode(txn->prev_id, key.data, i);
				decode(txn->prev_start, key.data, i);
				decode(txn->prev_count, key.data, i);
				if(i != key.size){
					r = EILSEQ;
				}else{
					i = 0;
					uint64_t stamp;
					decode(txn->prev_nodes, data.data, i);
					decode(txn->prev_edges, data.data, i);
					decode(stamp, data.data, i);
					if(i != data.size)
						r = EILSEQ;
				}
			}
		}else if(DB_NOTFOUND == r){
			txn->prev_start = 1; // fudged to make the return statement easy
			txn->prev_id = txn->prev_count = 0;
			txn->prev_nodes = txn->prev_edges = 0;
			r = DB_SUCCESS;
		}
		cursor_close(&c);
		if(DB_SUCCESS != r){
			txn->prev_start = 0;
			_fail(txn, r);
			return 0;
		}
	}
	return txn->prev_start + txn->prev_count == txn->begin_nextID;
}

// aborts without freeing the lg_graph_txn_t. A nested txn hands back to its parent only what it read of the previous txn's
// txnlog row (prev_id on); its id counters (next_logID, next_strID, next_detailID) are not handed back, as its writes are rolled back.
static void _txn_abort_keep(lg_graph_txn_t txn){
	lg_graph_txn_t parent = TXN_PARENT(txn);
	if(parent)
		_txn_copy_tail(parent, txn, offsetof(struct lg_graph_txn_t, prev_id));
	txn_abort((txn_t)txn);
}

void lg_graph_txn_abort(lg_graph_txn_t txn){
	_txn_abort_keep(txn);
	free(txn);
}

// run the derived-property pass over everything written since the last pass
lg_err_t lg_graph_txn_derive(lg_graph_txn_t txn){
	unsigned flags = 0;
	lg_err_t e;
	if(txn->txn.err)
		return txn->txn.err;
	if(!TXN_RW(txn))
		return _arg(txn, LG_E_BAD_ARG);
	if(txn->restore)
		return LG_OK;
	if((e = lg_graph_job_flags(txn, &flags)))
		return _failc(txn, e);
	if(flags & LG_JOB_NO_DEPTH)
		return LG_OK;
	if((e = lg_derive(txn, txn->derive_pos ? txn->derive_pos : txn->begin_nextID)))
		return _failc(txn, e);
	txn->derive_pos = lg_graph_log_next_id(txn);
	return LG_OK;
}

// records the log written since the last boundary as one txnlog segment and starts the next one here
static int _txnlog_close(lg_graph_txn_t txn){
	lg_logid_t nextID = txn->begin_nextID;
	lg_logid_t count = txn->next_logID - nextID;
	uint64_t nodes = txn->prev_nodes + txn->node_delta;
	uint64_t edges = txn->prev_edges + txn->edge_delta;
	lg_txnid_t txnID = txn->prev_id + 1;
	if(!txn->stamp_us)
		txn->stamp_us = lg_now(TXN_LG(txn));
	uint64_t stamp = (uint64_t)txn->stamp_us;
	uint8_t kbuf[esizeof(txnID) + esizeof(nextID) + esizeof(count)];
	uint8_t dbuf[esizeof(nodes) + esizeof(edges) + esizeof(stamp)];
	buffer_t key = { 0, kbuf }, data = { 0, dbuf };

	encode(txnID,  kbuf, key.size);
	encode(nextID, kbuf, key.size);
	encode(count,  kbuf, key.size);
	encode(nodes,  dbuf, data.size);
	encode(edges,  dbuf, data.size);
	encode(stamp,  dbuf, data.size);

	int r = db_put((txn_t)txn, DB_TXNLOG, &key, &data, DB_APPEND);
	if(DB_SUCCESS == r){
		txn->prev_id = txnID;
		txn->prev_start = nextID;
		txn->prev_count = count;
		txn->prev_nodes = nodes;
		txn->prev_edges = edges;
		txn->node_delta = txn->edge_delta = 0;
		txn->begin_nextID = txn->next_logID;
	}
	return r;
}

// after a txnlog record closes: if $enabled=true was written in it, the first such txn fixes the job's initial input (once set it never moves)
static int _boundary_record(lg_graph_txn_t txn){
	if(!txn->boundary_armed)
		return DB_SUCCESS;
	txn->boundary_armed = 0;
	if(txn->restore)
		return DB_SUCCESS;
	lg_txnid_t have;
	int r = _boundary_get(txn, &have);
	if(DB_SUCCESS == r && !have)
		r = _meta_put_u64((txn_t)txn, META_BOUNDARY, txn->prev_id + 1);
	return r;
}

// closes the log segment the txn wrote: its txnlog record, the boundary, then the flows' catch-up over it (lg_flows_ffwd;
// not in a restore, which brings the flows' bookmarks with it)
static lg_err_t _segment_close(lg_graph_txn_t txn){
	int r = _txnlog_close(txn);
	if(DB_SUCCESS == r)
		r = _boundary_record(txn);
	if(DB_SUCCESS != r)
		return _fail(txn, r);
	return txn->restore ? LG_OK : _failc(txn, lg_flows_ffwd(txn, txn->prev_id));
}

// before a txnlog record closes: if the segment changed a setting, its change row (the txn id it is about to get)
static lg_err_t _change_record(lg_graph_txn_t txn){
	unsigned f = txn->sys_flags;
	if(!f)
		return LG_OK;
	txn->sys_flags = 0;
	return lg_change_put(txn, txn->prev_id + 1, f, txn->who);
}

lg_err_t lg_graph_txn_split(lg_graph_txn_t txn){
	if(txn->txn.err)
		return txn->txn.err;
	if(!TXN_RW(txn) || TXN_PARENT(txn))
		return _arg(txn, LG_E_BAD_ARG);
	lg_err_t e = lg_graph_txn_derive(txn);
	if(e)
		return e;
	if(!_fetch_info(txn))
		return _fail(txn, RAW_RECORDED);
	if(txn->next_logID <= txn->begin_nextID)
		return LG_OK;
	if((e = _change_record(txn)))
		return e;
	return _segment_close(txn);
}

// commits a top-level write txn whose log work ended with r (else aborts it), stamping "modified" unless it is a restore; raw result
static int _commit_top(lg_graph_txn_t txn, int r){
	if(DB_SUCCESS == r && !txn->restore)
		r = _touch_modified((txn_t)txn);
	if(DB_SUCCESS == r)
		return txn_commit((txn_t)txn);
	txn_abort((txn_t)txn);
	return r;
}

lg_err_t lg_graph_txn_commit(lg_graph_txn_t txn){
	int r;
	lg_err_t e = LG_OK;
	lg_graph_txn_t parent;
	if(txn->txn.err){
		// a recorded failure poisons the txn: never commit partial work
		e = txn->txn.err;
		_txn_abort_keep(txn);
	}else if(!txn->txn.updated){
		// nothing happened
		_txn_abort_keep(txn);
	}else if((parent = TXN_PARENT(txn))){
		// nested write txn
		r = txn_commit((txn_t)txn);
		e = lg_err_from_raw(r);
		if(DB_SUCCESS == r)
			_txn_copy_tail(parent, txn, offsetof(struct lg_graph_txn_t, last));
		else if(txn->prev_start != parent->prev_start)
			_txn_copy_tail(parent, txn, offsetof(struct lg_graph_txn_t, prev_id));
		memset(txn, 0, sizeof(*txn));
	}else if((e = lg_graph_txn_derive(txn))){
		txn_abort((txn_t)txn);
	}else if(!_fetch_info(txn)){
		// every commit that grows the log must be covered by a txnlog record, so a gap is corruption
		e = txn->txn.err ? txn->txn.err : LG_E_CORRUPT;
		txn_abort((txn_t)txn);
	}else if(txn->next_logID > txn->begin_nextID && (e = _change_record(txn))){
		txn_abort((txn_t)txn);
	}else if(txn->next_logID > txn->begin_nextID){
		// write txn w/ valid txnlog table
		e = _segment_close(txn);
		r = _commit_top(txn, e ? RAW_RECORDED : DB_SUCCESS);
		e = e ? e : lg_err_from_raw(r);
	}else{
		// write txn that left the log alone (flow, task and queue changes only); it still stamps the job as modified
		e = lg_err_from_raw(_commit_top(txn, DB_SUCCESS));
	}

	free(txn);

	return e;
}


lg_t *lg_graph_lg(lg_graph_t g){
	return g->db.lg;
}

lg_graph_t lg_graph_txn_graph(lg_graph_txn_t txn){
	return (lg_graph_t)((txn_t)txn)->db;
}

lg_err_t lg_graph_txn_error(lg_graph_txn_t txn){
	return txn->txn.err;
}

lg_err_t lg_graph_txn_last_error(lg_graph_txn_t txn){
	return txn->last;
}

lg_err_t lg_graph_size(lg_graph_t g, size_t *size){
	return lg_err_from_raw(db_size((db_t)g, size));
}

lg_err_t lg_graph_stamp(lg_graph_t g, uint64_t *stamp){
	return lg_err_from_raw(db_last_txn((db_t)g, stamp));
}

lg_err_t lg_graph_snapshot_to_fd(lg_graph_t g, int fd, int compact){
	return lg_err_from_raw(db_snapshot_to_fd((db_t)g, fd, compact));
}

void lg_graph_set_hash_for_test(lg_graph_t g, uint64_t (*fn)(const void *, size_t, uint64_t)){
	g->hash = fn ? fn : lg_hash64;
}

lg_err_t lg_graph_grow(lg_graph_t g){
	return lg_err_from_grow(db_grow((db_t)g));
}

lg_err_t lg_graph_regrow(lg_graph_t g, int *tries){
	return lg_err_grow((db_t)g, tries);
}

lg_err_t lg_graph_redo(lg_graph_t g, lg_err_t (*step)(void *ud), void *ud){
	for(int tries = 0;;){
		lg_err_t r = step(ud);
		if(r != LG_E_AGAIN || (r = lg_graph_regrow(g, &tries)))
			return r;
	}
}

lg_err_t lg_graph_times(lg_graph_t g, int64_t *created, int64_t *modified){
	struct txn_t t;
	uint64_t c = 0, m = 0;
	int r = db_txn_init(&t, (db_t)g, NULL, DB_RDONLY);
	if(DB_SUCCESS != r)
		return lg_err_from_raw(r);
	r = _meta_get_u64(&t, META_CREATED, &c);
	if(DB_SUCCESS == r)
		r = _meta_get_u64(&t, META_MODIFIED, &m);
	txn_abort(&t);
	if(DB_SUCCESS == r){
		if(created) *created = (int64_t)c;
		if(modified) *modified = (int64_t)m;
	}
	return lg_err_from_raw(r);
}

void lg_graph_close(lg_graph_t g){
	if(g){
		db_close((db_t)g);
		free(g->keys);
		free(g);
	}
}

// loads the newest txnlog row into prev_* (once); 0, with the failure on the txn, if it cannot
static INLINE int _prev_loaded(lg_graph_txn_t txn){
	if(!txn->prev_start)
		_fetch_info(txn);
	return txn->prev_start != 0;
}

// Reads the txnlog row of txn q (by_log == 0) or the row whose log range holds record q (by_log != 0) into *row; 1 if
// there is one, 0 if not (a read failure is on the txn). The last row read is kept: rows never change once written.
static int _txnlog_row(lg_graph_txn_t txn, int by_log, uint64_t q, txn_info_t row){
	if(txn->row.id && (by_log ? q >= txn->row.start && q - txn->row.start < txn->row.count : q == txn->row.id)){
		*row = txn->row;
		return 1;
	}
	uint8_t kbuf[3 * esizeof(uint64_t)];
	buffer_t data, key = { 0, kbuf };

	// the magic query keys (see magic_txnlog_cmp)
	encode(0, kbuf, key.size);
	encode(by_log ? 1 : 0, kbuf, key.size);
	encode(q, kbuf, key.size);

	struct cursor_t c;
	int r = txn_cursor_init(&c, (txn_t)txn, DB_TXNLOG);
	if(DB_SUCCESS != r){
		_fail(txn, r);
		return 0;
	}
	r = cursor_get(&c, &key, &data, DB_SET_KEY);
	if(DB_SUCCESS == r){
		size_t i = 0;
		decode(row->id, key.data, i);
		decode(row->start, key.data, i);
		decode(row->count, key.data, i);
		if(i != key.size){
			r = EILSEQ;
		}else{
			i = 0;
			decode(row->nodes, data.data, i);
			decode(row->edges, data.data, i);
			decode(row->stamp, data.data, i);
			if(i != data.size)
				r = EILSEQ;
		}
	}
	cursor_close(&c);
	if(DB_SUCCESS == r){
		txn->row = *row;
		return 1;
	}
	if(DB_NOTFOUND != r)
		_fail(txn, r);
	return 0;
}

// the row of a txn the txnlog must hold (t <= prev_id): a missing one is corruption
static int _txnlog_row_must(lg_graph_txn_t txn, lg_txnid_t t, txn_info_t row){
	if(_txnlog_row(txn, 0, t, row))
		return 1;
	if(!txn->txn.err)
		_failc(txn, LG_E_CORRUPT);
	return 0;
}

// whether the open write txn has log records no txnlog row covers yet (they are the pending txn, id prev_id + 1)
static INLINE int _has_tail(lg_graph_txn_t txn){
	return TXN_RW(txn) && txn->begin_nextID < _graph_log_nextID(txn, 0);
}

lg_txnid_t lg_graph_txn_next_id(lg_graph_txn_t txn){
	return _prev_loaded(txn) ? txn->prev_id + 1 : 0;
}

lg_txnid_t lg_graph_txn_end_id(lg_graph_txn_t txn){
	return _prev_loaded(txn) ? lg_graph_txn_count(txn) + 1 : 0;
}

lg_txnid_t lg_graph_txn_count(lg_graph_txn_t txn){
	return _prev_loaded(txn) ? txn->prev_id + (_has_tail(txn) ? 1 : 0) : 0;
}

lg_logid_t lg_graph_asof_log(lg_graph_txn_t txn, lg_txnid_t asof){
	if(!asof)
		return 0;
	if(asof == txn->asof_id)
		return txn->asof_log;
	if(!_prev_loaded(txn))
		return 0;
	if(asof > txn->prev_id){
		// the pending txn is the next one: as of it, only what the open write txn has logged since its last row is hidden
		return asof == txn->prev_id + 1 && _has_tail(txn) ? txn->begin_nextID : 0;
	}
	struct txn_info_t row;
	if(!_txnlog_row_must(txn, asof, &row))
		return 0;
	txn->asof_id = asof;
	txn->asof_log = row.start;
	return row.start;
}

lg_err_t lg_graph_txn_log_range(lg_graph_txn_t txn, lg_txnid_t t, lg_logid_t *start, lg_logid_t *end){
	if(!_prev_loaded(txn))
		return txn->txn.err;
	if(!t || t > txn->prev_id + 1 || (t == txn->prev_id + 1 && !_has_tail(txn)))
		return LG_E_NOT_FOUND;
	if(t == txn->prev_id + 1){
		*start = txn->begin_nextID;
		*end = _graph_log_nextID(txn, 0);
		return LG_OK;
	}
	struct txn_info_t row;
	if(!_txnlog_row_must(txn, t, &row))
		return txn->txn.err;
	*start = row.start;
	*end = row.start + row.count;
	return LG_OK;
}

lg_txnid_t lg_graph_log_txnid(lg_graph_txn_t txn, lg_logid_t id){
	if(!id || id >= _graph_log_nextID(txn, 0) || !_prev_loaded(txn))
		return 0;
	if(TXN_RW(txn) && id >= txn->begin_nextID)
		return txn->prev_id + 1;
	struct txn_info_t row;
	// every record below the open txn's is in some row
	return _txnlog_row(txn, 1, id, &row) ? row.id : (txn->txn.err ? 0 : (_failc(txn, LG_E_CORRUPT), 0));
}

int64_t lg_graph_txn_stamp(lg_graph_txn_t txn, lg_txnid_t t){
	if(!t || !_prev_loaded(txn))
		return 0;
	if(t > txn->prev_id){
		if(t != txn->prev_id + 1 || !_has_tail(txn))
			return 0;
		if(!txn->stamp_us)
			txn->stamp_us = lg_now(TXN_LG(txn));
		return txn->stamp_us;
	}
	struct txn_info_t row;
	return _txnlog_row_must(txn, t, &row) ? (int64_t)row.stamp : 0;
}

lg_err_t lg_graph_txn_stamp_first(lg_graph_txn_t txn, lg_txnid_t asof, int (*pred)(int64_t stamp_us, void *ud), void *ud, lg_txnid_t *first){
	*first = 0;
	if(!_prev_loaded(txn))
		return txn->txn.err;
	struct cursor_t c;
	int r = txn_cursor_init(&c, (txn_t)txn, DB_TXNLOG);
	if(DB_SUCCESS != r)
		return _fail(txn, r);
	buffer_t key, data;
	for(r = cursor_get(&c, &key, &data, DB_FIRST); DB_SUCCESS == r; r = cursor_get(&c, &key, &data, DB_NEXT)){
		uint64_t id, start, count, nodes, edges, stamp;
		size_t i = 0;
		(void)start; (void)count; (void)nodes; (void)edges;
		decode(id, key.data, i);
		decode(start, key.data, i);
		decode(count, key.data, i);
		if(i != key.size){
			r = EILSEQ;
			break;
		}
		if(asof && id >= asof)
			break;
		i = 0;
		decode(nodes, data.data, i);
		decode(edges, data.data, i);
		decode(stamp, data.data, i);
		if(i != data.size){
			r = EILSEQ;
			break;
		}
		if(pred((int64_t)stamp, ud)){
			*first = id;
			break;
		}
	}
	cursor_close(&c);
	if(DB_SUCCESS != r && DB_NOTFOUND != r)
		return _fail(txn, r);
	// the open txn's pending id has no row yet but carries the stamp it will commit with
	if(!*first && _has_tail(txn) && (!asof || asof > txn->prev_id + 1) && pred(lg_graph_txn_stamp(txn, txn->prev_id + 1), ud))
		*first = txn->prev_id + 1;
	return txn->txn.err;
}

int64_t lg_graph_entry_stamp(lg_graph_txn_t txn, lg_entry_t *e, lg_txnid_t asof){
	lg_txnid_t t = lg_graph_entry_update_id(txn, e, asof);
	return t ? lg_graph_txn_stamp(txn, t) : 0;
}

// the node (or edge) count as of asof: the txnlog keeps the totals after each txn, so no log is read
static size_t _graph_count(lg_graph_txn_t txn, lg_txnid_t asof, int edges){
	if(!_prev_loaded(txn) || asof == 1)
		return 0;
	if(asof && asof <= txn->prev_id){
		struct txn_info_t row;
		return _txnlog_row_must(txn, asof - 1, &row) ? (size_t)(edges ? row.edges : row.nodes) : 0;
	}
	// the newest row, plus what the open write txn has changed since (not as of the pending txn itself)
	const int64_t delta = asof == txn->prev_id + 1 ? 0 : edges ? txn->edge_delta : txn->node_delta;
	return (size_t)((edges ? txn->prev_edges : txn->prev_nodes) + delta);
}

size_t lg_graph_nodes_count(lg_graph_txn_t txn, lg_txnid_t asof){
	return _graph_count(txn, asof, 0);
}

size_t lg_graph_edges_count(lg_graph_txn_t txn, lg_txnid_t asof){
	return _graph_count(txn, asof, 1);
}

size_t lg_graph_stamp_text(int64_t stamp_us, char out[LG_STAMP_TEXT]){
	time_t secs = (time_t)(stamp_us / 1000000);
	int64_t us = stamp_us % 1000000;
	if(us < 0){
		us += 1000000;
		secs--;
	}
	struct tm tm;
	if(!gmtime_r(&secs, &tm) || tm.tm_year < -1900 || tm.tm_year > 9999 - 1900){
		out[0] = 0;
		return 0;
	}
	int n = snprintf(out, LG_STAMP_TEXT, "%04d-%02d-%02dT%02d:%02d:%02d.%06dZ", tm.tm_year + 1900, tm.tm_mon + 1,
	                 tm.tm_mday, tm.tm_hour, tm.tm_min, tm.tm_sec, (int)us);
	return (size_t)n;
}

lg_err_t lg_graph_txn_restore_stamp(lg_graph_txn_t txn, int64_t stamp_us){
	if(!TXN_RW(txn) || !txn->restore || stamp_us <= 0)
		return _arg(txn, LG_E_BAD_ARG);
	txn->stamp_us = stamp_us;
	return LG_OK;
}

static char *blob_(lg_graph_txn_t txn, uint64_t id, size_t *len, int db1){
	if(!id){
		_arg(txn, LG_E_BAD_ARG);
		if(len)
			*len = 0;
		return NULL;
	}
	buffer_t key = { sizeof(id), &id }, data;
	int r = db_get((txn_t)txn, db1, &key, &data);
	if(DB_SUCCESS != r){
		// every id handed out refers to a stored blob, so a miss means corruption
		_fail(txn, DB_NOTFOUND == r ? EILSEQ : r);
		if(len)
			*len = 0;
		return NULL;
	}
	if(len)
		*len = data.size;
	return data.data;
}

lg_err_t lg_graph_detail_put(lg_graph_txn_t txn, const void *data, size_t len, uint64_t *id){
	if(!TXN_RW(txn) || !len)
		return _arg(txn, LG_E_BAD_ARG);
	return __resolve_blob(txn, id, data, len, 0, &txn->next_detailID, DB_DETAIL, DB_DETAIL_IDX) ? LG_OK : lg_graph_txn_error(txn);
}

const void *lg_graph_detail_get(lg_graph_txn_t txn, uint64_t id, size_t *len){
	return blob_(txn, id, len, DB_DETAIL);
}

char *lg_graph_string(lg_graph_txn_t txn, lg_strid_t id, size_t *len){
	if(!id){
		if(len)
			*len = 0;
		return NULL;
	}
	return blob_(txn, id, len, DB_SCALAR);
}

int lg_graph_fd(lg_graph_t g){
	return g->db.fd;
}
