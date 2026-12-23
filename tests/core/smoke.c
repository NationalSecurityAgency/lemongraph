/* Smoke test for the copied core: create a graph, write, commit, reopen, read back. */
#include <errno.h>
#include <fcntl.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

#include "db.h"
#include "flow_int.h"
#include "idhelp.h"
#include "lg.h"
#include "graph_int.h"
#include "graph_sys.h"
#include "lmdb.h"
#include "value.h"

#include "opnhelp.h"
#include "check.h"
#include "tmphelp.h"

/* Raw LMDB inspections must use the same mapping mode as lg on 32-bit. */
#if SIZE_MAX < UINT64_MAX
#define RAW_MDB_FLAGS (MDB_NOSUBDIR | MDB_REMAP_CHUNKS)
#else
#define RAW_MDB_FLAGS MDB_NOSUBDIR
#endif

static uint64_t const_hash(const void *d, size_t n, uint64_t seed){ (void)d; (void)n; (void)seed; return 42; }

static int64_t fake_clock(void *ud){ return *(int64_t *)ud; }

/* db_init refuses a sub-db with no name and cleans up after itself (the read txn it opened is not left behind). */
static void db_init_bad_name(const char *dir){
	char path[256];
	snprintf(path, sizeof path, "%s/badname.db", dir);
	struct db_t d;
	dbi_t dbis[] = { { NULL, 0, NULL } };
	CHECK(EINVAL == db_init(NULL, &d, path, O_RDWR | O_CREAT, 0660, 0, 1, dbis, 0, 0, 0));
	CHECK(0 == unlink(path));

	/* a file this call created (EXCL) is removed again, with its lock file */
	char lock[270];
	snprintf(lock, sizeof lock, "%s-lock", path);
	CHECK(EINVAL == db_init(NULL, &d, path, O_RDWR | O_CREAT | O_EXCL, 0660, 0, 1, dbis, 0, 0, 0));
	CHECK(-1 == access(path, F_OK) && ENOENT == errno);
	CHECK(-1 == access(lock, F_OK) && ENOENT == errno);
}

/* Open flags: a missing graph is not created without CREATE, EXCL refuses an existing one, and opts.mode sets the file mode. */
static void open_flags(const char *dir){
	char path[256];
	snprintf(path, sizeof path, "%s/flags.db", dir);
	CHECK(LG_E_NOT_FOUND == t_open_err(NULL, path, 0, NULL));
	CHECK(LG_E_NOT_FOUND == t_open_err(NULL, path, LG_RDONLY, NULL));
	CHECK(LG_E_BAD_ARG == t_open_err(NULL, path, 0x80u, NULL));
	lg_graph_opts_t o = { .mode = 0600 };
	lg_graph_t g = t_open(NULL, path, LG_OPEN_CREATE | LG_OPEN_EXCL, &o);
	CHECK(g);
	lg_graph_close(g);
	struct stat st;
	CHECK(0 == stat(path, &st) && 0600 == (st.st_mode & 0777));
	CHECK(LG_E_EXISTS == t_open_err(NULL, path, LG_OPEN_CREATE | LG_OPEN_EXCL, NULL));
	CHECK((g = t_open(NULL, path, 0, NULL)));
	lg_graph_close(g);
	CHECK(0 == unlink(path));
}

/* lg_graph_node_edges_dir_keys: a node's edges by first key field, per direction, for one value or several. */
static size_t count_edges(lg_graph_txn_t t, lg_node_t *n, unsigned dir, const char *const *types, size_t nt){
	uint8_t buf[4][16];
	lg_keyval_t k[4];
	for(size_t i = 0; i < nt; i++)
		k[i] = t_idk(buf[i], sizeof buf[i], types[i], strlen(types[i]));
	lg_graph_iter_t it = lg_graph_node_edges_dir_keys(t, n, dir, k, nt, 0);
	size_t c = 0;
	for(lg_entry_t *e; it && (e = lg_graph_iter_next(it)); c++)
		lg_mem_free(e);
	if(it)
		lg_graph_iter_close(it);
	return c;
}

static void edges_by_type(const char *dir){
	char path[256];
	snprintf(path, sizeof path, "%s/bytype.db", dir);
	lg_graph_t g = t_open(NULL, path, LG_OPEN_CREATE, NULL);
	CHECK(g);
	lg_graph_txn_t t = t_begin(g, NULL, 0);
	CHECK(t);
	lg_node_t *a = t_node_resolve(t, "t", 1, "a", 1), *b = t_node_resolve(t, "t", 1, "b", 1), *c = t_node_resolve(t, "t", 1, "c", 1);
	lg_edge_t *e1 = t_edge_resolve(t, a, b, "x", 1, "1", 1), *e2 = t_edge_resolve(t, a, c, "y", 1, "1", 1), *e3 = t_edge_resolve(t, c, a, "x", 1, "1", 1);
	CHECK(a && b && c && e1 && e2 && e3);
	const char *x[] = { "x" }, *xy[] = { "x", "y" }, *z[] = { "z" };
	CHECK(1 == count_edges(t, a, LG_GRAPH_DIR_OUT, x, 1));
	CHECK(1 == count_edges(t, a, LG_GRAPH_DIR_IN, x, 1));
	CHECK(2 == count_edges(t, a, LG_GRAPH_DIR_IN | LG_GRAPH_DIR_OUT, x, 1));
	CHECK(2 == count_edges(t, a, LG_GRAPH_DIR_OUT, xy, 2));
	CHECK(0 == count_edges(t, a, LG_GRAPH_DIR_OUT, z, 1));
	CHECK(0 == lg_graph_txn_error(t));
	lg_mem_free(a); lg_mem_free(b); lg_mem_free(c); lg_mem_free(e1); lg_mem_free(e2); lg_mem_free(e3);
	lg_graph_txn_abort(t);
	lg_graph_close(g);
	CHECK(0 == unlink(path));
}

/* The *_set_json setters store the canonical form: arrays sorted and duplicate-free at any depth, containers in arrays refused. */
static void canonical_setters(const char *dir){
	char path[256];
	snprintf(path, sizeof path, "%s/canon.db", dir);
	lg_graph_t g = t_open(NULL, path, LG_OPEN_CREATE, NULL);
	CHECK(g);
	lg_graph_txn_t t = t_begin(g, NULL, 0);
	CHECK(t);
	lg_node_t *a = t_node_resolve(t, "t", 1, "A", 1), *b = t_node_resolve(t, "t", 1, "B", 1);
	lg_edge_t *e = t_edge_resolve(t, a, b, "e", 1, "x", 1);
	CHECK(a && b && e);
	static const char in[] = "{\"s\":[\"c\",\"a\",\"b\",\"a\"],\"o\":{\"n\":[3,1,2,1],\"z\":1,\"d\":{\"y\":[2,1],\"y\":[9,8,9]},\"z\":2},\"k\":1,\"k\":2}";
	static const char out[] = "{\"s\":[\"a\",\"b\",\"c\"],\"o\":{\"n\":[1,2,3],\"d\":{\"y\":[8,9]},\"z\":2},\"k\":2}";
	uint8_t *want;
	size_t wn;
	CHECK(0 == lg_value_encode(NULL, out, sizeof out - 1, &want, &wn));
	lg_prop_t *g0 = lg_graph_set_json(t, "p", 1, in, sizeof in - 1);
	CHECK(g0);
	lg_prop_t *pn = lg_graph_node_set_json(t, a, "p", 1, in, sizeof in - 1);
	lg_prop_t *pe = lg_graph_edge_set_json(t, e, "p", 1, in, sizeof in - 1);
	CHECK(pn && pe);
	lg_prop_t *pp = lg_graph_edge_set_json(t, e, "q", 1, "{\"a\":{\"b\":2,\"b\":1},\"a\":{\"c\":[2,1,2],\"c\":[4,3,4]}}", 49);
	CHECK(pp);
	lg_prop_t *each[3] = { g0, pn, pe };
	for(int i = 0; i < 3; i++){
		size_t n;
		char *v = lg_graph_string(t, each[i]->val, &n);
		CHECK(v && n == wn && !memcmp(v, want, wn));
	}
	uint8_t *w2;
	size_t n2, n;
	CHECK(0 == lg_value_encode(NULL, "{\"a\":{\"c\":[3,4]}}", 17, &w2, &n2));
	char *v = lg_graph_string(t, pp->val, &n);
	CHECK(v && n == n2 && !memcmp(v, w2, n2));
	lg_mem_free(w2);
	lg_mem_free(want);
	lg_mem_free(g0); lg_mem_free(pn); lg_mem_free(pe); lg_mem_free(pp);

	/* a container inside an array is refused without poisoning the txn; malformed JSON is BAD_ARG */
	CHECK(!lg_graph_node_set_json(t, a, "bad", 3, "[1,{\"x\":1}]", 11) && LG_E_BAD_ARG == lg_graph_txn_last_error(t));
	CHECK(!lg_graph_set_json(t, "bad", 3, "{\"o\":[[1]]}", 11) && LG_E_BAD_ARG == lg_graph_txn_last_error(t));
	CHECK(!lg_graph_set_json(t, "bad", 3, "[1,", 3) && LG_E_BAD_ARG == lg_graph_txn_last_error(t));
	CHECK(0 == lg_graph_txn_error(t));
	CHECK(!lg_graph_node_get(t, a, "bad", 3, 0));
	lg_mem_free(a); lg_mem_free(b); lg_mem_free(e);
	CHECK(0 == lg_graph_txn_commit(t));
	lg_graph_close(g);

	/* raw setters store the bytes as given; the opt-out is per txn */
	g = t_open(NULL, path, 0, NULL);
	CHECK(g);
	t = t_begin(g, NULL, LG_GRAPH_TXN_NONCANONICAL);
	CHECK(t);
	uint8_t *raw;
	size_t rn;
	CHECK(0 == lg_value_encode(NULL, "[2,1,2]", 7, &raw, &rn));
	lg_prop_t *r = lg_graph_set(t, "raw", 3, raw, rn);
	CHECK(r);
	char *rv = lg_graph_string(t, r->val, &n);
	CHECK(rv && n == rn && !memcmp(rv, raw, rn));
	lg_mem_free(r); lg_mem_free(raw);
	lg_graph_txn_abort(t);
	lg_graph_close(g);
}

/* Deleting a record twice is refused (not found, txn not poisoned): no log id is consumed and the live counts do not drift. */
/* a string index entry whose string is gone is corruption, not "not found" */
static void dangling_string_index(const char *dir){
	char path[256];
	snprintf(path, sizeof path, "%s/ds.db", dir);
	lg_graph_t g = t_open(NULL, path, LG_OPEN_CREATE, NULL);
	CHECK(g);
	lg_graph_txn_t t = t_begin(g, NULL, 0);
	lg_strid_t sid;
	CHECK(t && 0 == lg_graph_string_resolve(t, &sid, "hello", 5) && sid);
	CHECK(0 == lg_graph_txn_commit(t));
	lg_graph_close(g);

	MDB_env *env; MDB_txn *mt; MDB_dbi dbi;
	CHECK(0 == mdb_env_create(&env));
	CHECK(0 == mdb_env_set_maxdbs(env, 32));
	CHECK(0 == mdb_env_open(env, path, RAW_MDB_FLAGS, 0660));
	CHECK(0 == mdb_txn_begin(env, NULL, 0, &mt));
	CHECK(0 == mdb_dbi_open(mt, "scalar", 0, &dbi));
	CHECK(0 == mdb_drop(mt, dbi, 0));
	CHECK(0 == mdb_txn_commit(mt));
	mdb_env_close(env);

	g = t_open(NULL, path, 0, NULL);
	CHECK(g);
	t = t_begin(g, NULL, 0);
	CHECK(t);
	lg_strid_t none = 0;
	CHECK(LG_E_CORRUPT == lg_graph_string_lookup(t, &none, "hello", 5) && !none);
	CHECK(LG_E_CORRUPT == lg_graph_string_resolve(t, &none, "hello", 5) && !none);
	lg_graph_txn_abort(t);
	lg_graph_close(g);
}

/* a log record cut short is corruption: the fields are never read past the record's end */
static void truncated_record(const char *dir){
	char path[256];
	snprintf(path, sizeof path, "%s/tr.db", dir);
	lg_graph_t g = t_open(NULL, path, LG_OPEN_CREATE, NULL);
	CHECK(g);
	lg_graph_txn_t t = t_begin(g, NULL, 0);
	CHECK(t);
	lg_node_t *a = t_node_resolve(t, "t", 1, "A", 1);
	CHECK(a);
	lg_prop_t *p = lg_graph_node_set(t, a, "k", 1, "\"v\"", 3);
	CHECK(p && a->id == 1 && p->id == 2);
	lg_mem_free(p);
	lg_mem_free(a);
	CHECK(0 == lg_graph_txn_commit(t));
	lg_graph_close(g);

	/* the node's record keeps only its type byte, the property's its type and next */
	MDB_env *env; MDB_txn *mt; MDB_dbi dbi;
	CHECK(0 == mdb_env_create(&env));
	CHECK(0 == mdb_env_set_maxdbs(env, 32));
	CHECK(0 == mdb_env_open(env, path, RAW_MDB_FLAGS, 0660));
	CHECK(0 == mdb_txn_begin(env, NULL, 0, &mt));
	CHECK(0 == mdb_dbi_open(mt, "log", 0, &dbi));
	for(uint8_t id = 1; id <= 2; id++){ /* log ids 1 and 2 are one-byte keys */
		MDB_val k = { 1, &id }, v;
		uint8_t keep[2];
		CHECK(0 == mdb_get(mt, dbi, &k, &v) && v.mv_size > id);
		memcpy(keep, v.mv_data, id);
		MDB_val cut = { id, keep };
		CHECK(0 == mdb_put(mt, dbi, &k, &cut, 0));
	}
	CHECK(0 == mdb_txn_commit(mt));
	mdb_env_close(env);

	g = t_open(NULL, path, LG_RDONLY, NULL);
	CHECK(g);
	for(lg_logid_t id = 1; id <= 2; id++){
		t = t_begin(g, NULL, DB_RDONLY);
		CHECK(t);
		CHECK(!lg_graph_entry(t, id) && LG_E_CORRUPT == lg_graph_txn_error(t));
		lg_graph_txn_abort(t);
	}
	/* found through the key index, the node's record is just as short */
	t = t_begin(g, NULL, DB_RDONLY);
	CHECK(t);
	CHECK(!t_node_resolve(t, "t", 1, "A", 1) && LG_E_CORRUPT == lg_graph_txn_error(t));
	lg_graph_txn_abort(t);
	lg_graph_close(g);
}

static void double_delete(const char *dir){
	char path[256];
	snprintf(path, sizeof path, "%s/dd.db", dir);
	lg_graph_t g = t_open(NULL, path, LG_OPEN_CREATE, NULL);
	CHECK(g);
	lg_graph_txn_t t = t_begin(g, NULL, 0);
	CHECK(t);
	lg_node_t *a = t_node_resolve(t, "t", 1, "A", 1), *b = t_node_resolve(t, "t", 1, "B", 1);
	CHECK(a && b && 2 == lg_graph_nodes_count(t, 0));
	CHECK(lg_graph_delete(t, (lg_entry_t *)a) && 1 == lg_graph_nodes_count(t, 0));
	lg_logid_t next = lg_graph_log_next_id(t);
	CHECK(!lg_graph_delete(t, (lg_entry_t *)a));
	CHECK(LG_E_NOT_FOUND == lg_graph_txn_last_error(t) && 0 == lg_graph_txn_error(t));
	CHECK(next == lg_graph_log_next_id(t) && 1 == lg_graph_nodes_count(t, 0));
	lg_mem_free(a); lg_mem_free(b);
	CHECK(0 == lg_graph_txn_commit(t));
	t = t_begin(g, NULL, 0);
	CHECK(t && 1 == lg_graph_nodes_count(t, 0));
	lg_graph_txn_abort(t);
	lg_graph_close(g);
}

/* The public entry points that refuse misuse (the txn is not poisoned unless said), and the lookups no other test reaches. */
static void api_edges(const char *dir){
	char path[256];
	snprintf(path, sizeof path, "%s/api.db", dir);
	lg_graph_t g = t_open(NULL, path, LG_OPEN_CREATE, NULL);
	CHECK(g);
	lg_graph_txn_t t = t_begin(g, NULL, 0);
	CHECK(t);
	lg_node_t *a = t_node_resolve(t, "t", 1, "A", 1), *b = t_node_resolve(t, "t", 1, "B", 1);
	lg_edge_t *e = t_edge_resolve(t, a, b, "e", 1, "x", 1);
	CHECK(a && b && e);
	lg_prop_t *pa = lg_graph_node_set(t, a, "k", 1, "\"v\"", 3);
	lg_prop_t *pq = lg_graph_edge_set(t, e, "q", 1, "\"w\"", 3);
	CHECK(pa && pq);

	/* a record of the wrong kind is not found by id; an edge's property reads back by key, by id and by scan */
	lg_prop_t *byid = lg_graph_prop(t, pq->id), *got = lg_graph_edge_get(t, e, "q", 1, 0);
	CHECK(byid && byid->id == pq->id && got && got->id == pq->id);
	lg_mem_free(byid); lg_mem_free(got);
	CHECK(!lg_graph_prop(t, a->id) && !lg_graph_node(t, pa->id) && !lg_graph_edge(t, a->id));
	CHECK(0 == lg_graph_txn_error(t));
	lg_graph_iter_t it = lg_graph_edge_props(t, e, 0);
	CHECK(it);
	lg_entry_t *en = lg_graph_iter_next(it);
	CHECK(en && en->id == pq->id && !lg_graph_iter_next(it));
	lg_mem_free(en);
	lg_graph_iter_close(it);

	/* strings: resolve interns, lookup only finds; NULL data is an empty string only with length 0 */
	lg_strid_t sid = 0, sid2 = 0, none = 0;
	CHECK(LG_E_NOT_FOUND == lg_graph_string_lookup(t, &none, "hello", 5) && !none);
	CHECK(0 == lg_graph_string_resolve(t, &sid, "hello", 5) && sid);
	CHECK(0 == lg_graph_string_lookup(t, &sid2, "hello", 5) && sid2 == sid);
	size_t n;
	char *str = lg_graph_string(t, sid, &n);
	CHECK(str && n == 5 && !memcmp(str, "hello", 5));
	CHECK(LG_E_BAD_ARG == lg_graph_string_resolve(t, &none, NULL, 3));
	CHECK(0 == lg_graph_txn_error(t));
	CHECK(!lg_graph_string(t, 0, &n) && n == 0 && LG_E_BAD_ARG == lg_graph_txn_last_error(t));

	/* edges need both ends; a system property needs a system key; roles and positions refuse what cannot be valid */
	CHECK(!t_edge_resolve(t, NULL, b, "t", 1, "y", 1) && LG_E_BAD_ARG == lg_graph_txn_last_error(t));
	CHECK(!t_edge_resolve(t, a, NULL, "t", 1, "y", 1) && LG_E_BAD_ARG == lg_graph_txn_last_error(t));
	CHECK(!lg_graph_sys_entity_set(t, (lg_entry_t *)a, "plain", 5, "1", 1) && LG_E_RESERVED_KEY == lg_graph_txn_last_error(t));
	CHECK(LG_E_TOO_LARGE == lg_graph_roles_set(t, "{}", (size_t)1 << 20));
	CHECK(LG_E_TOO_LARGE == lg_graph_roles_revoke(t, "{}", (size_t)1 << 20));
	CHECK(LG_E_BAD_ARG == lg_graph_txn_restore_stamp(t, 1));
	CHECK(LG_E_BAD_ARG == lg_graph_txn_restore_times(t, 5, 4));
	CHECK(LG_E_BAD_ARG == lg_graph_txn_restore_boundary(t, (lg_txnid_t)INT64_MAX + 1));
	CHECK(!lg_graph_nodes_prefix(t, NULL, 0, 0) && LG_E_BAD_ARG == lg_graph_txn_last_error(t));
	lg_splice_t sp;
	CHECK(LG_E_NOT_FOUND == lg_graph_prop_splice(t, lg_graph_log_next_id(t) + 1000, &sp));
	CHECK(LG_E_BAD_ARG == lg_graph_prop_splice(t, pa->id, &sp)); /* a whole-value record, not a splice */
	CHECK(0 == lg_graph_txn_error(t));

	/* more key values than the stack holds: the same answer, from the heap; any other direction means both */
	uint8_t *doc;
	size_t dn;
	CHECK(0 == lg_value_encode(NULL, "\"x\"", 3, &doc, &dn));
	lg_keyval_t kv[20];
	for(int i = 0; i < 20; i++)
		kv[i] = (lg_keyval_t){ doc, dn };
	it = lg_graph_node_edges_dir_keys(t, a, LG_GRAPH_DIR_OUT, kv, 20, 0);
	CHECK(0 == lg_graph_txn_error(t));
	if(it)
		lg_graph_iter_close(it);
	it = lg_graph_node_edges_dir(t, a, 99, 0);
	CHECK(it);
	lg_graph_iter_close(it);
	lg_mem_free(doc);

	/* an edge's property is unset by key, and may be set again */
	lg_graph_edge_unset(t, e, "q", 1);
	CHECK(!lg_graph_edge_get(t, e, "q", 1, 0) && 0 == lg_graph_txn_error(t));
	lg_mem_free(pq);
	pq = lg_graph_edge_set(t, e, "q", 1, "\"again\"", 7);
	CHECK(pq);
	CHECK(0 == lg_graph_txn_commit(t));

	/* a property added later does not move an entry's update id as of an earlier txn */
	t = t_begin(g, NULL, 0);
	CHECK(t);
	lg_prop_t *later = lg_graph_node_set(t, a, "later", 5, "\"x\"", 3);
	CHECK(later);
	lg_mem_free(later);
	CHECK(0 == lg_graph_txn_commit(t));

	/* a read-only txn refuses to create anything, and the update id of a property is the txn that wrote it */
	t = t_begin(g, NULL, DB_RDONLY);
	CHECK(t);
	CHECK(lg_graph_node_update_id(t, a, 0) == 2 && lg_graph_node_update_id(t, a, 2) == 1);
	CHECK(lg_graph_prop_update_id(t, pq, 0) == 1);
	CHECK(!t_node_resolve(t, "t", 1, "C", 1) && LG_E_BAD_ARG == lg_graph_txn_last_error(t));
	CHECK(LG_E_BAD_ARG == lg_graph_txn_split(t));
	CHECK(LG_E_BAD_ARG == lg_graph_txn_restore_times(t, 1, 2));
	lg_graph_txn_abort(t);

	/* a value length without a value is refused (raw setters skip the canonical check only in this mode) */
	t = t_begin(g, NULL, LG_GRAPH_TXN_NONCANONICAL);
	CHECK(t);
	CHECK(!lg_graph_node_set(t, a, "z", 1, NULL, 5) && LG_E_BAD_ARG == lg_graph_txn_last_error(t));
	lg_graph_txn_abort(t);

	lg_mem_free(a); lg_mem_free(b); lg_mem_free(e); lg_mem_free(pa); lg_mem_free(pq);
	lg_graph_close(g);
}

/* A nested txn starts with no failure of its own, whatever its parent last refused. */
static void child_last_error(const char *dir){
	char path[256];
	snprintf(path, sizeof path, "%s/child.db", dir);
	lg_graph_t g = t_open(NULL, path, LG_OPEN_CREATE, NULL);
	CHECK(g);
	lg_graph_txn_t t = t_begin(g, NULL, 0);
	CHECK(t && !lg_graph_set_json(t, "bad", 3, "[1,", 3) && LG_E_BAD_ARG == lg_graph_txn_last_error(t));
	lg_graph_txn_t c = t_begin(g, t, 0);
	CHECK(c && LG_OK == lg_graph_txn_last_error(c));
	lg_graph_txn_abort(c);
	CHECK(LG_E_BAD_ARG == lg_graph_txn_last_error(t));
	lg_graph_txn_abort(t);
	lg_graph_close(g);
}

int main(void){
	char dir[] = "/tmp/lg-smoke-XXXXXX";
	t_tmpdir(dir);
	char path[256];
	snprintf(path, sizeof path, "%s/g.db", dir);

	lg_graph_t g = t_open(NULL, path, LG_OPEN_CREATE, NULL);
	CHECK(g);
	lg_graph_txn_t txn = t_begin(g, NULL, 0);
	CHECK(txn);
	lg_node_t *a = t_node_resolve(txn, "t", 1, "A", 1);
	lg_node_t *b = t_node_resolve(txn, "t", 1, "B", 1);
	CHECK(a && b && a->id != b->id);
	lg_prop_t *sp = lg_graph_node_set(txn, a, "k", 1, "\"v\"", 3);
	CHECK(sp);
	lg_mem_free(sp); lg_mem_free(a); lg_mem_free(b);
	CHECK(lg_graph_txn_commit(txn) == 0);
	lg_graph_close(g);

	g = t_open(NULL, path, LG_RDONLY, NULL);
	CHECK(g);
	txn = t_begin(g, NULL, DB_RDONLY);
	CHECK(txn);
	lg_node_t *n = t_node_lookup(txn, "t", 1, "A", 1, 0);
	CHECK(n);
	lg_prop_t *p = lg_graph_node_get(txn, n, "k", 1, 0);
	CHECK(p);
	size_t len;
	char *v = lg_graph_string(txn, p->val, &len);
	CHECK(v && len == 3 && !memcmp(v, "\"v\"", 3));
	CHECK(!t_node_lookup(txn, "t", 1, "missing", 7, 0));
	lg_mem_free(p); lg_mem_free(n);
	lg_graph_txn_abort(txn);
	lg_graph_close(g);

	/* txn abort must release everything; run under `make sanitize` */
	g = t_open(NULL, path, 0, NULL);
	CHECK(g);
	txn = t_begin(g, NULL, 0);
	CHECK(txn);
	{
		lg_flow_cfg_t fc = { .query = "n(a)" };
		CHECK(0 == lg_flow_set(txn, "it", &fc));
	}
	lg_graph_txn_abort(txn);
	lg_graph_close(g);

	/* every string hashing to one value must still intern to distinct ids and look up correctly */
	{
		char cpath[256];
		snprintf(cpath, sizeof cpath, "%s/c.db", dir);
		lg_logid_t ids[20];
		for(int pass = 0; pass < 2; pass++){
			g = t_open(NULL, cpath, LG_OPEN_CREATE, NULL);
			CHECK(g);
			lg_graph_set_hash_for_test(g, const_hash);
			txn = t_begin(g, NULL, 0);
			CHECK(txn);
			for(int k = 0; k < 20; k++){
				char v[8];
				int vl = snprintf(v, sizeof v, "val%d", k);
				lg_node_t *cn = pass ? t_node_lookup(txn, "t", 1, v, vl, 0) : t_node_resolve(txn, "t", 1, v, vl);
				CHECK(cn);
				if(pass){
					CHECK(cn->id == ids[k]);
				}else{
					ids[k] = cn->id;
					for(int j = 0; j < k; j++) CHECK(ids[j] != cn->id);
				}
				lg_mem_free(cn);
			}
			CHECK(0 == lg_graph_txn_commit(txn));
			lg_graph_close(g);
		}
	}

	/* snapshot (plain and compact) opens as an independent graph with the same data */
	for(int compact = 0; compact < 2; compact++){
		char spath[256];
		snprintf(spath, sizeof spath, "%s/snap%d.db", dir, compact);
		g = t_open(NULL, path, LG_RDONLY, NULL);
		CHECK(g);
		int sfd = open(spath, O_WRONLY | O_CREAT | O_TRUNC, 0660);
		CHECK(sfd >= 0);
		CHECK(0 == lg_graph_snapshot_to_fd(g, sfd, compact));
		CHECK(0 == close(sfd));
		lg_graph_close(g);
		g = t_open(NULL, spath, LG_RDONLY, NULL);
		CHECK(g);
		txn = t_begin(g, NULL, DB_RDONLY);
		CHECK(txn);
		n = t_node_lookup(txn, "t", 1, "A", 1, 0);
		CHECK(n);
		lg_mem_free(n);
		lg_graph_txn_abort(txn);
		lg_graph_close(g);
	}

	/* reserved '$' keys are refused on every set, allowed on reads, and do not poison the txn */
	g = t_open(NULL, path, 0, NULL);
	CHECK(g);
	txn = t_begin(g, NULL, 0);
	CHECK(txn);
	lg_node_t *rn = t_node_resolve(txn, "t", 1, "R", 1);
	CHECK(rn);
	CHECK(!lg_graph_node_set(txn, rn, "$type", 5, "1", 1) && LG_E_RESERVED_KEY == lg_graph_txn_last_error(txn));
	CHECK(!lg_graph_set(txn, "$x", 2, "1", 1) && LG_E_RESERVED_KEY == lg_graph_txn_last_error(txn));
	CHECK(!lg_graph_node_get(txn, rn, "$type", 5, 0));
	CHECK(0 == lg_graph_txn_error(txn));
	lg_graph_node_unset(txn, rn, "$type", 5);
	CHECK(LG_E_RESERVED_KEY == lg_graph_txn_last_error(txn) && 0 == lg_graph_txn_error(txn));
	lg_graph_unset(txn, "$x", 2);
	CHECK(LG_E_RESERVED_KEY == lg_graph_txn_last_error(txn) && 0 == lg_graph_txn_error(txn));
	lg_prop_t *okp = lg_graph_node_set(txn, rn, "a$", 2, "1", 1);
	CHECK(okp);
	lg_mem_free(okp); lg_mem_free(rn);
	CHECK(0 == lg_graph_txn_commit(txn));
	lg_graph_close(g);

	/* job timestamps: created at open, modified moves forward only, restore keeps both */
	{
		char tpath[256];
		snprintf(tpath, sizeof tpath, "%s/t.db", dir);
		int64_t now = 1000000, c, m;
		lg_t *lg = lg_new();
		CHECK(lg);
		lg_set_clock(lg, fake_clock, &now);
		g = t_open(lg, tpath, LG_OPEN_CREATE, NULL);
		CHECK(g);
		CHECK(0 == lg_graph_times(g, &c, &m) && c == 1000000 && m == 1000000);

		now = 2000000; /* write commit bumps modified, not created */
		txn = t_begin(g, NULL, 0);
		CHECK(txn);
		lg_node_t *tn = t_node_resolve(txn, "t", 1, "A", 1);
		CHECK(tn); lg_mem_free(tn);
		CHECK(0 == lg_graph_txn_commit(txn));
		CHECK(0 == lg_graph_times(g, &c, &m) && c == 1000000 && m == 2000000);

		now = 500000; /* clock steps backwards: modified is clamped */
		txn = t_begin(g, NULL, 0);
		CHECK(txn);
		tn = t_node_resolve(txn, "t", 1, "B", 1);
		CHECK(tn); lg_mem_free(tn);
		CHECK(0 == lg_graph_txn_commit(txn));
		CHECK(0 == lg_graph_times(g, &c, &m) && c == 1000000 && m == 2000000);

		now = 3000000; /* flow-only commit counts as a modification */
		txn = t_begin(g, NULL, 0);
		CHECK(txn);
		lg_flow_cfg_t tfc = { .query = "n(a)" };
		CHECK(0 == lg_flow_set(txn, "d", &tfc));
		CHECK(0 == lg_graph_txn_commit(txn));
		CHECK(0 == lg_graph_times(g, &c, &m) && m == 3000000);

		now = 4000000; /* read-only / untouched txn leaves it alone */
		txn = t_begin(g, NULL, 0);
		CHECK(txn);
		CHECK(0 == lg_graph_txn_commit(txn));
		CHECK(0 == lg_graph_times(g, &c, &m) && m == 3000000);

		lg_graph_close(g);
		g = t_open(lg, tpath, LG_RDONLY, NULL);
		CHECK(g);
		CHECK(0 == lg_graph_times(g, &c, &m) && c == 1000000 && m == 3000000);
		lg_graph_close(g);
		lg_free(lg);
	}

	/* format stamp: tampered or missing version is refused on open, in both modes */
	for(int variant = 0; variant < 2; variant++){
		MDB_env *env; MDB_txn *mt; MDB_dbi dbi;
		CHECK(0 == mdb_env_create(&env));
		CHECK(0 == mdb_env_set_maxdbs(env, 32));
		CHECK(0 == mdb_env_open(env, path, RAW_MDB_FLAGS, 0660));
		CHECK(0 == mdb_txn_begin(env, NULL, 0, &mt));
		CHECK(0 == mdb_dbi_open(mt, "meta", 0, &dbi));
		MDB_val k = { 7, "version" }, nv = { 4, "\0\0\0\x63" };
		if(variant == 0) CHECK(0 == mdb_put(mt, dbi, &k, &nv, 0));
		else CHECK(0 == mdb_del(mt, dbi, &k, NULL));
		CHECK(0 == mdb_txn_commit(mt));
		mdb_env_close(env);
		CHECK(LG_E_VERSION == t_open_err(NULL, path, 0, NULL));
		CHECK(LG_E_VERSION == t_open_err(NULL, path, LG_RDONLY, NULL));
	}

	open_flags(dir);
	edges_by_type(dir);
	canonical_setters(dir);
	double_delete(dir);
	dangling_string_index(dir);
	truncated_record(dir);
	api_edges(dir);
	child_last_error(dir);
	db_init_bad_name(dir);

	t_rmtree(dir);
	puts("ok");
	return 0;
}
