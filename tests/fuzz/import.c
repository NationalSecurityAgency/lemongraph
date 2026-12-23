/* Fuzz an lg-export JSON document through the two-pass import. A failure may not change the graph, even when it is
 * discovered after valid early records. A success must leave readable nodes, edges and property values. */
#include "graph_int.h"
#include "import.h"
#include "interchange.h"

int LLVMFuzzerTestOneInput(const uint8_t *data, size_t n);

static void read_props(lg_t *lg, lg_graph_txn_t t, lg_graph_iter_t it){
	if(!it){
		if(lg_graph_txn_error(t))
			fuzz_fail(lg, "cannot list properties", lg_graph_txn_error(t));
		return;
	}
	lg_entry_t *e;
	while((e = lg_graph_iter_next(it))){
		lg_pv_t v;
		lg_err_t r = lg_graph_prop_value(t, (lg_prop_t *)e, &v);
		if(r || !v.p || !v.n)
			fuzz_fail(lg, "imported value cannot be read", r);
		lg_graph_pv_free(&v);
		lg_mem_free(e);
	}
	lg_graph_iter_close(it);
	if(lg_graph_txn_error(t))
		fuzz_fail(lg, "cannot finish listing properties", lg_graph_txn_error(t));
}

static void read_back(lg_t *lg, lg_graph_txn_t t, int edges){
	lg_graph_iter_t it = edges ? lg_graph_edges(t, 0) : lg_graph_nodes(t, 0);
	if(!it){
		if(lg_graph_txn_error(t))
			fuzz_fail(lg, "cannot list imported entities", lg_graph_txn_error(t));
		return;
	}
	lg_entry_t *e;
	while((e = lg_graph_iter_next(it))){
		if(!lg_graph_entry_update_id(t, e, 0))
			fuzz_fail(lg, "imported entity has no update", lg_graph_txn_error(t));
		read_props(lg, t, edges ? lg_graph_edge_props(t, (lg_edge_t *)e, 0)
		                        : lg_graph_node_props(t, (lg_node_t *)e, 0));
		lg_mem_free(e);
	}
	lg_graph_iter_close(it);
	if(lg_graph_txn_error(t))
		fuzz_fail(lg, "cannot finish listing entities", lg_graph_txn_error(t));
}

int LLVMFuzzerTestOneInput(const uint8_t *data, size_t n){
	json_body_t body;
	if(!fuzz_body(data, n, &body))
		return 0;
	char dir[4096], path[4200];
	fuzz_dir(dir, sizeof dir, "import");
	snprintf(path, sizeof path, "%s/g.db", dir);
	lg_t *lg = lg_new();
	if(!lg)
		fuzz_fail(NULL, "cannot create context", LG_E_NOMEM);
	lg_graph_t g = NULL;
	lg_graph_opts_t opts = { .sync = LG_SYNC_NONE };
	lg_err_t r = lg_graph_open(lg, path, LG_OPEN_CREATE, &opts, &g);
	if(r)
		fuzz_fail(lg, "cannot create graph", r);
	lg_graph_txn_t t = NULL;
	if((r = lg_graph_txn_begin(g, NULL, LG_RDONLY, &t)))
		fuzz_fail(lg, "cannot begin before import", r);
	lg_logid_t before = lg_graph_log_next_id(t);
	lg_txnid_t txn_before = lg_graph_txn_next_id(t);
	lg_graph_txn_abort(t);
	lg_import_opts_t io = { .chunk = 128 }; /* short documents exercise transaction splits */
	uint64_t nodes = UINT64_MAX, edges = UINT64_MAX;
	lg_err_t result = lg_import(g, body.data, body.len, &io, &nodes, &edges);
	if(getenv("LG_FUZZ_VERBOSE")){
		const char *msg = "";
		if(result)
			lg_last_error(lg, &msg);
		fprintf(stderr, "import %s nodes=%llu edges=%llu: %s\n", lg_err_name(result), (unsigned long long)nodes, (unsigned long long)edges, msg);
	}
	if(result && result != LG_E_BAD_ARG && result != LG_E_RESERVED_KEY && result != LG_E_SCHEMA && result != LG_E_VERSION && result != LG_E_LIMIT && result != LG_E_TOO_LARGE)
		fuzz_fail(lg, "unexpected refusal", result);
	if((result && (nodes || edges)) || nodes > body.len || edges > body.len)
		fuzz_fail(lg, "bad import counts", result);
	if((r = lg_graph_txn_begin(g, NULL, LG_RDONLY, &t)))
		fuzz_fail(lg, "cannot read after import", r);
	if(result &&
	   (lg_graph_log_next_id(t) != before || lg_graph_txn_next_id(t) != txn_before))
		fuzz_fail(lg, "rejected import changed the graph", LG_E_INTERNAL);
	read_back(lg, t, 0);
	read_back(lg, t, 1);
	lg_graph_txn_abort(t);
	lg_graph_close(g);
	lg_free(lg);
	t_rmtree(dir);
	json_body_free(&body);
	return 0;
}
