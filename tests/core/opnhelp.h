/* Test-side wrappers for the calls that return their handle through an out-parameter: NULL (after naming the error,
 * unless T_QUIET is defined) on failure, so a test keeps its CHECK(g) / CHECK(t). A test that expects a failure calls the
 * library directly (or t_open_err) and compares the lg_err_t. */
#ifndef LG_TEST_OPNHELP_H
#define LG_TEST_OPNHELP_H

#include <stdio.h>

#include "check.h"
#include "lg.h"

static inline lg_graph_t t_open(lg_t *lg, const char *path, unsigned flags, const lg_graph_opts_t *opts){
	lg_graph_t g = NULL;
	lg_err_t e = lg_graph_open(lg, path, flags, opts, &g);
#ifndef T_QUIET
	if(e)
		fprintf(stderr, "lg_graph_open(%s): %s\n", path, lg_err_name(e));
#endif
	return e ? NULL : g;
}

static inline lg_graph_txn_t t_begin(lg_graph_t g, lg_graph_txn_t parent, unsigned flags){
	lg_graph_txn_t t = NULL;
	lg_err_t e = lg_graph_txn_begin(g, parent, flags, &t);
#ifndef T_QUIET
	if(e)
		fprintf(stderr, "lg_graph_txn_begin: %s\n", lg_err_name(e));
#endif
	return e ? NULL : t;
}

/* a top-level write txn that must begin */
static inline lg_graph_txn_t t_begin_write(lg_graph_t g){
	lg_graph_txn_t t = t_begin(g, NULL, 0);
	CHECK(t);
	return t;
}

/* the error of an open that is expected to fail (and must leave *out NULL); a successful open is closed and gives LG_OK */
static inline lg_err_t t_open_err(lg_t *lg, const char *path, unsigned flags, const lg_graph_opts_t *opts){
	lg_graph_t g = NULL;
	lg_err_t e = lg_graph_open(lg, path, flags, opts, &g);
	if(!e)
		lg_graph_close(g);
	else if(g)
		return LG_E_INTERNAL;
	return e;
}

#endif
