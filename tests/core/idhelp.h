/* Test-side identity helpers: the (type, value) pair of the default key schema, given as bytes. A pair that is already a
 * jsb string document is passed through; anything else is wrapped into one. A NULL pointer is a null field. */
#ifndef LG_TEST_IDHELP_H
#define LG_TEST_IDHELP_H

#include <errno.h>
#include <stdlib.h>
#include <string.h>

#include "jsb.h"
#include "lg.h"

/* wraps into buf (no allocation: the fault tests inject malloc failures) */
static inline lg_keyval_t t_idk(uint8_t *buf, size_t cap, const void *p, size_t n){
	const uint8_t *b = p;
	if(!p)
		return (lg_keyval_t){ NULL, 0 };
	if(n >= 2 && b[0] == JSB_STR && b[n - 1] == JSB_DOC_END)
		return (lg_keyval_t){ p, n };
	if(n + 2 > cap)
		abort();
	buf[0] = JSB_STR;
	memcpy(buf + 1, p, n);
	buf[n + 1] = JSB_DOC_END;
	return (lg_keyval_t){ buf, n + 2 };
}

/* the jsb string document of the NUL-terminated s, written into out (at least strlen(s) + 2 bytes); returns its length */
static inline size_t t_str_doc(char *out, const char *s){
	size_t n = strlen(s);
	out[0] = (char)JSB_STR;
	memcpy(out + 1, s, n);
	out[n + 1] = (char)JSB_DOC_END;
	return n + 2;
}

#define T_ID_CALL(call) do{ \
	uint8_t o0[1024], o1[1024]; \
	lg_keyval_t k[2] = { t_idk(o0, sizeof o0, tb, tn), t_idk(o1, sizeof o1, vb, vn) }; \
	r = call; \
}while(0)

static inline lg_node_t *t_node_resolve(lg_graph_txn_t t, const void *tb, size_t tn, const void *vb, size_t vn){
	lg_node_t *r;
	T_ID_CALL(lg_graph_node_resolve(t, k, 2));
	return r;
}

static inline lg_node_t *t_node_lookup(lg_graph_txn_t t, const void *tb, size_t tn, const void *vb, size_t vn, lg_txnid_t asof){
	lg_node_t *r;
	T_ID_CALL(lg_graph_node_lookup(t, k, 2, asof));
	return r;
}

static inline lg_edge_t *t_edge_resolve(lg_graph_txn_t t, lg_node_t *s, lg_node_t *d, const void *tb, size_t tn, const void *vb, size_t vn){
	lg_edge_t *r;
	T_ID_CALL(lg_graph_edge_resolve(t, s, d, k, 2));
	return r;
}

static inline lg_edge_t *t_edge_lookup(lg_graph_txn_t t, lg_node_t *s, lg_node_t *d, const void *tb, size_t tn, const void *vb, size_t vn, lg_txnid_t asof){
	lg_edge_t *r;
	T_ID_CALL(lg_graph_edge_lookup(t, s, d, k, 2, asof));
	return r;
}

#endif
