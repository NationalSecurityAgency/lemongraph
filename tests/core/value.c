/* Property-value serializer: JSON <-> jsb, validation, and the JSON-facing graph setters. */
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "jsb.h"
#include "idhelp.h"
#include "graph_int.h"
#include "lg.h"
#include "value.h"

#include "opnhelp.h"
#include "check.h"
#include "tmphelp.h"

static void roundtrip(const char *in, const char *want){
	uint8_t *b; size_t bn; char *j; size_t jn;
	CHECK(0 == lg_value_encode(NULL, in, strlen(in), &b, &bn));
	CHECK(0 == lg_value_decode(NULL, b, bn, &j, &jn));
	CHECK(jn == strlen(want) && !memcmp(j, want, jn));
	lg_mem_free(b); lg_mem_free(j);
}

static void rejects(const char *in){
	uint8_t *b; size_t bn;
	CHECK(LG_E_BAD_ARG == lg_value_encode(NULL, in, strlen(in), &b, &bn));
}

int main(void){
	roundtrip("1", "1");
	roundtrip("1.0", "1.0");
	roundtrip(" 1e0 ", "1e0");
	roundtrip("\"a\\u00e9\\n\"", "\"a\xc3\xa9\\n\"");
	roundtrip("true", "true");
	roundtrip("null", "null");
	roundtrip("{\"a\":[1,2,{}],\"b\":\"x\"}", "{\"a\":[1,2,{}],\"b\":\"x\"}");
	{
		char big[3000];
		memset(big, 'x', sizeof big);
		big[0] = big[sizeof big - 1] = '"';
		uint8_t *b; size_t bn; char *j; size_t jn;
		CHECK(0 == lg_value_encode(NULL, big, sizeof big, &b, &bn));
		CHECK(0 == lg_value_decode(NULL, b, bn, &j, &jn) && jn == sizeof big);
		lg_mem_free(b); lg_mem_free(j);
	}
	const char *bad[] = { "", " ", "[1,2", "1 2", "nul", "{\"a\":1}x", "-", "01", "\"abc", "{\"a\"}", "1e", "+1", "\"", "\"\xc3", "[\"a", "{\"a\":\"b" };
	for(size_t i = 0; i < sizeof bad / sizeof *bad; i++) rejects(bad[i]);
	{
		char *j; size_t jn;
		CHECK(LG_E_BAD_ARG == lg_value_decode(NULL, "\xfa" "abc", 4, &j, &jn)); /* unterminated */
		CHECK(LG_E_BAD_ARG == lg_value_decode(NULL, "", 0, &j, &jn));
	}

	/* mutation fuzz both ways: never crash, and anything that decodes re-encodes and vice versa */
	{
		const char *seeds[] = { "1", "\"abc\"", "{\"a\":[1,2,{\"b\":null}],\"c\":true}", "[1.5e3,\"x\"]", "false" };
		const char alpha[] = "{}[]\",:0123456789.eE+-tfnul\\u \xc3\xa9";
		srand(7);
		for(long it = 0; it < 100000; it++){
			const char *sd = seeds[rand() % 5];
			uint8_t m[64];
			size_t n = strlen(sd);
			memcpy(m, sd, n);
			for(int k = 1 + rand() % 3; k--; ){
				size_t i = rand() % n;
				int op = rand() % 3;
				if(op == 0) m[i] = alpha[rand() % (sizeof alpha - 1)];
				else if(op == 1 && n > 1){ memmove(m + i, m + i + 1, n - i - 1); n--; }
				else if(n < 60){ memmove(m + i + 1, m + i, n - i); m[i] = alpha[rand() % (sizeof alpha - 1)]; n++; }
			}
			if(rand() % 3 == 0) n = rand() % (n + 1);
			uint8_t *b; size_t bn; char *j; size_t jn;
			if(0 == lg_value_encode(NULL, m, n, &b, &bn)){
				CHECK(0 == lg_value_decode(NULL, b, bn, &j, &jn));
				lg_mem_free(j);
				/* now damage the binary form */
				uint8_t d[64];
				memcpy(d, b, bn);
				d[rand() % bn] = rand() % 2 ? rand() : 0xf5 + rand() % 11;
				if(0 == lg_value_decode(NULL, d, bn, &j, &jn)){
					uint8_t *b2; size_t b2n;
					CHECK(0 == lg_value_encode(NULL, j, jn, &b2, &b2n));
					lg_mem_free(b2); lg_mem_free(j);
				}
				lg_mem_free(b);
			}
		}
	}

	/* graph setters: stored values are jsb, malformed JSON is non-sticky BAD_ARG */
	char path[] = "/tmp/lg-value-XXXXXX";
	t_tmpdir(path);
	char file[300];
	snprintf(file, sizeof file, "%s/g.db", path);
	lg_graph_t g = t_open(NULL, file, LG_OPEN_CREATE, NULL);
	CHECK(g);
	lg_graph_txn_t txn = t_begin(g, NULL, 0);
	CHECK(txn);
	lg_node_t *n = t_node_resolve(txn, "t", 1, "x", 1);
	CHECK(n);
	lg_prop_t *p = lg_graph_node_set_json(txn, n, "k", 1, "1.0", 3);
	CHECK(p);
	size_t jn;
	char *j = lg_graph_string_json(txn, p->val, &jn);
	CHECK(j && jn == 3 && !memcmp(j, "1.0", 3));
	lg_mem_free(j);
	{
		size_t bn;
		char *raw = lg_graph_string(txn, p->val, &bn);
		CHECK(raw && (uint8_t)raw[0] == JSB_NUM && bn == 5);
	}
	lg_mem_free(p);
	CHECK(!lg_graph_node_set_json(txn, n, "k", 1, "[1,", 3) && LG_E_BAD_ARG == lg_graph_txn_last_error(txn));
	CHECK(0 == lg_graph_txn_error(txn));
	p = lg_graph_set_json(txn, "g", 1, "{\"a\":1}", 7);
	CHECK(p);
	lg_mem_free(p);
	/* raw setter with non-jsb bytes: stored as-is, reading back as JSON reports CORRUPT */
	p = lg_graph_node_set(txn, n, "raw", 3, "zzz", 3);
	CHECK(p);
	CHECK(!lg_graph_string_json(txn, p->val, &jn) && LG_E_CORRUPT == lg_graph_txn_last_error(txn));
	lg_mem_free(p); lg_mem_free(n);
	lg_graph_txn_abort(txn);
	lg_graph_close(g);
	t_rmtree(path);
	puts("ok");
	return 0;
}
