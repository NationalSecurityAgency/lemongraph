/* The detail table (core/detail.h): a value is stored once however often it is given, short and incompressible values
 * stay plain and long compressible ones are deflated, every value comes back as it went in (across a commit and a reopen),
 * and a row that is not one of ours is refused as corrupt. */
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "check.h"
#include "detail.h"
#include "flow_int.h"
#include "graph_int.h"
#include "jsb.h"
#include "lg.h"
#include "opnhelp.h"
#include "tmphelp.h"
#include "value.h"
#include "vint.h"

/* the jsb value of json, without its document end (malloc'd) */
static uint8_t *enc(const char *json, size_t *n){
	uint8_t *b, *c;
	CHECK(0 == lg_value_encode(NULL, json, strlen(json), &b, n));
	CHECK(*n > 1 && b[*n - 1] == JSB_DOC_END);
	--*n;
	CHECK((c = malloc(*n)));
	memcpy(c, b, *n);
	lg_mem_free(b);
	return c;
}

/* n bytes that do not compress; the store takes a value as trusted jsb and does not read it */
static uint8_t *noise(size_t n){
	uint8_t *p = malloc(n);
	CHECK(p);
	unsigned x = 777;
	for(size_t i = 0; i < n; i++){
		x = x * 1103515245 + 12345;
		p[i] = (uint8_t)(x >> 16);
	}
	return p;
}

/* a row: the encoding byte, a varint, then n bytes of p */
static size_t mkrow(uint8_t *row, uint8_t enc_, uint64_t len, const uint8_t *p, size_t n){
	row[0] = enc_;
	size_t k = 1 + vint_put(row + 1, len);
	memcpy(row + k, p, n);
	return k + n;
}

static void same(lg_graph_txn_t t, uint64_t id, const uint8_t *v, size_t n){
	uint8_t *got;
	size_t gn;
	CHECK(0 == lg_detail_load(t, id, 0, &got, &gn) && gn == n && !memcmp(got, v, n));
	free(got);
	CHECK(0 == lg_detail_load(t, id, 1, &got, &gn) && gn == n + 1 && !memcmp(got, v, n) && got[n] == JSB_DOC_END);
	free(got);
}

enum { SHORT, LONG, NOISY, MAXED, NV };

int main(void){
	char dir[] = "/tmp/lg-detail-XXXXXX", path[256];
	t_tmpdir(dir);
	snprintf(path, sizeof path, "%s/d.db", dir);
	lg_t *lg = lg_new();
	lg_graph_opts_t o = { 0 };
	lg_graph_t g = t_open(lg, path, LG_OPEN_CREATE, &o);
	CHECK(g);

	uint8_t *v[NV];
	size_t vn[NV];
	v[SHORT] = enc("{\"why\":\"timeout\",\"n\":3}", &vn[SHORT]);
	char *trace = malloc(4003);
	CHECK(trace);
	trace[0] = '"';
	for(size_t i = 1; i <= 4000; i++)
		trace[i] = "trace line "[i % 11];
	memcpy(trace + 4001, "\"", 2);
	v[LONG] = enc(trace, &vn[LONG]);
	free(trace);
	v[NOISY] = noise(vn[NOISY] = 1000);
	v[MAXED] = noise(vn[MAXED] = LG_TASK_DETAILS_MAX); /* the largest value taken */

	uint64_t id[NV], again;
	lg_graph_txn_t t = t_begin_write(g);
	for(int i = 0; i < NV; i++){
		CHECK(0 == lg_detail_store(t, v[i], vn[i], &id[i]) && id[i]);
		for(int j = 0; j < i; j++)
			CHECK(id[i] != id[j]);
	}
	/* the same value again, in the same txn: the same id */
	for(int i = 0; i < NV; i++)
		CHECK(0 == lg_detail_store(t, v[i], vn[i], &again) && again == id[i]);
	/* how each is kept: the encoding byte, and the deflated one much smaller */
	size_t rn;
	const uint8_t *row = lg_graph_detail_get(t, id[SHORT], &rn);
	CHECK(row && row[0] == 0 && rn == vn[SHORT] + 1);
	row = lg_graph_detail_get(t, id[LONG], &rn);
	CHECK(row && row[0] == 1 && rn * 10 < vn[LONG]);
	row = lg_graph_detail_get(t, id[NOISY], &rn);
	CHECK(row && row[0] == 0 && rn == vn[NOISY] + 1);
	for(int i = 0; i < NV; i++)
		same(t, id[i], v[i], vn[i]);
	/* refused: nothing, too much, a read txn */
	CHECK(LG_E_BAD_ARG == lg_detail_store(t, v[SHORT], 0, &again));
	CHECK(LG_E_BAD_ARG == lg_detail_store(t, v[MAXED], LG_TASK_DETAILS_MAX + 1, &again));
	CHECK(0 == lg_graph_txn_commit(t));

	lg_graph_close(g);
	CHECK((g = t_open(lg, path, 0, &o)));
	t = t_begin(g, NULL, DB_RDONLY);
	CHECK(t);
	for(int i = 0; i < NV; i++)
		same(t, id[i], v[i], vn[i]);
	CHECK(0 != lg_detail_store(t, v[SHORT], vn[SHORT], &again));
	lg_graph_txn_abort(t);

	/* after a reopen, a known value still finds its id and a new one takes the next */
	t = t_begin_write(g);
	CHECK(0 == lg_detail_store(t, v[LONG], vn[LONG], &again) && again == id[LONG]);
	uint8_t *nv;
	size_t nn;
	nv = enc("[1,2,3]", &nn);
	CHECK(0 == lg_detail_store(t, nv, nn, &again) && again == id[NV - 1] + 1);
	free(nv);

	/* rows that are not ours: an unknown encoding, a plain row with no value, a deflated row whose length is wrong (too
	 * long, too short, nothing, past the limit), whose stream is cut short or is not deflate; and no row */
	row = lg_graph_detail_get(t, id[LONG], &rn);
	CHECK(row && row[0] == 1);
	const uint8_t *z = row + 1;
	uint64_t zl;
	CHECK(vint_get(&z, row + rn, &zl) && zl == vn[LONG]);
	const size_t zn = (size_t)(row + rn - z);
	uint8_t *zs = malloc(zn), bad[256];
	CHECK(zs && zn + 1 + VINT_MAX <= sizeof bad);
	memcpy(zs, z, zn);
	size_t bn[9];
	uint8_t rows[9][256];
	bn[0] = mkrow(rows[0], 7, zl, zs, zn);
	rows[1][0] = 0, bn[1] = 1;
	bn[2] = mkrow(rows[2], 1, zl + 1, zs, zn);
	bn[3] = mkrow(rows[3], 1, zl - 1, zs, zn);
	bn[4] = mkrow(rows[4], 1, 0, zs, zn);
	bn[5] = mkrow(rows[5], 1, LG_TASK_DETAILS_MAX + 1, zs, zn);
	bn[6] = mkrow(rows[6], 1, zl, zs, zn - 3);
	memset(bad, 0xff, zn);
	bn[7] = mkrow(rows[7], 1, zl, bad, zn);
	bn[8] = mkrow(rows[8], 1, zl, zs, zn); /* sound, as a control */
	for(size_t i = 0; i < 9; i++){
		uint64_t bid;
		CHECK(0 == lg_graph_detail_put(t, rows[i], bn[i], &bid));
		uint8_t *got = NULL;
		size_t gn = 9;
		const lg_err_t e = lg_detail_load(t, bid, 0, &got, &gn);
		if(i == 8){
			CHECK(!e && gn == vn[LONG] && !memcmp(got, v[LONG], gn));
			free(got);
			continue;
		}
		if(e != LG_E_CORRUPT)
			fprintf(stderr, "row %zu: %s\n", i, lg_err_name(e));
		CHECK(e == LG_E_CORRUPT && !got && !gn);
	}
	free(zs);
	uint8_t *got;
	size_t gn;
	CHECK(LG_E_CORRUPT == lg_detail_load(t, 1u << 30, 0, &got, &gn));
	lg_graph_txn_abort(t);

	lg_graph_close(g);
	for(int i = 0; i < NV; i++)
		free(v[i]);
	t_rmtree(dir);
	lg_free(lg);
	puts("ok");
	return 0;
}
