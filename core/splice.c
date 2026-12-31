#include <string.h>

#include "jwalk.h"
#include "splice.h"
#include "valcmp.h"
#include "vint.h"

/* ---------------------------------------------------------------- the encoding */

int lg_splice_next(const uint8_t **p, const uint8_t *end, lg_splice_region_t *r){
	if(*p == end)
		return 0;
	uint64_t plen;
	if(!vint_get(p, end, &r->gap) || !vint_get(p, end, &r->len) || !vint_get(p, end, &plen) || plen > (uint64_t)(end - *p))
		return -1;
	r->plen = (size_t)plen;
	r->pay = *p;
	*p += r->plen;
	return 1;
}

int lg_splice_check(const uint8_t *regs, size_t rn, size_t pn, size_t *vn, size_t *pay, size_t *count){
	const uint8_t *p = regs, *end = regs + rn;
	lg_splice_region_t r;
	size_t pos = 0, n = 0, bytes = 0, k = 0;
	int m;
	if(!pn)
		return -1;
	while((m = lg_splice_next(&p, end, &r)) > 0){
		// in order and apart, each changing something, and short of the last byte: pos + gap + len <= pn - 1
		if((k && !r.gap) || (!r.len && !r.plen) || r.gap > pn - 1 - pos || r.len > pn - 1 - pos - r.gap)
			return -1;
		pos += r.gap + r.len;
		n += r.gap + r.plen;
		bytes += r.plen;
		k++;
	}
	if(m < 0 || !k)
		return -1;
	if(vn)
		*vn = n + (pn - pos);
	if(pay)
		*pay = bytes;
	if(count)
		*count = k;
	return 0;
}

void lg_splice_apply(const uint8_t *regs, size_t rn, const uint8_t *p, size_t pn, uint8_t *out){
	const uint8_t *q = regs, *end = regs + rn;
	lg_splice_region_t r;
	size_t pos = 0;
	while(lg_splice_next(&q, end, &r) > 0){
		memcpy(out, p + pos, r.gap);
		out += r.gap;
		if(r.plen)
			memcpy(out, r.pay, r.plen);
		out += r.plen;
		pos += r.gap + r.len;
	}
	memcpy(out, p + pos, pn - pos);
}

size_t lg_splice_put_head(uint8_t *out, uint64_t gap, uint64_t len, uint64_t plen){
	size_t n = vint_put(out, gap);
	n += vint_put(out + n, len);
	return n + vint_put(out + n, plen);
}

size_t lg_splice_size(const lg_splice_edit_t *e, size_t n){
	size_t s = 0, end = 0;
	for(size_t k = 0; k < n; end = e[k].off + e[k].len, k++)
		s += vint_len(e[k].off - end) + vint_len(e[k].len) + vint_len(e[k].plen) + e[k].plen;
	return s;
}

size_t lg_splice_put(uint8_t *out, const lg_splice_edit_t *e, size_t n, const uint8_t *b){
	size_t s = 0, end = 0;
	for(size_t k = 0; k < n; end = e[k].off + e[k].len, k++){
		s += lg_splice_put_head(out + s, e[k].off - end, e[k].len, e[k].plen);
		if(e[k].plen)
			memcpy(out + s, b + e[k].boff, e[k].plen);
		s += e[k].plen;
	}
	return s;
}

/* ---------------------------------------------------------------- finding the edits */

// Edits closer together than this become one: a region's header costs about as much as the bytes between.
#define MERGE_GAP 8
// The deepest container the walk descends into; below it a changed value is replaced whole.
#define MAX_DEPTH 64

typedef struct {
	const uint8_t *a0, *b0; // the values' starts: edits are offsets from them
	lg_splice_edit_t *e;
	size_t max, n;
	size_t budget;          // bytes left to scan looking for a key; spent: the walk gives up
	int fail;               // more edits than max, malformed input or the budget spent
} walk_t;

// a's [a, a + an) becomes b's [b, b + bn). Everything since the previous edit matched, byte for byte and at the same
// length in both, so an edit close to the one before extends it over the bytes between.
static void edit(walk_t *w, const uint8_t *a, size_t an, const uint8_t *b, size_t bn){
	if(w->fail || (!an && !bn))
		return;
	const size_t off = (size_t)(a - w->a0), boff = (size_t)(b - w->b0);
	if(w->n){
		lg_splice_edit_t *l = &w->e[w->n - 1];
		if(off - (l->off + l->len) <= MERGE_GAP){
			l->len = off + an - l->off;
			l->plen = boff + bn - l->boff;
			return;
		}
	}
	if(w->n == w->max){
		w->fail = 1;
		return;
	}
	w->e[w->n++] = (lg_splice_edit_t){ off, an, boff, bn };
}

static void diff_value(walk_t *w, const uint8_t *a, size_t an, const uint8_t *b, size_t bn, unsigned depth);

// the next element of an array walker: 1, 0 at the end, and the walk fails on malformed input
static int next_el(walk_t *w, lg_jw_t *j, const uint8_t **v, size_t *n){
	if(j->p >= j->end)
		return 0;
	if(lg_jw_value(j, v, n))
		return 1;
	w->fail = 1;
	return 0;
}

// two sorted sets, merged in step: what only a has is deleted, what only b has inserted
static void diff_array(walk_t *w, lg_jw_t ja, lg_jw_t jb, unsigned depth){
	const uint8_t *x = NULL, *y = NULL;
	size_t xn = 0, yn = 0;
	int hx = next_el(w, &ja, &x, &xn), hy = next_el(w, &jb, &y, &yn);
	while(hx && hy && !w->fail){
		int c = xn == yn && !memcmp(x, y, xn) ? 0 : lg_value_cmp(x, xn + 1, y, yn + 1); // scalars: their terminators follow
		if(c < 0){
			edit(w, x, xn, y, 0);
			hx = next_el(w, &ja, &x, &xn);
		}else if(c > 0){
			edit(w, x, 0, y, yn);
			hy = next_el(w, &jb, &y, &yn);
		}else{
			diff_value(w, x, xn, y, yn, depth + 1);
			hx = next_el(w, &ja, &x, &xn);
			hy = next_el(w, &jb, &y, &yn);
		}
	}
	for(; hx && !w->fail; hx = next_el(w, &ja, &x, &xn))
		edit(w, x, xn, jb.p, 0);
	for(; hy && !w->fail; hy = next_el(w, &jb, &y, &yn))
		edit(w, ja.p, 0, y, yn);
}

typedef struct { const uint8_t *p, *k, *v; size_t n, kn, vn; } member_t;

static int next_member(walk_t *w, lg_jw_t *j, member_t *m){
	if(j->p >= j->end)
		return 0;
	m->p = j->p;
	if(lg_jw_member(j, &m->k, &m->kn, &m->v, &m->vn) > 0){
		m->n = (size_t)(j->p - m->p);
		return 1;
	}
	w->fail = 1;
	return 0;
}

// whether a member named k lies in [p, end); spends the scan budget
static int has_key(walk_t *w, const uint8_t *p, const uint8_t *end, const uint8_t *k, size_t kn){
	const size_t span = (size_t)(end - p);
	if(span > w->budget){
		w->fail = 1;
		return 1;
	}
	w->budget -= span;
	lg_jw_t j = { p, end, NULL };
	member_t m;
	while(next_member(w, &j, &m))
		if(m.kn == kn && !memcmp(m.k, k, kn))
			return 1;
	return 0;
}

// two objects member by member in their order (a write keeps the order and adds keys at the end): a member both have is
// compared, one that only a has deleted, one that only b has inserted; members that both have, out of step, are replaced
static void diff_object(walk_t *w, lg_jw_t ja, lg_jw_t jb, unsigned depth){
	member_t x, y;
	int hx = next_member(w, &ja, &x), hy = next_member(w, &jb, &y);
	while(hx && hy && !w->fail){
		if(x.kn == y.kn && !memcmp(x.k, y.k, x.kn)){
			diff_value(w, x.v, x.vn, y.v, y.vn, depth + 1);
			hx = next_member(w, &ja, &x);
			hy = next_member(w, &jb, &y);
		}else if(!has_key(w, y.p, jb.end, x.k, x.kn)){
			edit(w, x.p, x.n, y.p, 0);
			hx = next_member(w, &ja, &x);
		}else if(!has_key(w, x.p, ja.end, y.k, y.kn)){
			edit(w, x.p, 0, y.p, y.n);
			hy = next_member(w, &jb, &y);
		}else{
			edit(w, x.p, x.n, y.p, y.n);
			hx = next_member(w, &ja, &x);
			hy = next_member(w, &jb, &y);
		}
	}
	for(; hx && !w->fail; hx = next_member(w, &ja, &x))
		edit(w, x.p, x.n, jb.p, 0);
	for(; hy && !w->fail; hy = next_member(w, &jb, &y))
		edit(w, ja.p, 0, y.p, y.n);
}

static int is_container(const uint8_t *v, size_t n){
	return n >= 2 && ((v[0] == JSB_ARR && v[n - 1] == JSB_ARR_END) || (v[0] == JSB_OBJ && v[n - 1] == JSB_OBJ_END));
}

static void diff_value(walk_t *w, const uint8_t *a, size_t an, const uint8_t *b, size_t bn, unsigned depth){
	if(w->fail || (an == bn && !memcmp(a, b, an)))
		return;
	if(depth > MAX_DEPTH || a[0] != b[0] || !is_container(a, an) || !is_container(b, bn)){
		edit(w, a, an, b, bn);
		return;
	}
	lg_jw_t ja = { a + 1, a + an - 1, NULL }, jb = { b + 1, b + bn - 1, NULL }; // inside the markers
	if(a[0] == JSB_ARR)
		diff_array(w, ja, jb, depth);
	else
		diff_object(w, ja, jb, depth);
}

int lg_splice_diff(const uint8_t *a, size_t an, const uint8_t *b, size_t bn, lg_splice_edit_t *e, size_t max, size_t *n){
	walk_t w = { a, b, e, max, 0, 8 * (an + bn), 0 };
	*n = 0;
	if(!an || !bn)
		return -1;
	diff_value(&w, a, an, b, bn, 0);
	if(w.fail)
		return -1;
	*n = w.n;
	return 0;
}
