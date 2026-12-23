#ifndef LG_ARR_H
#define LG_ARR_H

/* Small array helpers shared across the core: growing an array by doubling, and sorted sets of 64-bit ids (node, edge,
 * string and txn ids). Header-only. */

#include <stddef.h>
#include <stdint.h>
#include <stdlib.h>

/* Room for need elements of esz bytes in p, which holds *cap of them: when it has too few, p is reallocated to the first
 * doubling of *cap (of `first` when *cap is 0) that holds need, and *cap is updated. The array, or NULL out of memory with p
 * and *cap untouched (the caller still owns p). */
static inline void *lg_grow(void *p, size_t *cap, size_t need, size_t esz, size_t first){
	if(need <= *cap)
		return p;
	size_t c = *cap ? *cap : first;
	while(c < need){
		if(c > SIZE_MAX / 2)
			return NULL;
		c *= 2;
	}
	if(c > SIZE_MAX / esz)
		return NULL;
	void *x = realloc(p, c * esz);
	if(x)
		*cap = c;
	return x;
}

static inline int u64_cmp(const void *a, const void *b){
	const uint64_t x = *(const uint64_t *)a, y = *(const uint64_t *)b;
	return x < y ? -1 : x > y;
}

// sorts v[0..n) and drops repeats: the number left
static inline size_t u64_uniq(uint64_t *v, size_t n){
	if(n < 2)
		return n;
	qsort(v, n, sizeof *v, u64_cmp);
	size_t u = 1;
	for(size_t i = 1; i < n; i++)
		if(v[i] != v[u - 1])
			v[u++] = v[i];
	return u;
}

// is x in sorted v[0..n): 1, and its first index in *at (may be NULL)
static inline int u64_find(const uint64_t *v, size_t n, uint64_t x, size_t *at){
	size_t lo = 0, hi = n;
	while(lo < hi){
		const size_t mid = lo + (hi - lo) / 2;
		if(v[mid] < x)
			lo = mid + 1;
		else
			hi = mid;
	}
	if(lo == n || v[lo] != x)
		return 0;
	if(at)
		*at = lo;
	return 1;
}

#endif
