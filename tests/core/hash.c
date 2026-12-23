/* Pins the on-disk string-intern hash: XXH3-64 output must match upstream's published vectors on every platform. */
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "hash.h"


static const struct { size_t len; uint64_t seed, expect; } vectors[] = {
#include "hash_vectors.h"
#include "check.h"
};

/* same generator as xxHash's sanity test */
static void fill_buffer(uint8_t *buf, size_t len){
	uint64_t gen = 2654435761U;
	for(size_t i = 0; i < len; i++){
		buf[i] = (uint8_t)(gen >> 56);
		gen *= 11400714785074694797ULL;
	}
}

int main(void){
	uint8_t *buf = malloc(8192);
	CHECK(buf);
	fill_buffer(buf, 8192);
	for(size_t i = 0; i < sizeof(vectors) / sizeof(*vectors); i++){
		uint64_t got = lg_hash64(buf, vectors[i].len, vectors[i].seed);
		if(got != vectors[i].expect){
			fprintf(stderr, "len %zu seed %llx: got %llx want %llx\n", vectors[i].len,
			        (unsigned long long)vectors[i].seed, (unsigned long long)got, (unsigned long long)vectors[i].expect);
			return 1;
		}
	}
	/* unaligned input must hash the same as aligned */
	uint8_t *copy = malloc(4200);
	CHECK(copy);
	memcpy(copy + 1, buf, 4160);
	CHECK(lg_hash64(copy + 1, 4160, 0) == lg_hash64(buf, 4160, 0));
	/* different seeds differ */
	CHECK(lg_hash64("abc", 3, 1) != lg_hash64("abc", 3, 2));
	/* random source works and is not constant */
	uint64_t a = 0, b = 0;
	CHECK(0 == lg_random(&a, sizeof a) && 0 == lg_random(&b, sizeof b) && a != b);
	free(buf); free(copy);
	puts("ok");
	return 0;
}
