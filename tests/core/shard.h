/* Tests that `make -jN` runs as several processes: "-s K -n N" runs shard K of N (the items whose index mod N is K); no arguments
 * run everything. */
#ifndef LG_TEST_SHARD_H
#define LG_TEST_SHARD_H

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

typedef struct {
	unsigned k, n;
} t_shard_t;

static inline t_shard_t t_shard(int argc, char **argv){
	t_shard_t s = { 0, 1 };
	for(int i = 1; i < argc; i++){
		if(!strcmp(argv[i], "-s") && i + 1 < argc)
			s.k = (unsigned)atoi(argv[++i]);
		else if(!strcmp(argv[i], "-n") && i + 1 < argc)
			s.n = (unsigned)atoi(argv[++i]);
		else
			s.n = 0;
	}
	if(!s.n || s.k >= s.n){
		fprintf(stderr, "usage: %s [-s K -n N]  (shard K of N, 0 <= K < N)\n", argv[0]);
		exit(2);
	}
	return s;
}

static inline int t_mine(t_shard_t s, size_t item){
	return item % s.n == s.k;
}

#endif
