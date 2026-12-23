/* Shared assertion macros for the C tests: print the failing line and exit(1). */
#ifndef LG_TEST_CHECK_H
#define LG_TEST_CHECK_H

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define CHECK(x) do{ if(!(x)){ fprintf(stderr, "%s:%d: CHECK failed: %s\n", __FILE__, __LINE__, #x); exit(1); } }while(0)
/* CHECK with a note (the input under test) printed after the failed expression */
#define CHECK_MSG(x, m) do{ if(!(x)){ fprintf(stderr, "%s:%d: CHECK failed: %s [%s]\n", __FILE__, __LINE__, #x, (m)); exit(1); } }while(0)
#define CHECK_STR(got, want) do{ const char *g_ = (got); if(strcmp(g_, (want))){ fprintf(stderr, "%s:%d: got [%s] want [%s]\n", __FILE__, __LINE__, g_, (want)); exit(1); } }while(0)
#define CHECK_EQ(got, want) do{ unsigned long long g_ = (got), w_ = (want); if(g_ != w_){ fprintf(stderr, "%s:%d: %s = %llu, want %llu\n", __FILE__, __LINE__, #got, g_, w_); exit(1); } }while(0)
/* a raw storage code that must map to the lg_err_t `want` (needs lg_error.h) */
#define CHECK_RAW(raw, want) do{ if(lg_err_from_raw(raw) != (want)){ fprintf(stderr, "%s:%d: %d -> %s, want %s\n", __FILE__, __LINE__, (int)(raw), lg_err_name(lg_err_from_raw(raw)), lg_err_name(want)); exit(1); } }while(0)

#endif
