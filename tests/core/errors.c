/* lg_err_* translation table, detail semantics and context checks. */
#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

#include "lmdb.h"
#include "lg_ctx.h"
#include "lg_error_int.h"
#include "check.h"

static char last_msg[600]; static int last_level = -1, last_sub = -1, nlogs;
static void on_log(void *ud, lg_log_sub sub, lg_log_level lv, const char *m){ (void)ud; last_sub = sub; last_level = lv; nlogs++; snprintf(last_msg, sizeof last_msg, "%s", m); }
static int64_t fake_now(void *ud){ return *(int64_t *)ud; }

static void ctx_tests(void){
	lg_t *lg = lg_new();
	CHECK(lg);
	lg_logf(lg, LG_SUB_DB, LG_LOG_ERROR, "silent by default");
	lg_set_log(lg, on_log, NULL, LG_LOG_INFO);
	lg_logf(lg, LG_SUB_DB, LG_LOG_DEBUG, "filtered");
	CHECK(0 == nlogs);
	lg_logf(lg, LG_SUB_DB, LG_LOG_WARN, "x=%d", 7);
	CHECK(1 == nlogs && LG_LOG_WARN == last_level && !strcmp(last_msg, "x=7"));
	lg_set_log(lg, NULL, NULL, LG_LOG_DEBUG);
	lg_logf(lg, LG_SUB_DB, LG_LOG_ERROR, "dropped");
	CHECK(1 == nlogs);

	/* a level per subsystem */
	lg_log_levels_t lv = { { LG_LOG_ERROR, LG_LOG_ERROR, LG_LOG_ERROR, LG_LOG_ERROR } };
	CHECK(0 == lg_log_parse("warn,http=debug,sync=info", &lv));
	CHECK(LG_LOG_WARN == lv.max[LG_SUB_DB] && LG_LOG_WARN == lv.max[LG_SUB_INDEX]);
	CHECK(LG_LOG_DEBUG == lv.max[LG_SUB_HTTP] && LG_LOG_INFO == lv.max[LG_SUB_SYNC]);
	CHECK(LG_E_BAD_ARG == lg_log_parse("info,bogus=warn", &lv) && LG_E_BAD_ARG == lg_log_parse("http=", &lv) && LG_E_BAD_ARG == lg_log_parse("", &lv));
	CHECK(LG_E_BAD_ARG == lg_log_parse("http=debug,loud", &lv) && LG_LOG_DEBUG == lv.max[LG_SUB_HTTP] && LG_LOG_WARN == lv.max[LG_SUB_DB]);
	CHECK(0 == lg_log_parse("index=debug", &lv) && LG_LOG_DEBUG == lv.max[LG_SUB_INDEX] && LG_LOG_WARN == lv.max[LG_SUB_DB]);
	lg_set_log(lg, on_log, NULL, LG_LOG_ERROR);
	lg_set_log_levels(lg, &lv);
	nlogs = 0;
	lg_logf(lg, LG_SUB_HTTP, LG_LOG_DEBUG, "http debug");
	CHECK(1 == nlogs && LG_SUB_HTTP == last_sub && LG_LOG_DEBUG == last_level);
	lg_logf(lg, LG_SUB_SYNC, LG_LOG_DEBUG, "sync debug is above sync=info");
	lg_logf(lg, LG_SUB_DB, LG_LOG_INFO, "db info is above warn");
	CHECK(1 == nlogs);
	lg_logf(lg, LG_SUB_DB, LG_LOG_WARN, "db warn");
	CHECK(2 == nlogs && LG_SUB_DB == last_sub);
	CHECK(!strcmp("index", lg_log_sub_name(LG_SUB_INDEX)) && !strcmp("debug", lg_log_level_name(LG_LOG_DEBUG)));
	lg_set_log(lg, NULL, NULL, LG_LOG_DEBUG);

	int64_t t = 1234567890123456;
	lg_set_clock(lg, fake_now, &t);
	CHECK(lg_now(lg) == t);
	CHECK(lg_mono(lg) == t); /* the test clock drives durations too */
	lg_set_clock(lg, NULL, NULL);
	CHECK(lg_now(lg) > 1700000000LL * 1000000);
	CHECK(lg_now(NULL) > 1700000000LL * 1000000);
	/* the monotonic clock: never back, and a 20 ms sleep moves it by about that (coarse: a few ms either way) */
	{
		int64_t m0 = lg_mono(lg);
		struct timespec nap = { 0, 20 * 1000 * 1000 };
		while(nanosleep(&nap, &nap))
			;
		int64_t m1 = lg_mono(NULL);
		CHECK(m0 > 0 && m1 - m0 >= 10000 && m1 - m0 < 5000000);
	}

	const char *msg;
	uint64_t off = 99;
	CHECK(LG_OK == lg_last_error(lg, &msg) && !*msg && !lg_last_error_offset(lg, &off));
	lg_set_error(lg, LG_E_PARSE, "bad token at %d", 12);
	CHECK(LG_E_PARSE == lg_last_error(lg, &msg) && !strcmp(msg, "bad token at 12") && !lg_last_error_offset(lg, &off));
	lg_set_error_at(lg, LG_E_PARSE, 7, "at %d", 7);
	CHECK(LG_E_PARSE == lg_last_error(lg, NULL) && lg_last_error_offset(lg, &off) && 7 == off);
	lg_set_error(lg, LG_E_PARSE, "no offset now");
	CHECK(!lg_last_error_offset(lg, &off));

	/* a note keeps a detail already recorded for the same code, replaces any other */
	CHECK(lg_err_has_detail(lg, LG_E_PARSE) && !lg_err_has_detail(lg, LG_E_IO));
	CHECK(LG_E_PARSE == lg_err_note(lg, LG_E_PARSE, "generic"));
	CHECK(LG_E_PARSE == lg_last_error(lg, &msg) && !strcmp(msg, "no offset now"));
	CHECK(LG_E_IO == lg_err_note(lg, LG_E_IO, "generic io"));
	CHECK(LG_E_IO == lg_last_error(lg, &msg) && !strcmp(msg, "generic io"));
	CHECK(LG_OK == lg_err_note(lg, LG_OK, "ignored") && LG_E_IO == lg_last_error(lg, NULL));
	CHECK(LG_E_NOT_FOUND == lg_err_raise(lg, MDB_NOTFOUND, "lookup") && LG_E_NOT_FOUND == lg_last_error(lg, &msg) && !strcmp(msg, "lookup"));
	CHECK(LG_E_NOT_FOUND == lg_err_raise(lg, ENOENT, "again") && !strcmp(msg, "again")); // an outer layer's note replaces a generic one
	lg_set_error(lg, LG_E_NOT_FOUND, "specific");
	CHECK(LG_E_NOT_FOUND == lg_err_raise(lg, ENOENT, "outer") && !strcmp(msg, "specific")); // never a specific detail
	CHECK(LG_OK == lg_err_raise(lg, 0, "none") && LG_E_NOT_FOUND == lg_last_error(lg, NULL));
	lg_err_clear(lg);
	CHECK(LG_OK == lg_last_error(lg, &msg) && !*msg && !lg_err_has_detail(lg, LG_OK));
	lg_set_error_at(NULL, LG_E_PARSE, 1, "no ctx ok");
	CHECK(!lg_err_has_detail(NULL, LG_E_PARSE) && LG_E_NOT_FOUND == lg_err_note(NULL, LG_E_NOT_FOUND, "x"));
	lg_err_clear(NULL);
	CHECK(LG_OK == lg_last_error(NULL, &msg) && !*msg && !lg_last_error_offset(NULL, &off));
	lg_logf(NULL, LG_SUB_DB, LG_LOG_ERROR, "no ctx ok");
	lg_set_error(NULL, LG_E_IO, "no ctx ok");
	lg_free(lg);
}


int main(void){
	ctx_tests();
	CHECK_RAW(0, LG_OK);
	CHECK_RAW(MDB_NOTFOUND, LG_E_NOT_FOUND);
	CHECK_RAW(ENOMEM, LG_E_NOMEM);
	CHECK_RAW(-ENOMEM, LG_E_NOMEM);
	CHECK_RAW(MDB_MAP_FULL, LG_E_AGAIN);
	CHECK_RAW(ENOSPC, LG_E_FULL);
	CHECK_RAW(EFBIG, LG_E_FULL);
	CHECK_RAW(EDQUOT, LG_E_FULL);
	CHECK_RAW(MDB_TXN_FULL, LG_E_LIMIT);
	CHECK_RAW(MDB_CURSOR_FULL, LG_E_LIMIT);
	CHECK_RAW(MDB_PAGE_FULL, LG_E_LIMIT);
	CHECK_RAW(MDB_DBS_FULL, LG_E_LIMIT);
	CHECK_RAW(MDB_BAD_VALSIZE, LG_E_TOO_LARGE);
	CHECK_RAW(MDB_READERS_FULL, LG_E_READERS_FULL);
	CHECK_RAW(MDB_CRYPTO_FAIL, LG_E_CRYPTO);
	CHECK_RAW(MDB_ENV_ENCRYPTION, LG_E_CRYPTO);
	CHECK_RAW(MDB_BAD_CHECKSUM, LG_E_CRYPTO);
	CHECK_RAW(MDB_CORRUPTED, LG_E_CORRUPT);
	CHECK_RAW(MDB_PAGE_NOTFOUND, LG_E_CORRUPT);
	CHECK_RAW(MDB_PANIC, LG_E_CORRUPT);
	CHECK_RAW(MDB_INVALID, LG_E_CORRUPT);
	CHECK_RAW(EILSEQ, LG_E_CORRUPT);
	CHECK_RAW(-EILSEQ, LG_E_CORRUPT);
	CHECK_RAW(MDB_VERSION_MISMATCH, LG_E_VERSION);
	CHECK_RAW(EINVAL, LG_E_BAD_ARG);
	CHECK_RAW(ENOENT, LG_E_NOT_FOUND);
	CHECK_RAW(EEXIST, LG_E_EXISTS);
	CHECK_RAW(MDB_KEYEXIST, LG_E_EXISTS);
	CHECK_RAW(EAGAIN, LG_E_BUSY);
	CHECK_RAW(EBUSY, LG_E_BUSY);
	CHECK_RAW(ETIMEDOUT, LG_E_BUSY);
	CHECK_RAW(EACCES, LG_E_FORBIDDEN);
	CHECK_RAW(EPERM, LG_E_FORBIDDEN);
	CHECK_RAW(EROFS, LG_E_FORBIDDEN);
	CHECK_RAW(EIO, LG_E_IO);
	CHECK_RAW(MDB_BAD_TXN, LG_E_INTERNAL);
	CHECK_RAW(MDB_MAP_RESIZED, LG_E_INTERNAL);
	CHECK_RAW(MDB_BAD_DBI, LG_E_INTERNAL);
	CHECK_RAW(MDB_INCOMPATIBLE, LG_E_INTERNAL);
	CHECK_RAW(MDB_BAD_RSLOT, LG_E_INTERNAL);

	CHECK(!strcmp("AGAIN", lg_err_name(LG_E_AGAIN)) && !strcmp("OK", lg_err_name(LG_OK)));
	for(int e = 0; e < LG_E__COUNT; e++){
		if(!strcmp(lg_err_name(e), "UNKNOWN")){ fprintf(stderr, "code %d has no name\n", e); exit(1); }
	}
	if(strcmp(lg_err_name(LG_E__COUNT), "UNKNOWN")){ fprintf(stderr, "out-of-range name\n"); exit(1); }
	puts("ok");
	return 0;
}
