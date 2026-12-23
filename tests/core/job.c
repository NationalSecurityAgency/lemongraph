/* Job store: create/publish, id rules, access-checked open, tombstone delete, listing, sweep. */
#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>

#include "job.h"
#include "db.h"
#include "jobhelp.h"

#define ID_A "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
#define ID_B "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb"
#define ID_G "99999999-9999-4999-8999-999999999999"
#define ID_F "ffffffff-ffff-4fff-8fff-ffffffffffff"
#define ID_N "00000000-0000-0000-0000-000000000001"

#include "opnhelp.h"
#include "check.h"
#include "tmphelp.h"

static lg_err_t init_roles(lg_graph_txn_t txn, void *ud){
	const char *roles = ud;
	return roles ? lg_graph_roles_set(txn, roles, strlen(roles)) : LG_OK;
}

static lg_err_t init_fail(lg_graph_txn_t txn, void *ud){
	(void)txn; (void)ud;
	return LG_E_FULL;
}

static int list_ids(lg_t *lg, char *buf){
	lg_job_list_t *l;
	int r = lg_job_list_open(lg, &l);
	for(const char *id; !r && (id = lg_job_list_next(l));){
		strcat(buf, buf[0] ? " " : "");
		strcat(buf, id);
	}
	lg_job_list_close(l);
	return r;
}

static int64_t fake_now = 1700000000000000LL;
static int64_t clock_fn(void *ud){ (void)ud; return fake_now; }

static size_t count_files(const char *dir){
	size_t n = 0;
	DIR *d = opendir(dir);
	struct dirent *e;
	CHECK(d);
	while((e = readdir(d)))
		if(e->d_name[0] != '.' || (e->d_name[1] && strcmp(e->d_name, "..")))
			n++;
	closedir(d);
	return n;
}

static int exists_prefix(const char *dir, const char *pfx){
	int found = 0;
	DIR *d = opendir(dir);
	struct dirent *e;
	while((e = readdir(d)))
		if(!strncmp(e->d_name, pfx, strlen(pfx)))
			found = 1;
	closedir(d);
	return found;
}

int main(void){
	char dir[256]; /* LG_TEST_TMP picks the filesystem under test */
	snprintf(dir, sizeof dir, "%s/lg-job-XXXXXX", getenv("LG_TEST_TMP") ? getenv("LG_TEST_TMP") : "/tmp");
	t_tmpdir(dir);
	lg_t *lg = lg_new();
	CHECK(!lg_set_dir(lg, dir));
	lg_set_clock(lg, clock_fn, NULL);

	/* ids: canonical UUID text only; either case accepted and canonicalized */
	{
		char out[LG_JOB_ID_MAX + 1];
		CHECK(lg_job_id_valid(ID_A) && lg_job_id_valid(ID_N) && lg_job_id_valid("0123abcd-4567-89ab-cdef-0123456789ab"));
		CHECK(!lg_job_id_valid(LG_SYNC_INDEX_ID)); /* the all-zero id is the sync token for the index file, never a job */
		CHECK(!lg_job_id_valid("AAAAAAAA-AAAA-4AAA-8AAA-AAAAAAAAAAAA")); /* valid UUID, not canonical */
		CHECK(0 == lg_job_id_normalize("AAAAAAAA-aaaa-4AAA-8aaa-AAAAAAAAAAAA", out) && !strcmp(out, ID_A));
		const char *bad[] = { "", "alpha", "../aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa", "aaaaaaaaaaaa4aaa8aaaaaaaaaaaaaaa", "{aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa}",
		                      "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaa", "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaaa", "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaag",
		                      "aaaaaaaaa-aaa-4aaa-8aaa-aaaaaaaaaaaa", "aaaaaaaa_aaaa-4aaa-8aaa-aaaaaaaaaaaa", "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa.db" };
		for(size_t i = 0; i < sizeof bad / sizeof *bad; i++)
			CHECK(LG_E_BAD_ARG == lg_job_id_normalize(bad[i], out) && !lg_job_id_valid(bad[i]));
		CHECK(LG_E_BAD_ARG == lg_job_id_normalize(NULL, out) && !lg_job_id_valid(NULL));
	}
	char a[LG_JOB_ID_MAX + 1], b[LG_JOB_ID_MAX + 1];
	CHECK(0 == lg_job_new_id(lg, a));
	fake_now += 5000; /* 5 ms later sorts after */
	CHECK(0 == lg_job_new_id(lg, b));
	CHECK(strlen(a) == 36 && a[8] == '-' && a[13] == '-' && a[14] == '7' && strcmp(a, b) < 0 && lg_job_id_valid(a));

	/* ids made within one millisecond still sort in the order made: the context keeps one generator */
	{
		char prev[LG_JOB_ID_MAX + 1], cur[LG_JOB_ID_MAX + 1];
		CHECK(0 == lg_job_new_id(lg, prev));
		for(int i = 0; i < 1000; i++){
			CHECK(0 == lg_job_new_id(lg, cur));
			CHECK(strcmp(prev, cur) < 0);
			strcpy(prev, cur);
		}
	}

	/* the shared UUIDv7 generator: the clock is in the top 48 bits, the variant is RFC 4122's, and one generator's ids
	   sort in the order made even when a millisecond runs out of counter */
	{
		unsigned long long hi = 0;
		for(int i = 0; i < 36; i++)
			if(i != 8 && i != 13 && i < 15 && i != 14)
				hi = hi << 4 | (unsigned)(a[i] <= '9' ? a[i] - '0' : a[i] - 'a' + 10);
		CHECK((int64_t)hi == (fake_now - 5000) / 1000 && a[14] == '7' && strchr("89ab", a[19]));
		lg_uuid7_gen_t g = { 0, 0 };
		char prev[LG_JOB_ID_MAX + 1] = "", cur[LG_JOB_ID_MAX + 1];
		for(int i = 0; i < 10000; i++){
			CHECK(0 == lg_uuid7_next(&g, fake_now, cur));
			CHECK(strcmp(prev, cur) < 0 && lg_job_id_valid(cur));
			strcpy(prev, cur);
		}
	}

	/* create: explicit id, generated id, duplicate, bad id */
	char got[LG_JOB_ID_MAX + 1];
	CHECK(0 == t_job_create(lg, ID_A, NULL, init_roles, "{\"alice\":[\"r\"]}", got) && !strcmp(got, ID_A));
	CHECK(LG_E_EXISTS == t_job_create(lg, ID_A, NULL, NULL, NULL, NULL));
	CHECK(LG_E_BAD_ARG == t_job_create(lg, "../x", NULL, NULL, NULL, NULL));
	CHECK(0 == t_job_create(lg, NULL, NULL, NULL, NULL, got) && strlen(got) == 36);
	char generated[40];
	strcpy(generated, got);

	/* uppercase input names the same job */
	{
		char up[LG_JOB_ID_MAX + 1], idc[LG_JOB_ID_MAX + 1];
		strcpy(up, "CCCCCCCC-CCCC-4CCC-8CCC-CCCCCCCCCCCC");
		CHECK(0 == t_job_create(lg, up, NULL, NULL, NULL, idc) && !strcmp(idc, "cccccccc-cccc-4ccc-8ccc-cccccccccccc"));
		CHECK(LG_E_EXISTS == t_job_create(lg, "cccccccc-cccc-4ccc-8ccc-cccccccccccc", NULL, NULL, NULL, NULL));
		lg_graph_t gc = NULL;
		CHECK(0 == lg_job_open(lg, up, LG_RDONLY, NULL, NULL, &gc) && gc);
		lg_graph_close(gc);
		CHECK(exists_prefix(dir, "cccccccc-cccc-4ccc-8ccc-cccccccccccc.db") && !exists_prefix(dir, "CCCC"));
		CHECK(0 == lg_job_delete(lg, up));
		CHECK(!exists_prefix(dir, "cccccccc"));
	}

	/* a failed init leaves nothing behind, not even temp files */
	size_t before = count_files(dir);
	CHECK(LG_E_FULL == t_job_create(lg, ID_B, NULL, init_fail, NULL, NULL));
	CHECK(count_files(dir) == before);
	CHECK(LG_E_NOT_FOUND == lg_job_open(lg, ID_B, 0, NULL, NULL, &(lg_graph_t){0}));
	/* bad roles in init is reported, nothing published */
	CHECK(LG_E_BAD_ARG == t_job_create(lg, ID_G, NULL, init_roles, "[1]", NULL));
	CHECK(count_files(dir) == before);
	CHECK(!exists_prefix(dir, ".tmp."));

	/* the handle: several txns on the temp graph, invisible until published; discard and a lost publish leave nothing */
	{
		lg_job_new_t *nj;
		CHECK(0 == lg_job_new(lg, ID_B, NULL, &nj));
		CHECK(LG_E_EXISTS == lg_job_new(lg, ID_A, NULL, &(lg_job_new_t *){0}));
		for(int i = 0; i < 2; i++){
			lg_graph_txn_t t = t_begin(lg_job_graph(nj), NULL, 0);
			CHECK(t && 0 == lg_graph_txn_commit(t));
		}
		CHECK(LG_E_NOT_FOUND == lg_job_open(lg, ID_B, 0, NULL, NULL, &(lg_graph_t){0}));
		CHECK(0 == lg_job_publish(nj, got) && !strcmp(got, ID_B));
		lg_graph_t gb = NULL;
		CHECK(0 == lg_job_open(lg, ID_B, 0, NULL, NULL, &gb) && gb);
		lg_graph_close(gb);
		CHECK(0 == lg_job_delete(lg, ID_B));

		CHECK(0 == lg_job_new(lg, ID_B, NULL, &nj));
		lg_job_discard(nj);
		lg_job_discard(NULL);
		CHECK(LG_E_NOT_FOUND == lg_job_open(lg, ID_B, 0, NULL, NULL, &(lg_graph_t){0}));
		CHECK(count_files(dir) == before);

		lg_job_new_t *x, *y;
		CHECK(0 == lg_job_new(lg, ID_B, NULL, &x) && 0 == lg_job_new(lg, ID_B, NULL, &y));
		CHECK(0 == lg_job_publish(x, NULL));
		CHECK(LG_E_EXISTS == lg_job_publish(y, NULL));
		CHECK(0 == lg_job_delete(lg, ID_B));
		CHECK(count_files(dir) == before && !exists_prefix(dir, ".tmp."));
	}

	/* open: unscoped, scoped allowed, denied and missing look the same */
	lg_graph_t g = NULL;
	CHECK(0 == lg_job_open(lg, ID_A, 0, NULL, NULL, &g) && g);
	lg_graph_close(g);
	{
		const void *roles[1] = { "r" };
		size_t rl[1] = { 1 };
		lg_creds_t ok = { "alice", 5, roles, rl, 1 }, bad = { "mallory", 7, roles, rl, 1 };
		CHECK(0 == lg_job_open(lg, ID_A, LG_RDONLY, NULL, &ok, &g) && g);
		lg_graph_close(g);
		CHECK(LG_E_NOT_FOUND == lg_job_open(lg, ID_A, LG_RDONLY, NULL, &bad, &g) && !g);
		const char *msg;
		CHECK(LG_E_NOT_FOUND == lg_last_error(lg, &msg));
		CHECK(LG_E_NOT_FOUND == lg_job_open(lg, ID_N, LG_RDONLY, NULL, &ok, &g) && !g);
		CHECK(LG_E_NOT_FOUND == lg_job_open(lg, "../" ID_A, LG_RDONLY, NULL, NULL, &g));
		/* open never creates, even if asked */
		CHECK(LG_E_NOT_FOUND == lg_job_open(lg, ID_F, LG_OPEN_CREATE, NULL, NULL, &g));
	}
	{
		char p[300];
		struct stat st;
		snprintf(p, sizeof p, "%s/" ID_F ".db", dir);
		CHECK(stat(p, &st) != 0);
	}

	/* list: sorted, ignores hidden and foreign files */
	{
		char p[300];
		snprintf(p, sizeof p, "%s/stranger.txt", dir);
		FILE *f = fopen(p, "w"); CHECK(f); fclose(f);
		snprintf(p, sizeof p, "%s/.tmp.x.db", dir);
		f = fopen(p, "w"); CHECK(f); fclose(f);
		char out[512] = "";
		CHECK(0 == list_ids(lg, out));
		char want[512];
		snprintf(want, sizeof want, "%s " ID_A, generated);
		/* digits sort before letters, so the uuid comes first */
		CHECK(!strcmp(out, want));
		lg_job_list_t *l;
		CHECK(0 == lg_job_list_open(lg, &l));
		CHECK(lg_job_list_next(l));
		lg_job_list_close(l);
	}

	/* delete while open: holder keeps working, new opens fail, id is reusable, lock file gone */
	CHECK(0 == lg_job_open(lg, ID_A, 0, NULL, NULL, &g));
	CHECK(0 == lg_job_delete(lg, ID_A));
	{
		lg_graph_txn_t txn = t_begin(g, NULL, 0);
		CHECK(txn);
		CHECK(0 == lg_graph_roles_set(txn, "{\"z\":[\"r\"]}", 11));
		CHECK(0 == lg_graph_txn_commit(txn));
	}
	CHECK(LG_E_NOT_FOUND == lg_job_delete(lg, ID_A));
	{
		lg_graph_t g2;
		CHECK(LG_E_NOT_FOUND == lg_job_open(lg, ID_A, 0, NULL, NULL, &g2));
	}
	CHECK(!exists_prefix(dir, ID_A) && !exists_prefix(dir, ".del."));
	lg_graph_close(g);
	CHECK(0 == t_job_create(lg, ID_A, NULL, NULL, NULL, NULL));
	{
		lg_graph_t g2;
		const void *roles[1] = { "r" };
		size_t rl[1] = { 1 };
		lg_creds_t c = { "alice", 5, roles, rl, 1 };
		CHECK(LG_E_NOT_FOUND == lg_job_open(lg, ID_A, 0, NULL, &c, &g2)); /* new job has no roles */
	}

	/* revoke while open: the holder's handle keeps working, the next scoped open is refused, others are unaffected */
	{
		const void *roles[1] = { "r" };
		size_t rl[1] = { 1 };
		lg_creds_t alice = { "alice", 5, roles, rl, 1 }, bob = { "bob", 3, roles, rl, 1 };
		CHECK(0 == lg_job_open(lg, ID_A, 0, NULL, NULL, &g));
		lg_graph_txn_t txn = t_begin(g, NULL, 0);
		CHECK(txn);
		CHECK(0 == lg_graph_roles_set(txn, "{\"alice\":[\"r\"],\"bob\":[\"r\"]}", 27));
		CHECK(0 == lg_graph_txn_commit(txn));
		lg_graph_close(g);

		lg_graph_t ga, gb;
		CHECK(0 == lg_job_open(lg, ID_A, 0, NULL, &alice, &ga));
		txn = t_begin(ga, NULL, 0);
		CHECK(txn);
		CHECK(0 == lg_graph_roles_revoke(txn, "{\"alice\":null}", 14));
		CHECK(0 == lg_graph_txn_commit(txn));
		txn = t_begin(ga, NULL, DB_RDONLY); /* the open handle was authorized at open and still works */
		CHECK(txn);
		lg_graph_txn_abort(txn);
		lg_graph_close(ga);

		CHECK(LG_E_NOT_FOUND == lg_job_open(lg, ID_A, 0, NULL, &alice, &ga));
		CHECK(0 == lg_job_open(lg, ID_A, 0, NULL, &bob, &gb));
		lg_graph_close(gb);
	}

	/* sweep: removes leftovers by age, leaves published jobs */
	{
		char p[300];
		FILE *f;
		snprintf(p, sizeof p, "%s/.del.old.1.db", dir);
		f = fopen(p, "w"); CHECK(f); fclose(f);
		snprintf(p, sizeof p, "%s/.del.old.1.db-lock", dir);
		f = fopen(p, "w"); CHECK(f); fclose(f);
		size_t n = 99;
		fake_now = (int64_t)time(NULL) * 1000000;
		CHECK(0 == lg_job_sweep(lg, 3600, &n) && n == 0); /* too young */
		CHECK(0 == lg_job_sweep(lg, 0, &n) && n == 3); /* .tmp.x.db plus the two tombstone files */
		CHECK(!exists_prefix(dir, ".tmp.") && !exists_prefix(dir, ".del."));
		CHECK(exists_prefix(dir, ID_A ".db"));

		/* a directory wearing a leftover's name is not a leftover; */
		snprintf(p, sizeof p, "%s/.tmp.dir.db", dir);
		CHECK(0 == mkdir(p, 0700));
		CHECK(0 == lg_job_sweep(lg, 0, &n) && n == 0 && exists_prefix(dir, ".tmp.dir"));
		CHECK(0 == rmdir(p));
	}

	/* a name too long to be a job id is not listed; syncing a job that is not there is NOT_FOUND */
	{
		char p[400], out[512] = "", want[512];
		snprintf(p, sizeof p, "%s/0123456789012345678901234567890123456789-extra.db", dir);
		FILE *f = fopen(p, "w"); CHECK(f); fclose(f);
		CHECK(0 == list_ids(lg, out));
		snprintf(want, sizeof want, "%s " ID_A, generated);
		CHECK(!strcmp(out, want));
		CHECK(0 == unlink(p));
		CHECK(0 == lg_job_sync(lg, ID_A));
		CHECK(LG_E_NOT_FOUND == lg_job_sync(lg, ID_F));
		CHECK(LG_E_NOT_FOUND == lg_job_sync(lg, LG_SYNC_INDEX_ID)); /* no index file in a bare job directory */
	}

	/* the job directory must be given, is used as given, and must fit; without one every job call is refused */
	{
		static char longdir[5000];
		memset(longdir, 'd', sizeof longdir - 1);
		longdir[0] = '/';
		lg_t *l2 = lg_new();
		lg_job_new_t *nj = NULL;
		lg_graph_t gl = NULL;
		lg_job_list_t *jl = NULL;
		size_t n = 0;
		char path[64];
		CHECK(!lg_get_dir(l2) && !lg_get_dir(NULL));
		CHECK(LG_E_BAD_ARG == lg_set_dir(l2, NULL) && LG_E_BAD_ARG == lg_set_dir(l2, "") && !lg_get_dir(l2));
		CHECK(LG_E_BAD_ARG == lg_job_new(l2, ID_F, NULL, &nj) && !nj);
		CHECK(LG_E_BAD_ARG == lg_job_open(l2, ID_F, LG_RDONLY, NULL, NULL, &gl) && !gl);
		CHECK(LG_E_BAD_ARG == lg_job_delete(l2, ID_F));
		CHECK(LG_E_BAD_ARG == lg_job_sync(l2, ID_F));
		CHECK(LG_E_BAD_ARG == lg_job_sweep(l2, 0, &n));
		CHECK(LG_E_BAD_ARG == lg_job_list_open(l2, &jl));
		CHECK(LG_E_BAD_ARG == lg_job_path(l2, path, sizeof path, ID_F));
		/* the string is the caller's: nothing is copied, and a directory that is not there fails the call that needs it */
		CHECK(LG_OK == lg_set_dir(l2, dir) && lg_get_dir(l2) == dir);
		CHECK(LG_OK == lg_set_dir(l2, "/nonexistent-dir"));
		CHECK(LG_E_NOT_FOUND == lg_job_list_open(l2, &jl) && LG_E_NOT_FOUND == lg_job_sweep(l2, 0, &n));
		/* a directory too long for the path buffers is refused before any file is touched */
		CHECK(LG_OK == lg_set_dir(l2, longdir));
		CHECK(LG_E_TOO_LARGE == lg_job_new(l2, ID_F, NULL, &nj) && !nj);
		CHECK(LG_E_TOO_LARGE == lg_job_open(l2, ID_F, LG_RDONLY, NULL, NULL, &gl) && !gl);
		CHECK(LG_E_TOO_LARGE == lg_job_delete(l2, ID_F));
		CHECK(LG_E_TOO_LARGE == lg_job_sync(l2, ID_F));
		CHECK(LG_E_TOO_LARGE == lg_job_path(l2, path, sizeof path, ID_F));
		lg_free(l2);
	}

	lg_free(lg);
	{
		t_rmtree(dir);
	}
	puts("ok");
	return 0;
}
