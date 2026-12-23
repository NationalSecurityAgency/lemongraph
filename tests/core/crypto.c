/* Encryption at rest: a toy cipher through the whole stack (a salt per file, plain/encrypted mismatch, wrong key, the boot
 * probe, the largest key). The toy cipher is not secure; it exists to exercise the plumbing without a crypto library.
 *
 * Also the guard on the one thing we ask of LMDB: a new file's salt sits at byte 1024, in the unused part of meta page 0
 * (db_lmdb.c, SALT_OFF), and LMDB must leave that part alone for the life of the file. If an LMDB update starts writing
 * there, the salt checks below fail, and so does the check that the rest of both meta pages stays zero. */
#include <dirent.h>
#include <fcntl.h>
#include <sys/wait.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

#include "crypto.h"
#include "db.h"
#include "index.h"
#include "job.h"
#include "lg_error_int.h"
#include "jobhelp.h"
#include "jsonhelp.h"
#include "check.h"
#include "tmphelp.h"

#define ID_A "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
#define ID_B "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb"
#define ID_C "cccccccc-cccc-4ccc-8ccc-cccccccccccc"
#define MARK "plaintext-marker-0123456789"

static uint64_t mix(uint64_t h, const void *p, size_t n){
	for(size_t i = 0; i < n; i++)
		h = (h ^ ((const unsigned char *)p)[i]) * 0x100000001b3ULL;
	return h ^ (h >> 29);
}

static int toy_derive(const lg_crypto_t *self, const void *secret, size_t len, const unsigned char salt[LG_CRYPTO_SALT], void *key){
	(void)self;
	uint64_t h = mix(mix(0xcbf29ce484222325ULL, secret, len), salt, LG_CRYPTO_SALT);
	for(unsigned i = 0; i < 32; i += 8){
		h = mix(h, &i, sizeof i);
		memcpy((unsigned char *)key + i, &h, 8);
	}
	return 0;
}

static int toy_crypt(const lg_crypto_t *self, const void *key, const unsigned char nonce[LG_CRYPTO_NONCE], const void *in, void *out, size_t n, void *tag, int enc){
	(void)self;
	uint64_t ks = mix(mix(1, key, 32), nonce, LG_CRYPTO_NONCE), t = mix(mix(2, key, 32), nonce, LG_CRYPTO_NONCE);
	const unsigned char *src = in;
	unsigned char *dst = out;
	for(size_t i = 0; i < n; i++){
		ks = ks * 6364136223846793005ULL + 1442695040888963407ULL;
		unsigned char c = src[i] ^ (unsigned char)(ks >> 56);
		dst[i] = c;
		t = mix(t, enc ? &c : &src[i], 1);
	}
	unsigned char want[LG_CRYPTO_TAG] = { 0 };
	memcpy(want, &t, 8);
	memcpy(want + 8, &t, 8);
	if(enc){
		memcpy(tag, want, sizeof want);
		return 0;
	}
	return memcmp(tag, want, sizeof want) ? -1 : 0;
}

static const lg_crypto_t TOY = { LG_CRYPTO_ABI, "toy", 32, toy_derive, toy_crypt };
static const char KEY1[] = "0123456789abcdef-secret-one", KEY2[] = "0123456789abcdef-secret-two";

static lg_t *ctx(const char *dir, const lg_crypto_t *c, const char *key){
	lg_t *lg = lg_new();
	CHECK(!lg_set_dir(lg, dir));
	CHECK(lg);
	if(c)
		CHECK(LG_OK == lg_set_crypto(lg, c, key, strlen(key)));
	return lg;
}

static lg_err_t put_marker(lg_graph_txn_t t, void *ud){
	(void)ud;
	return t_ingest(t, "{\"nodes\":[{\"type\":\"t\",\"value\":\"" MARK "\"}]}", 1);
}

static lg_err_t open_job(lg_t *lg, const char *id){
	lg_graph_t g;
	lg_err_t r = lg_job_open(lg, id, LG_RDONLY, NULL, NULL, &g);
	if(!r)
		lg_graph_close(g);
	return r;
}

#define SALT_OFF 1024 // db_lmdb.c
#define SALT_LEN 32

static void read_at(const char *path, long off, void *buf, size_t n){
	FILE *f = fopen(path, "rb");
	CHECK(f && !fseek(f, off, SEEK_SET) && fread(buf, 1, n, f) == n);
	fclose(f);
}

static long page_size(void){
	return sysconf(_SC_PAGESIZE); // LMDB 1.0 makes a new file's pages as large as the OS page
}

/* The salt, which must be there and look random */
static void get_salt(const char *path, unsigned char salt[SALT_LEN]){
	read_at(path, SALT_OFF, salt, SALT_LEN);
	int distinct = 0;
	unsigned char seen[256] = { 0 };
	for(int i = 0; i < SALT_LEN; i++)
		distinct += !seen[salt[i]]++;
	CHECK(distinct > 16);
}

/* Everything in the first two pages that LMDB has no use for is still zero, but for the salt: LMDB's own fields end
 * within the first 256 bytes of a meta page, and the last two bytes of page 0 are its checksum-size mark */
static void check_meta_tails(const char *path, int salt){
	long ps = page_size();
	unsigned char *pg = malloc(2 * ps);
	CHECK(pg);
	read_at(path, 0, pg, 2 * ps);
	for(int p = 0; p < 2; p++)
		for(long i = 256; i < ps - 2; i++)
			if(!(salt && p == 0 && i >= SALT_OFF && i < SALT_OFF + SALT_LEN))
				CHECK(pg[p * ps + i] == 0);
	free(pg);
}

/* a good deal of churn through the job's own write path: many commits, a big one that spills, values that overflow pages,
 * and rewrites and deletes that make LMDB reuse and free pages */
static lg_err_t churn(lg_t *lg, const char *id){
	lg_graph_t g;
	lg_err_t r = lg_job_open(lg, id, 0, NULL, NULL, &g);
	if(r)
		return r;
	char *doc = malloc(1 << 23);
	CHECK(doc);
	for(int round = 0; round < 40 && !r; round++){
		size_t big = round == 20 ? 800 : 60; // one round writes a megabyte of nodes in a single commit
		int n = snprintf(doc, 1 << 23, "{\"nodes\":[");
		for(size_t i = 0; i < big; i++)
			n += snprintf(doc + n, (1 << 23) - n, "%s{\"type\":\"t\",\"value\":\"r%d-%zu\",\"pad\":\"%*s\"}", i ? "," : "", round % 7, i, 1200 + (int)(i % 5) * 1000, "x");
		snprintf(doc + n, (1 << 23) - n, "]}");
		lg_graph_txn_t t = t_begin_write(g);
		r = t_ingest(t, doc, 1);
		if(!r)
			r = lg_graph_txn_commit(t);
		else
			lg_graph_txn_abort(t);
	}
	free(doc);
	lg_graph_close(g);
	return r;
}

static int file_has(const char *path, const char *needle){
	FILE *f = fopen(path, "rb");
	CHECK(f);
	char *buf = malloc(1 << 22);
	size_t n = fread(buf, 1, 1 << 22, f);
	fclose(f);
	int found = 0;
	for(size_t i = 0; i + strlen(needle) <= n && !found; i++)
		found = !memcmp(buf + i, needle, strlen(needle));
	free(buf);
	return found;
}

int main(void){
	char dir[256];
	snprintf(dir, sizeof dir, "%s/lg-crypto-XXXXXX", getenv("LG_TEST_TMP") ? getenv("LG_TEST_TMP") : "/tmp");
	t_tmpdir(dir);
	char path[512], index_path[512];
	snprintf(index_path, sizeof index_path, "%s/%s", dir, LG_INDEX_FILE);

	/* the context's own checks */
	lg_t *lg = lg_new();
	CHECK(!lg_set_dir(lg, dir));
	CHECK(LG_E_BAD_ARG == lg_set_crypto(lg, &TOY, "short", 5));
	lg_crypto_t bad = TOY;
	bad.key_size = 0;
	CHECK(LG_E_BAD_ARG == lg_set_crypto(lg, &bad, KEY1, strlen(KEY1)));
	bad = TOY;
	bad.abi = 99;
	CHECK(lg_crypto_check(&bad) && !lg_crypto_check(&TOY));
	CHECK(LG_OK == lg_set_crypto(lg, &TOY, KEY1, strlen(KEY1)) && LG_OK == lg_set_crypto(lg, NULL, NULL, 0));
	lg_free(lg);

	/* an empty directory has nothing to mismatch */
	lg = ctx(dir, &TOY, KEY1);
	CHECK(LG_OK == lg_crypto_probe(lg, NULL));
	CHECK(LG_OK == t_job_create(lg, ID_A, NULL, put_marker, NULL, NULL));
	CHECK(LG_OK == open_job(lg, ID_A));
	CHECK(LG_OK == lg_job_path(lg, path, sizeof path, ID_A));
	lg_free(lg);

	/* the file holds no plaintext, a plain job does */
	CHECK(!file_has(path, MARK));
	lg = ctx(dir, NULL, NULL);
	CHECK(LG_E_CRYPTO == open_job(lg, ID_A)); /* encrypted, no cipher */
	CHECK(LG_E_CRYPTO == lg_crypto_probe(lg, NULL));
	CHECK(LG_OK == t_job_create(lg, ID_B, NULL, put_marker, NULL, NULL));
	CHECK(LG_OK == open_job(lg, ID_B));
	CHECK(LG_OK == lg_job_path(lg, path, sizeof path, ID_B));
	CHECK(file_has(path, MARK));
	lg_free(lg);

	lg = ctx(dir, &TOY, KEY1);
	CHECK(LG_E_CRYPTO == open_job(lg, ID_B)); /* plain, cipher set */
	CHECK(LG_OK == open_job(lg, ID_A));
	lg_free(lg);
	lg = ctx(dir, &TOY, KEY2);
	CHECK(LG_E_CRYPTO == open_job(lg, ID_A)); /* wrong key */
	lg_free(lg);
	lg = ctx(dir, NULL, NULL);
	CHECK(LG_OK == lg_job_delete(lg, ID_B));
	char pb[512];
	CHECK(LG_OK == lg_job_path(lg, path, sizeof path, ID_A) && LG_OK == lg_job_path(lg, pb, sizeof pb, ID_B));
	lg_free(lg);

	/* the key follows the file's salt, not its name or its job id: a file moved to another name opens under the same secret */
	{
		char cmd[1200];
		snprintf(cmd, sizeof cmd, "cp %s %s", path, pb);
		CHECK(0 == system(cmd));
	}
	lg = ctx(dir, &TOY, KEY1);
	CHECK(LG_OK == open_job(lg, ID_B));
	lg_free(lg);
	CHECK(0 == unlink(pb));

	/* every file gets a salt of its own, which survives everything that is done to the file; the rest of the meta pages
	 * stays empty. The same for a plain file, which has no salt. */
	unsigned char salt_a[SALT_LEN], salt_b[SALT_LEN], again[SALT_LEN];
	lg = ctx(dir, &TOY, KEY1);
	CHECK(LG_OK == t_job_create(lg, ID_B, NULL, put_marker, NULL, NULL));
	CHECK(LG_OK == lg_job_path(lg, path, sizeof path, ID_A) && LG_OK == lg_job_path(lg, pb, sizeof pb, ID_B));
	get_salt(path, salt_a);
	get_salt(pb, salt_b);
	CHECK(memcmp(salt_a, salt_b, SALT_LEN));
	check_meta_tails(path, 1);
	CHECK(LG_OK == churn(lg, ID_A));
	CHECK(LG_OK == churn(lg, ID_B));
	lg_free(lg);
	lg = ctx(dir, &TOY, KEY1); /* a new context: reopened from the file alone */
	CHECK(LG_OK == open_job(lg, ID_A) && LG_OK == churn(lg, ID_A));
	lg_free(lg);
	read_at(path, SALT_OFF, again, SALT_LEN);
	CHECK(!memcmp(again, salt_a, SALT_LEN));
	check_meta_tails(path, 1);
	check_meta_tails(pb, 1);
	CHECK(!file_has(path, MARK));

	lg = ctx(dir, NULL, NULL);
	CHECK(LG_OK == t_job_create(lg, ID_C, NULL, put_marker, NULL, NULL));
	CHECK(LG_OK == lg_job_path(lg, pb, sizeof pb, ID_C));
	CHECK(LG_OK == churn(lg, ID_C));
	check_meta_tails(pb, 0);
	CHECK(LG_OK == lg_job_delete(lg, ID_C));
	lg_free(lg);

	/* a salt that was changed gives another key: the pages do not decrypt */
	{
		FILE *f = fopen(path, "r+b");
		CHECK(f && !fseek(f, SALT_OFF, SEEK_SET));
		unsigned char flipped = salt_a[0] ^ 1;
		CHECK(1 == fwrite(&flipped, 1, 1, f));
		fclose(f);
	}
	lg = ctx(dir, &TOY, KEY1);
	CHECK(LG_E_CRYPTO == open_job(lg, ID_A));
	lg_free(lg);
	{
		FILE *f = fopen(path, "r+b");
		CHECK(f && !fseek(f, SALT_OFF, SEEK_SET) && 1 == fwrite(salt_a, 1, 1, f));
		fclose(f);
	}
	lg = ctx(dir, &TOY, KEY1);
	CHECK(LG_OK == open_job(lg, ID_A));
	CHECK(LG_OK == lg_job_delete(lg, ID_B));
	lg_free(lg);

	/* the probe looks at a job while there is no index, then at the index */
	lg = ctx(dir, &TOY, KEY1);
	CHECK(LG_OK == lg_crypto_probe(lg, NULL));
	CHECK(0 != access(index_path, F_OK)); /* probing made no index */
	lg_index_t *ix = lg_index_open(lg, NULL);
	CHECK(ix);
	lg_index_close(ix);
	CHECK(LG_OK == lg_crypto_probe(lg, NULL));
	lg_free(lg);
	lg = ctx(dir, NULL, NULL);
	CHECK(LG_E_CRYPTO == lg_crypto_probe(lg, NULL)); /* the index is encrypted */
	lg_free(lg);
	lg = ctx(dir, &TOY, KEY2);
	CHECK(LG_E_CRYPTO == lg_crypto_probe(lg, NULL));
	lg_free(lg);

	/* the index is made under a temporary name and linked into place, with its salt in: nothing is left over, and every
	 * process that opens a new directory at once gets a working index, never a half-made one */
	{
		unsigned char s1[SALT_LEN];
		get_salt(index_path, s1);
		check_meta_tails(index_path, 1);
		DIR *d = opendir(dir);
		struct dirent *e;
		CHECK(d);
		while((e = readdir(d)))
			CHECK(strncmp(e->d_name, ".tmp.", 5));
		closedir(d);
	}
	for(int round = 0; round < 25; round++){
		char fresh[300];
		snprintf(fresh, sizeof fresh, "%s/r%d", dir, round);
		CHECK(0 == mkdir(fresh, 0770));
		pid_t pids[6];
		for(int i = 0; i < 6; i++){
			pids[i] = fork();
			CHECK(pids[i] >= 0);
			if(!pids[i]){
				lg_t *c = ctx(fresh, &TOY, KEY1);
				lg_index_t *x = lg_index_open(c, NULL);
				_exit(x ? 0 : 1);
			}
		}
		for(int i = 0; i < 6; i++){
			int st;
			CHECK(pids[i] == waitpid(pids[i], &st, 0) && WIFEXITED(st) && !WEXITSTATUS(st));
		}
		lg = ctx(fresh, &TOY, KEY1);
		CHECK(LG_OK == lg_crypto_probe(lg, NULL));
		lg_free(lg);
		unsigned char sx[SALT_LEN];
		char ip[400];
		snprintf(ip, sizeof ip, "%s/%s", fresh, LG_INDEX_FILE);
		get_salt(ip, sx);
		DIR *d = opendir(fresh);
		struct dirent *e;
		CHECK(d);
		while((e = readdir(d)))
			CHECK(strncmp(e->d_name, ".tmp.", 5));
		closedir(d);
	}

	CHECK(DB_KEY_MAX == 1970); /* LMDB's largest key (1978) less the tag it keeps with every page */

	t_rm_all(dir);
	puts("ok");
	return 0;
}
