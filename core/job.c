#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

#include "ascii.h"
#include "db_ns.h"
#include "flow_int.h"
#include "graph_int.h"
#include "hash.h"
#include "job.h"
#include "lg_ctx_int.h"
#include "lg_error_int.h"

#define SUFFIX ".db"
#define LOCK_SUFFIX "-lock"
#define TMP_PFX ".tmp."
#define DEL_PFX ".del."

lg_err_t lg_job_id_pack(const char *id, uint8_t out[16]){
	if(!id || strlen(id) != LG_JOB_ID_MAX)
		return LG_E_BAD_ARG;
	size_t b = 0;
	for(size_t i = 0; i < LG_JOB_ID_MAX; ){
		if(i == 8 || i == 13 || i == 18 || i == 23){
			if(id[i++] != '-')
				return LG_E_BAD_ARG;
			continue;
		}
		int hi = hexval((unsigned char)id[i]), lo = hexval((unsigned char)id[i + 1]);
		if(hi < 0 || lo < 0)
			return LG_E_BAD_ARG;
		out[b++] = (uint8_t)(hi << 4 | lo);
		i += 2;
	}
	return LG_OK;
}

void lg_job_id_unpack(const uint8_t in[16], char out[LG_JOB_ID_MAX + 1]){
	static const char hex[] = "0123456789abcdef";
	size_t o = 0;
	for(int i = 0; i < 16; i++){
		if(i == 4 || i == 6 || i == 8 || i == 10)
			out[o++] = '-';
		out[o++] = hex[in[i] >> 4];
		out[o++] = hex[in[i] & 15];
	}
	out[o] = 0;
}

lg_err_t lg_job_id_normalize(const char *id, char out[LG_JOB_ID_MAX + 1]){
	uint8_t raw[16];
	lg_err_t r = lg_job_id_pack(id, raw);
	if(r)
		return r;
	lg_job_id_unpack(raw, out);
	return strcmp(out, LG_SYNC_INDEX_ID) ? LG_OK : LG_E_BAD_ARG;
}

int lg_job_id_valid(const char *id){
	char canon[LG_JOB_ID_MAX + 1];
	return !lg_job_id_normalize(id, canon) && !strcmp(id, canon);
}

lg_err_t lg_job_id_check(lg_t *lg, const char *id){
	char canon[LG_JOB_ID_MAX + 1];
	if(!lg_job_id_normalize(id, canon))
		return LG_OK;
	lg_set_error(lg, LG_E_BAD_ARG, "job id must be a UUID");
	return LG_E_BAD_ARG;
}

// record what for code unless the failing call already left a detail for it
static lg_err_t fail(lg_t *lg, lg_err_t c, const char *what){
	return lg_err_note(lg, c, what);
}

#define NAME_CAP 128

// the database name for a job id: "<pfx><id>[.<tag>].db"; a leading "." marks a file that is not a published job
static void name_of(char out[NAME_CAP], const char *pfx, const char *id, const char *tag){
	snprintf(out, NAME_CAP, "%s%s%s%s%s", pfx, id, tag ? "." : "", tag ? tag : "", SUFFIX);
}

static lg_err_t need_dir(lg_t *lg){
	if(lg_get_dir(lg))
		return LG_OK;
	lg_set_error(lg, LG_E_BAD_ARG, "no job directory");
	return LG_E_BAD_ARG;
}

static void uuid7_format(int64_t ms, unsigned seq, const uint8_t rnd[8], char out[LG_JOB_ID_MAX + 1]){
	uint8_t b[16];
	for(int i = 0; i < 6; i++)
		b[i] = (uint64_t)ms >> (40 - 8 * i);
	b[6] = 0x70 | ((seq >> 8) & 0x0f);
	b[7] = seq & 0xff;
	b[8] = 0x80 | (rnd[0] & 0x3f);
	memcpy(b + 9, rnd + 1, 7);
	lg_job_id_unpack(b, out);
}

lg_err_t lg_uuid7_next(lg_uuid7_gen_t *g, int64_t time_us, char out[LG_JOB_ID_MAX + 1]){
	lg_uuid7_gen_t once = { 0, 0 };
	uint8_t r[10];
	if(!g)
		g = &once;
	lg_err_t e = lg_random(r, sizeof r);
	if(e)
		return e;
	int64_t ms = time_us / 1000;
	if(ms > g->ms){
		g->ms = ms;
		g->ctr = ((unsigned)r[0] << 8 | r[1]) & 0x7ff; // the top bit stays clear so a run of ids has room to count
	}else if(++g->ctr > 0xfff){
		g->ms++;
		g->ctr = ((unsigned)r[0] << 8 | r[1]) & 0x7ff;
	}
	uuid7_format(g->ms, g->ctr, r + 2, out);
	return LG_OK;
}

lg_err_t lg_job_new_id(lg_t *lg, char out[LG_JOB_ID_MAX + 1]){
	lg_err_t e = lg_uuid7_next(lg_uuid7_gen(lg), lg_now(lg), out);
	return e ? fail(lg, e, "random source") : LG_OK;
}

// 16 hex digits of randomness, to make a temp or tombstone file name unique
static lg_err_t random_tag(lg_t *lg, char tag[17]){
	uint8_t rnd[8];
	lg_err_t e = lg_random(rnd, sizeof rnd);
	if(e)
		return fail(lg, e, "random source");
	for(int i = 0; i < 8; i++)
		snprintf(tag + 2 * i, 3, "%02x", rnd[i]);
	return LG_OK;
}

struct lg_job_new {
	lg_t *lg;
	lg_graph_t g;
	char id[LG_JOB_ID_MAX + 1], final[NAME_CAP], tmp[NAME_CAP];
};

lg_err_t lg_job_new(lg_t *lg, const char *id, const lg_graph_opts_t *opts, lg_job_new_t **out){
	char gen[LG_JOB_ID_MAX + 1], tag[17];
	lg_err_t r;
	*out = NULL;
	if((r = need_dir(lg)))
		return r;
	if(id){
		if((r = lg_job_id_check(lg, id)))
			return r;
		lg_job_id_normalize(id, gen);
	}else if((r = lg_job_new_id(lg, gen))){
		return r;
	}
	if((r = random_tag(lg, tag)))
		return r;
	lg_job_new_t *nj = calloc(1, sizeof *nj);
	if(!nj)
		return fail(lg, LG_E_NOMEM, "create job");
	nj->lg = lg;
	memcpy(nj->id, gen, sizeof gen);
	name_of(nj->final, "", gen, NULL);
	name_of(nj->tmp, TMP_PFX, gen, tag);
	char path[DB_NS_PATH_MAX];
	if(db_ns_exists(lg, nj->final)){
		free(nj);
		return fail(lg, LG_E_EXISTS, "job exists");
	}
	if((r = db_ns_path(lg, nj->tmp, path, sizeof path)) || (r = lg_graph_open(lg, path, LG_OPEN_CREATE | LG_OPEN_EXCL, opts, &nj->g))){
		db_ns_remove(lg, nj->tmp);
		free(nj);
		return fail(lg, r, "create job file");
	}
	*out = nj;
	return LG_OK;
}

lg_graph_t lg_job_graph(lg_job_new_t *nj){
	return nj->g;
}

lg_err_t lg_job_publish(lg_job_new_t *nj, char *idout){
	lg_graph_close(nj->g);
	lg_err_t r = db_ns_link(nj->lg, nj->tmp, nj->final); // EXISTS if we lost a race to publish the same id
	if(r)
		fail(nj->lg, r, r == LG_E_EXISTS ? "job exists" : "create job");
	db_ns_remove(nj->lg, nj->tmp);
	if(!r && idout)
		memcpy(idout, nj->id, sizeof nj->id);
	free(nj);
	return r;
}

void lg_job_discard(lg_job_new_t *nj){
	if(!nj)
		return;
	lg_graph_close(nj->g);
	db_ns_remove(nj->lg, nj->tmp);
	free(nj);
}

lg_err_t lg_job_open(lg_t *lg, const char *id, unsigned int flags, const lg_graph_opts_t *opts,
                     const lg_creds_t *creds, lg_graph_t *out){
	char canon[LG_JOB_ID_MAX + 1];
	lg_err_t r;
	*out = NULL;
	if((r = need_dir(lg)))
		return r;
	if(lg_job_id_normalize(id, canon))
		return fail(lg, LG_E_NOT_FOUND, "no such job"); // a malformed id cannot name a job
	flags &= ~(LG_OPEN_CREATE | LG_OPEN_EXCL); // opening never creates
	lg_graph_t g;
	char path[DB_NS_PATH_MAX];
	if((r = lg_job_path(lg, path, sizeof path, canon)))
		return fail(lg, r, "job path too long");
	r = lg_graph_open(lg, path, flags, opts, &g);
	if(r)
		return fail(lg, r, "open job");
	if(creds && creds->user){
		lg_graph_txn_t txn;
		if(!(r = lg_graph_txn_begin(g, NULL, LG_RDONLY, &txn))){
			r = lg_graph_access(txn, creds->user, creds->ulen, creds->roles, creds->rlens, creds->nroles, NULL);
			lg_graph_txn_abort(txn);
		}
		if(r){
			lg_graph_close(g);
			return LG_E_FORBIDDEN == r ? fail(lg, LG_E_NOT_FOUND, "no such job") : fail(lg, r, "access check");
		}
	}
	*out = g;
	return LG_OK;
}

lg_err_t lg_job_path(lg_t *lg, char *out, size_t cap, const char *id){
	char canon[LG_JOB_ID_MAX + 1], name[NAME_CAP];
	if(lg_job_id_normalize(id, canon))
		return LG_E_BAD_ARG;
	name_of(name, "", canon, NULL);
	return db_ns_path(lg, name, out, cap);
}

int lg_job_exists(lg_t *lg, const char *id){
	char canon[LG_JOB_ID_MAX + 1], name[NAME_CAP];
	if(lg_job_id_normalize(id, canon))
		return 0;
	name_of(name, "", canon, NULL);
	return db_ns_exists(lg, name);
}

lg_err_t lg_job_sync(lg_t *lg, const char *id){
	char name[NAME_CAP], canon[LG_JOB_ID_MAX + 1];
	lg_err_t r = need_dir(lg);
	if(r)
		return r;
	if(id && !strcmp(id, LG_SYNC_INDEX_ID))
		snprintf(name, sizeof name, "%s", LG_INDEX_FILE);
	else if(lg_job_id_normalize(id, canon))
		return fail(lg, LG_E_BAD_ARG, "job path");
	else
		name_of(name, "", canon, NULL);
	r = db_ns_sync(lg, name);
	return r ? fail(lg, r, LG_E_NOT_FOUND == r ? "no such job" : "sync job") : LG_OK;
}

lg_err_t lg_job_delete(lg_t *lg, const char *id){
	char canon[LG_JOB_ID_MAX + 1], name[NAME_CAP], tomb[NAME_CAP], tag[17];
	lg_err_t r = need_dir(lg);
	if(r)
		return r;
	if(lg_job_id_normalize(id, canon))
		return fail(lg, LG_E_NOT_FOUND, "no such job");
	if((r = random_tag(lg, tag)))
		return r;
	name_of(name, "", canon, NULL);
	name_of(tomb, DEL_PFX, canon, tag);
	// the lock file goes with it: a later job reusing this id must not share a reader table with a deleted one
	if((r = db_ns_rename(lg, name, tomb)))
		return fail(lg, r, "delete job");
	db_ns_remove(lg, tomb);
	return LG_OK;
}

static int cmp_names(const void *a, const void *b){
	return strcmp(*(char *const *)a, *(char *const *)b);
}

struct lg_job_list {
	char **ids;
	size_t n, cap, i;
};

static lg_err_t collect_id(const char *name, void *ud){
	struct lg_job_list *l = ud;
	size_t len = strlen(name), sl = sizeof SUFFIX - 1;
	if(len <= sl || len - sl > LG_JOB_ID_MAX || strcmp(name + len - sl, SUFFIX))
		return LG_OK;
	char id[LG_JOB_ID_MAX + 1];
	memcpy(id, name, len - sl);
	id[len - sl] = 0;
	if(!lg_job_id_valid(id))
		return LG_OK; // hidden temp/tombstone names and strangers
	if(l->n == l->cap){
		char **grown = realloc(l->ids, (l->cap ? l->cap * 2 : 64) * sizeof *l->ids);
		if(!grown)
			return LG_E_NOMEM;
		l->ids = grown;
		l->cap = l->cap ? l->cap * 2 : 64;
	}
	if(!(l->ids[l->n] = strdup(id)))
		return LG_E_NOMEM;
	l->n++;
	return LG_OK;
}

lg_err_t lg_job_list_open(lg_t *lg, lg_job_list_t **out){
	*out = NULL;
	lg_err_t r = need_dir(lg);
	if(r)
		return r;
	lg_job_list_t *l = calloc(1, sizeof *l);
	if(!l)
		return fail(lg, LG_E_NOMEM, "list jobs");
	if((r = db_ns_list(lg, collect_id, l))){
		lg_job_list_close(l);
		return fail(lg, r, "list jobs");
	}
	if(l->n > 1)
		qsort(l->ids, l->n, sizeof *l->ids, cmp_names);
	*out = l;
	return LG_OK;
}

const char *lg_job_list_next(lg_job_list_t *l){
	return l->i < l->n ? l->ids[l->i++] : NULL;
}

void lg_job_list_close(lg_job_list_t *l){
	if(!l)
		return;
	for(size_t i = 0; i < l->n; i++)
		free(l->ids[i]);
	free(l->ids);
	free(l);
}

typedef struct {
	lg_t *lg;
	int64_t now, min_age;
	size_t count;
} sweep_t;

static lg_err_t sweep_one(const char *name, void *ud){
	sweep_t *w = ud;
	int64_t mtime;
	if(strncmp(name, DEL_PFX, sizeof DEL_PFX - 1) && strncmp(name, TMP_PFX, sizeof TMP_PFX - 1))
		return LG_OK;
	if(!db_ns_mtime(w->lg, name, &mtime) && w->now - mtime >= w->min_age && !db_ns_unlink(w->lg, name))
		w->count++;
	return LG_OK;
}

lg_err_t lg_job_sweep(lg_t *lg, int64_t min_age_sec, size_t *removed){
	lg_err_t r = need_dir(lg);
	if(r)
		return r;
	sweep_t w = { lg, lg_now(lg) / 1000000, min_age_sec, 0 };
	if((r = db_ns_list(lg, sweep_one, &w)))
		return fail(lg, r, "open job directory");
	if(removed)
		*removed = w.count;
	return LG_OK;
}
