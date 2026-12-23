/* Fuzz a JSON dump through the same JSON -> jsb conversion and log-faithful restore as lgd. A rejected document must
 * publish no job. A successful one must dump to a document that restores and dumps identically (apart from the job ID).
 * Each input gets a fresh directory; neither accepted nor refused inputs can contaminate the next one. */
#include "dump.h"
#include "interchange.h"
#include "jbuf.h"
#include "job.h"
#include "value.h"

#define FIRST  "11111111-1111-4111-8111-111111111111"
#define SECOND "22222222-2222-4222-8222-222222222222"

int LLVMFuzzerTestOneInput(const uint8_t *data, size_t n);

static lg_jbuf_t dump_job(lg_t *lg, const char *id, const lg_graph_opts_t *opts){
	lg_dump_t *d = NULL;
	lg_err_t r = lg_dump_open(lg, id, opts, NULL, &d);
	if(r)
		fuzz_fail(lg, "cannot dump restored job", r);
	lg_jbuf_t out = { 0 };
	int more;
	do{
		r = lg_dump_next(d, &out, &more);
		if(r || out.err || out.n > (1u << 20))
			fuzz_fail(lg, "bad or oversized redump", r);
	}while(more);
	lg_dump_free(d);
	if(!out.n)
		fuzz_fail(lg, "empty redump", LG_E_INTERNAL);
	return out;
}

/* Only the first header's job field differs: dump restores times, ids, records and their order. */
static void same_dump(lg_t *lg, const lg_jbuf_t *a, const lg_jbuf_t *b){
	char *ta, *tb;
	size_t na, nb;
	lg_err_t r = lg_value_decode(lg, a->p, a->n, &ta, &na);
	if(r)
		fuzz_fail(lg, "first dump is not a document", r);
	r = lg_value_decode(lg, b->p, b->n, &tb, &nb);
	if(r)
		fuzz_fail(lg, "second dump is not a document", r);
	char *pa = strstr(ta, "\"job\":\""), *pb = strstr(tb, "\"job\":\"");
	if(!pa || !pb || na != nb || strlen(pa + 7) < LG_JOB_ID_MAX || strlen(pb + 7) < LG_JOB_ID_MAX)
		fuzz_fail(lg, "redump missing job id", LG_E_INTERNAL);
	memset(pa + 7, 'x', LG_JOB_ID_MAX);
	memset(pb + 7, 'x', LG_JOB_ID_MAX);
	if(memcmp(ta, tb, na))
		fuzz_fail(lg, "restoring a dump changed its log", LG_E_INTERNAL);
	lg_mem_free(ta);
	lg_mem_free(tb);
}

int LLVMFuzzerTestOneInput(const uint8_t *data, size_t n){
	json_body_t body;
	if(!fuzz_body(data, n, &body))
		return 0;
	char dir[4096];
	fuzz_dir(dir, sizeof dir, "restore");
	lg_t *lg = lg_new();
	if(!lg || lg_set_dir(lg, dir))
		fuzz_fail(lg, "cannot prepare job directory", LG_E_NOMEM);
	lg_graph_opts_t opts = { .sync = LG_SYNC_NONE };
	lg_err_t r = lg_job_restore(lg, FIRST, &opts, body.data, body.len, 0, NULL);
	if(getenv("LG_FUZZ_VERBOSE")){
		const char *msg = "";
		if(r)
			lg_last_error(lg, &msg);
		fprintf(stderr, "restore %s: %s\n", lg_err_name(r), msg);
	}
	if(r){
		if(r != LG_E_BAD_ARG && r != LG_E_RESERVED_KEY && r != LG_E_DIVERGED && r != LG_E_VERSION && r != LG_E_LIMIT && r != LG_E_TOO_LARGE)
			fuzz_fail(lg, "unexpected refusal", r);
		if(lg_job_exists(lg, FIRST))
			fuzz_fail(lg, "refused dump published a job", r);
	}else{
		if(!lg_job_exists(lg, FIRST))
			fuzz_fail(lg, "accepted dump left no job", LG_E_INTERNAL);
		lg_jbuf_t first = dump_job(lg, FIRST, &opts);
		r = lg_job_restore(lg, SECOND, &opts, first.p, first.n, 0, NULL);
		if(r)
			fuzz_fail(lg, "redump cannot be restored", r);
		lg_jbuf_t second = dump_job(lg, SECOND, &opts);
		same_dump(lg, &first, &second);
		lg_jbuf_free(&first);
		lg_jbuf_free(&second);
		if(lg_job_delete(lg, SECOND) || lg_job_delete(lg, FIRST))
			fuzz_fail(lg, "cannot remove accepted jobs", LG_E_INTERNAL);
	}
	if(t_count_files(dir))
		fuzz_fail(lg, "restore left scratch files", LG_E_INTERNAL);
	lg_free(lg);
	t_rmtree(dir);
	json_body_free(&body);
	return 0;
}
