#ifndef LG_GLUE_H
#define LG_GLUE_H

/*
 * HTTP/JSON glue (layer 2): routes from server/http.h to the lg_req API. The only layer that knows both HTTP and JSON.
 *
 * glue_setup() fills in an http_cfg_t (routes, error body, child hooks, max_body) for http_serve(); the caller keeps
 * the glue_t alive for as long as the server runs. Each forked child creates its own lg_t in child_init.
 */

#include <stddef.h>
#include <stdint.h>
#include <stdio.h>
#include <sys/types.h>

#include "http.h"
#include "lg.h"
#include "crypto.h"
#include "lg_ctx.h"
#include "params.h"
#include "req.h"

#define GLUE_DEFAULT_MAX_DEPTH 64
#define GLUE_DEFAULT_SPOOL_AT  65536
#define GLUE_DEFAULT_MAX_RESTORE ((uint64_t)1 << 30)
#define GLUE_DEFAULT_MAX_WAIT 15 /* seconds a long poll may hold a request, unless the host sets glue_s.max_wait_s */
#define GLUE_DEFAULT_WAIT 5      /* seconds a delta or a claim holds when the request says nothing about wait (at most max_wait_s) */
#define GLUE_NROUTES 128

struct glue_s;
struct glue_call; /* the per-request state of an API route (glue.c) */

/* what a route does with the request body */
enum {
	BODY_NONE,    /* ignored */
	BODY_PARAMS,  /* a JSON object carrying parameters (the query string wins, see params.h) */
	BODY_JSON,    /* a JSON payload handed to the operation */
	BODY_DUMP,    /* a dump document: its own size limit, nesting max_depth + 3, read as far as its header first */
	BODY_EXPORT   /* an lg-export (one JSON array): its own size limit, nesting max_depth + 1 */
};
/* how a route answers */
enum {
	REPLY_STREAM,  /* the answer, streamed (200) */
	REPLY_ARRAY,   /* the answer as one JSON array, a record per line (200) */
	REPLY_JSON,    /* the answer in one body (200) */
	REPLY_EMPTY,   /* none (204) */
	REPLY_CREATED, /* the answer in one body, 201, Location and X-LG-Job of the new job */
	REPLY_CLAIM    /* a streamed task with Location and X-LG-Priority, or 204 when nothing was claimable */
};
/* paging headers a route may set from the request's side results */
#define HDR_MORE   1u /* X-LG-More */
#define HDR_TOTAL  2u /* X-LG-Total, for a summary */
#define HDR_POS    4u /* X-LG-Pos, and X-LG-Cursor when the page has one, for a query */
#define HDR_CURSOR 8u /* X-LG-Cursor alone, for a task list */

/* per-route context: the glue, the parameter table of the route (see params.h) and the one operation it performs */
typedef struct {
	struct glue_s *g;
	const param_spec_t *spec;
	size_t nspec;
	int body;             /* BODY_* */
	lg_op_t op;
	int has_head;         /* a HEAD request runs head_op instead of op (a GET route whose answer is costly to build) */
	lg_op_t head_op;
	int reply;            /* REPLY_* */
	unsigned hdr;         /* HDR_* */
	const char *(*bind)(struct glue_call *, struct glue_s *); /* resolved parameters -> request args; NULL, or the 400 message */
	int unscoped;         /* user and role are not parameters of the route: giving either is a 400 */
} rctx_t;

struct glue_s {
	const char *dir;      /* job directory, must exist */
	uint64_t max_body;    /* bytes; 0 = the server default */
	size_t max_depth;     /* JSON nesting; 0 = GLUE_DEFAULT_MAX_DEPTH, at most 128 */
	uint64_t max_restore;  /* bytes of JSON text accepted by PUT /lg/manage/job/{id}/restore; 0 = GLUE_DEFAULT_MAX_RESTORE */
	uint64_t query_budget; /* entities one query may examine; 0 = LG_QUERY_BUDGET */
	uint64_t query_deadline_ms; /* wall-clock ms one query may run; 0 = LG_QUERY_DEADLINE_MS */
	uint64_t query_max_time_ms; /* wall-clock ms one query answer may stay open, reader waits included; 0 = LG_QUERY_MAX_TIME_MS */
	unsigned max_wait_s;  /* longest a long poll (wait= on a delta or a claim) holds a request, seconds; 0 = long polling off (lgd defaults to GLUE_DEFAULT_MAX_WAIT) */
	size_t spool_at;      /* request bodies past this many jsb bytes go to a temp file; 0 = default */
	lg_log_levels_t log;  /* per subsystem; all error when zeroed */

	unsigned sync;        /* LG_SYNC_LAZY (default is COMMIT=0, so lgd sets this), LG_SYNC_COMMIT or LG_SYNC_NONE */
	int sync_fd;          /* lazy: write end of the syncd pipe (non-blocking), else -1 */
	lg_graph_opts_t opts;    /* passed to every request; glue_setup fills in .sync */
	const lg_crypto_t *crypto; /* NULL: job files are plain. Else every process encrypts the files it opens with this and secret */
	const void *secret;   /* the master secret behind crypto; lgd keeps it for its life, for the children it forks */
	size_t secret_len;

	const char *version;  /* shown on the landing page, e.g. the lgd --version line */
	int no_inspect;           /* 1: do not serve /inspect/ (a build without LG_UI never does) */
	int no_admin;         /* 1: do not serve /admin/ (the pages share the /ui/ files, which stay unless all are off) */
	int no_audit;         /* 1: do not serve /audit/ */
	int no_docs;          /* 1: do not serve /openapi.json and /docs/ (a build without LG_DOCS never does) */
	int inflate;          /* set by glue_setup from cfg->compress: accept gzip/deflate request bodies */

	pid_t master_pid;     /* set by glue_setup: the process whose tree /lg/manage/usage measures */
	int64_t boot_us;      /* set by glue_setup: CLOCK_MONOTONIC microseconds at setup, for the uptime in /lg/status */
	lg_t *lg;             /* per child */
	const http_cfg_t *cfg; /* set by glue_setup: the effective server limits, quoted in the limit reports */
	char limit_what[48];  /* per child: the limit the request in flight hit ("" for none); access_log reports it */
	char limit_text[400];
	struct { char what[48]; int64_t at_ms; unsigned skipped; } limit_seen[8]; /* per child: when each limit was last reported */
	http_route_t routes[GLUE_NROUTES];
	rctx_t rctx[GLUE_NROUTES];
};
typedef struct glue_s glue_t;

/* returns -1 (with a message in *why) when the configuration is unusable */
int glue_setup(glue_t *g, http_cfg_t *cfg, const char **why);

/* one log line on stderr: UTC timestamp, level, subsystem and pid, message. The sink of every lgd process */
void glue_log_line(lg_log_sub sub, lg_log_level level, const char *msg);

/* what the index helper process runs (lgd forks it at startup): lg_index_boot with the server's logging and sync hook.
 * LG_OK, or the error; another process already building the index is not a failure */
lg_err_t glue_index_boot(glue_t *g);

/* Whether the job directory matches the encryption setting (crypto and secret), before anything is served: LG_E_CRYPTO
 * and a message in *why when it does not (plain files and a cipher set, encrypted files and none, a wrong key). Any
 * other result is not a mismatch and is left for requests to report. Run it once, in the master, after glue_setup. */
lg_err_t glue_crypto_check(glue_t *g, const char **why);

/* one line per API route: "METHOD /pattern name:type ... [body]", the parameter tables behind lgd --print-params */
void glue_print_params(FILE *out);

#endif
