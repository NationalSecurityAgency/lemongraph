/* lgd: the LG HTTP daemon. Flags map onto http_cfg_t and glue_t; see glue/glue.h. */
#define _GNU_SOURCE
#include <errno.h>
#include <fcntl.h>
#include <getopt.h>
#include <limits.h>
#include <signal.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

#include "cipher.h"
#include "glue.h"
#include "syncd.h"
#include "osal.h"

#ifndef LG_LTO
#define LG_LTO 0
#endif
#if LG_LTO
#define LGD_VERSION "lgd (lg) lto=on"
#else
#define LGD_VERSION "lgd (lg) lto=off"
#endif

/* ---- options ----
 * One row per option drives the parser, --help and the environment: LGD_ plus the long name in capitals with dashes as
 * underscores. A value in the environment applies when the command line did not give the option. An option whose id is
 * a letter has that letter as its short form. */
enum {
	O_DIR = 'd', O_LISTEN = 'l', OPT_SYNC = 's', O_LOG = 'L', O_CONNS = 'c', OPT_VERSION = 'V', OPT_HELP = 'h',
	O_MODE = 256, O_UID, O_GID, O_BODY, O_RESTORE, O_DEPTH, O_SPOOL, O_QBUD, O_QDL, O_QMAX, O_IDLE, O_WAIT, O_HDR, O_CORS, O_CRED,
	O_MAXREQ, O_MAXJOB, O_CMOD, O_COPT, O_KFILE, O_KFD,
	OPT_SDELAY, OPT_SMAX, OPT_STHREADS, OPT_COMP, OPT_SERVE, OPT_ROUTES, OPT_PARAMS
};

typedef struct {
	const char *name;
	int id;
	const char *meta; /* the value's name in --help; NULL: the option takes none (and has no environment variable) */
	const char *group;
	const char *help; /* lines separated by \n */
} optdef_t;

#define G_NET "Listening and connections"
#define G_LIM "Limits"
#define G_RESP "Responses"
#define G_SYNC "Durability"
#define G_SURF "Surface"
#define G_ENC "Encryption at rest"
#define G_DIAG "Diagnostics"
#define G_TOOL "Introspection"

static const optdef_t DEFS[] = {
	{ "dir", O_DIR, "DIR", G_NET, "job directory; must exist (default ./lg-data, created if missing)" },
	{ "listen", O_LISTEN, "SPEC", G_NET, "host:port, [v6]:port, unix:/path or fd:N (default 127.0.0.1:8000)" },
	{ "socket-mode", O_MODE, "MODE", G_NET, "permissions (octal) for a unix socket file" },
	{ "allow-uid", O_UID, "UID", G_NET, "unix sockets: accept this peer uid (repeatable)" },
	{ "allow-gid", O_GID, "GID", G_NET, "unix sockets: accept this peer primary gid (repeatable)" },
	{ "conns", O_CONNS, "N", G_NET, "simultaneous connections (default 256)" },
	{ "idle", O_IDLE, "SECONDS", G_NET, "keep-alive idle and read stall limit (default 30, at least 1)" },
	{ "max-wait", O_WAIT, "SECONDS", G_NET, "longest a long poll (wait= on a delta or an adapter claim) holds a request, at most 3600; 0 turns\nlong polling off (default 15). A request that does not say holds for 5 seconds, or this if lower. A waiting\nconnection holds a --conns slot and is shed first when the pool is full" },
	{ "header-timeout", O_HDR, "SECONDS", G_NET, "time allowed from a request's first byte to its full headers (default 10)" },
	{ "max-requests", O_MAXREQ, "N", G_NET, "requests served on one connection before it is closed, 0 for no limit (default 1000)" },

	{ "max-job-size", O_MAXJOB, "BYTES", G_LIM, "largest a job file may grow; a write past it fails with 507 FULL (default: no limit)" },
	{ "max-body", O_BODY, "BYTES", G_LIM, "largest request body (default 67108864)" },
	{ "max-restore", O_RESTORE, "BYTES", G_LIM, "largest JSON text accepted by PUT /lg/manage/job/{id}/restore (default 1073741824)" },
	{ "max-depth", O_DEPTH, "N", G_LIM, "deepest JSON nesting, at most 128 (default 64)" },
	{ "spool-at", O_SPOOL, "BYTES", G_LIM, "request bodies past this many jsb bytes go to a temp file (default 65536)" },
	{ "query-budget", O_QBUD, "N", G_LIM, "entities one query may examine before it stops with LIMIT (default 100000000)" },
	{ "query-deadline", O_QDL, "MS", G_LIM, "wall-clock milliseconds one query may run before it stops with LIMIT (default 300000;\ntime spent waiting for a slow reader does not count)" },
	{ "query-max-time", O_QMAX, "MS", G_LIM, "wall-clock milliseconds one query answer may stay open, waiting for a slow reader\nincluded, before it ends with LIMIT or, mid-write, is cut off (default 3600000)" },

	{ "compress", OPT_COMP, "BOOL", G_RESP, "gzip/deflate for responses (Accept-Encoding) and request bodies (Content-Encoding);\ndefault on" },
	{ "cors-origin", O_CORS, "ORIGIN", G_RESP, "allowed CORS origin (repeatable; * for any)" },
	{ "cors-credentials", O_CRED, "BOOL", G_RESP, "allow credentials (default off; not with *)" },

	{ "sync", OPT_SYNC, "MODE", G_SYNC, "lazy (default): jobs are written without syncing and a helper process flushes them\nafter a quiet period; commit: sync every commit; none: never sync" },
	{ "sync-delay", OPT_SDELAY, "MS", G_SYNC, "lazy: flush a job after this long without writes (default 5000)" },
	{ "sync-max", OPT_SMAX, "MS", G_SYNC, "lazy: flush a job at most this long after its first unflushed write (default 15000)" },
	{ "sync-threads", OPT_STHREADS, "N", G_SYNC, "lazy: flushing threads (default 8)" },

	{ "crypto-module", O_CMOD, "PATH", G_ENC, "encrypt the job files with this cipher plugin (a shared object), or builtin for the one\nlinked in (Monocypher unless made with ENCRYPT=), which --key-file or --key-fd use when\nthis is not given. All files in --dir must be encrypted with the same key and cipher, or none" },
	{ "crypto-options", O_COPT, "TEXT", G_ENC, "options for the plugin, as it documents them (for example cipher=chacha20-poly1305,label=prod)" },
	{ "key-file", O_KFILE, "PATH", G_ENC, "file holding the secret: raw bytes, 16 to 4096, one trailing newline removed (for example\n32 random bytes, not a passphrase); keep it readable by the lgd user only. The secret is never taken from\nthe environment" },
	{ "key-fd", O_KFD, "N", G_ENC, "read the secret from this open descriptor until end of file, then close it" },


	{ "serve", OPT_SERVE, "LIST", G_SURF, "the built-in pages and docs to serve, comma separated: inspect (/inspect/), admin (/admin/), audit (/audit/),\ndocs (/openapi.json and /docs/); all (default) or none. Only those listed are served" },

	{ "log", O_LOG, "SPEC", G_DIAG, "error, warn, info or debug (default warn), for everything or for one subsystem as\nSUBSYSTEM=LEVEL, comma separated: info,sync=warn,index=debug. Subsystems: http (info logs\neach request), sync, index, db" },
	{ "version", OPT_VERSION, NULL, G_DIAG, "print the build configuration and exit" },
	{ "help", OPT_HELP, NULL, G_DIAG, "this text" },

	{ "print-routes", OPT_ROUTES, NULL, G_TOOL, "print the route table (METHOD pattern per line) and exit" },
	{ "print-params", OPT_PARAMS, NULL, G_TOOL, "print each API route's parameters (METHOD pattern name:type ... [body]) and exit" },
};
#define NDEFS (sizeof DEFS / sizeof *DEFS)

static void env_name(char *buf, size_t n, const char *name){
	size_t i = (size_t)snprintf(buf, n, "LGD_");
	for(; *name && i + 1 < n; name++)
		buf[i++] = *name == '-' ? '_' : (char)(*name >= 'a' && *name <= 'z' ? *name - 32 : *name);
	buf[i] = 0;
}

static void usage(FILE *f){
	fputs("usage: lgd [options]\n\nWith no options, lgd serves on 127.0.0.1:8000 and keeps its jobs in ./lg-data.\n\n"
	      "Every option that takes a value can also be set in the environment, as LGD_ and the long name in capitals with\n"
	      "dashes as underscores (LGD_DIR, LGD_SYNC_DELAY); the command line wins. The repeatable options take a comma\n"
	      "separated list there. A BOOL is on or off (also true, false, 1, 0).\n", f);
	const char *group = "";
	for(size_t i = 0; i < NDEFS; i++){
		const optdef_t *d = &DEFS[i];
		if(strcmp(group, d->group)){
			fprintf(f, "\n%s:\n", d->group);
			group = d->group;
		}
		char left[64];
		if(d->id < 256)
			snprintf(left, sizeof left, "-%c, --%s%s%s", d->id, d->name, d->meta ? " " : "", d->meta ? d->meta : "");
		else
			snprintf(left, sizeof left, "    --%s%s%s", d->name, d->meta ? " " : "", d->meta ? d->meta : "");
		int col = fprintf(f, "  %s", left);
		const char *line = d->help;
		for(int first = 1; *line; first = 0){
			const char *nl = strchr(line, '\n');
			int n = nl ? (int)(nl - line) : (int)strlen(line);
			if(first && col > 26)
				fputc('\n', f), col = 0;
			fprintf(f, "%*s%.*s", first ? 28 - col : 28, "", n, line);
			line += n + (nl ? 1 : 0);
			if(!*line && d->meta){
				char env[64];
				env_name(env, sizeof env, d->name);
				fprintf(f, "  [%s]", env);
			}
			fputc('\n', f);
		}
	}
}

/* ---- the sync helper process ---- */
static struct {
	syncd_cfg_t cfg;
	int pipe_w;
	pid_t pid;
	time_t last_spawn;
	lg_log_levels_t log;
	pid_t index_pid; /* the startup index helper, until it has been reaped */
	int listen_fd; /* the server's listener: a helper must not keep it open */
} sd = { .pipe_w = -1, .listen_fd = -1 };

static void master_logf(lg_log_sub sub, lg_log_level level, const char *fmt, ...) __attribute__((format(printf, 3, 4)));
static void master_logf(lg_log_sub sub, lg_log_level level, const char *fmt, ...){
	if(level > sd.log.max[sub])
		return;
	char m[PATH_MAX + 128];
	va_list ap;
	va_start(ap, fmt);
	vsnprintf(m, sizeof m, fmt, ap);
	va_end(ap);
	glue_log_line(sub, level, m);
}

static void sd_log(void *ud, lg_log_level level, const char *msg){
	(void)ud;
	master_logf(LG_SUB_SYNC, level, "%s", msg);
}

static int sd_spawn(void){
	pid_t pid = fork();
	if(pid < 0)
		return -1;
	if(pid == 0){
		/* the master owns shutdown: this process leaves when the pipe closes, after flushing what is queued */
		signal(SIGTERM, SIG_IGN);
		signal(SIGINT, SIG_IGN);
		signal(SIGCHLD, SIG_DFL);
		signal(SIGPIPE, SIG_IGN);
		close(sd.pipe_w);
		close(sd.listen_fd);
		lg_err_t r = syncd_run(&sd.cfg);
		_exit(r ? 1 : 0);
	}
	sd.pid = pid;
	sd.last_spawn = time(NULL);
	return 0;
}

static void sd_tick(void *ud){
	(void)ud;
	if(sd.pid > 0){
		int st;
		pid_t r = waitpid(sd.pid, &st, WNOHANG);
		if(r != sd.pid)
			return;
		master_logf(LG_SUB_SYNC, LG_LOG_WARN, "syncd exited unexpectedly (status %d); restarting", st);
		sd.pid = 0;
	}
	if(sd.last_spawn == time(NULL))
		return; /* at most one restart per second */
	if(sd_spawn())
		master_logf(LG_SUB_SYNC, LG_LOG_ERROR, "cannot restart syncd: %s", strerror(errno));
}

/* The index is checked against the job files by a process of its own, once, before any request is served, so that no
 * request pays for it (requests in the meantime use the index if it was complete, else scan the directory). */
static int ix_spawn(glue_t *g){
	pid_t pid = fork();
	if(pid < 0)
		return -1;
	if(pid == 0){
		close(sd.listen_fd);
		_exit(glue_index_boot(g) ? 1 : 0);
	}
	sd.index_pid = pid;
	return 0;
}

static void ix_tick(void){
	if(sd.index_pid <= 0)
		return;
	int st;
	if(waitpid(sd.index_pid, &st, WNOHANG) != sd.index_pid)
		return;
	sd.index_pid = 0;
	if(!WIFEXITED(st) || WEXITSTATUS(st))
		master_logf(LG_SUB_INDEX, LG_LOG_WARN, "the job index helper ended abnormally (status %d)", st);
}


static void sd_stop(void *ud){
	(void)ud;
	/* every child is gone, so closing our end is EOF for syncd: it drains and exits */
	close(sd.pipe_w);
	sd.pipe_w = -1;
	while(sd.pid > 0){
		int st;
		pid_t r = waitpid(sd.pid, &st, 0);
		if(r == sd.pid || (r < 0 && errno != EINTR))
			break;
	}
}

static void master_tick(void *ud){
	if(sd.pipe_w >= 0)
		sd_tick(ud);
	ix_tick();
}

static void pool_report(void *ud, const http_pool_report_t *r){
	(void)ud;
	master_logf(LG_SUB_HTTP, LG_LOG_WARN, "connection pool full: %u turned away and %u asked to leave (%u idle, %u busy) in the last %d s (limit %d, see --conns)",
	            r->rejected, r->evicted_idle + r->evicted_busy, r->evicted_idle, r->evicted_busy, (r->window_ms + 500) / 1000, r->max_conns);
}

static void master_stop(void *ud){
	if(sd.index_pid > 0){ /* still at it: the index stays incomplete and the next start carries on */
		kill(sd.index_pid, SIGTERM);
		while(waitpid(sd.index_pid, NULL, 0) < 0 && errno == EINTR)
			;
		sd.index_pid = 0;
	}
	if(sd.pipe_w >= 0)
		sd_stop(ud);
}

static void *grow(void *p, size_t n, size_t size){
	p = realloc(p, n * size);
	if(!p){
		fprintf(stderr, "lgd: out of memory\n");
		exit(2);
	}
	return p;
}

static unsigned long num(const char *flag, const char *s, unsigned long max, int base){
	char *end;
	errno = 0;
	unsigned long v = strtoul(s, &end, base);
	if(!*s || *end || errno || v > max || *s == '-'){
		fprintf(stderr, "lgd: bad value for %s: %s\n", flag, s);
		exit(2);
	}
	return v;
}

static int parse_bool(const char *src, const char *s, int *out){
	if(!strcmp(s, "on") || !strcmp(s, "true") || !strcmp(s, "1"))
		*out = 1;
	else if(!strcmp(s, "off") || !strcmp(s, "false") || !strcmp(s, "0"))
		*out = 0;
	else{
		fprintf(stderr, "lgd: bad value for %s: %s (on or off)\n", src, s);
		return -1;
	}
	return 0;
}

typedef struct {
	http_cfg_t *cfg;
	glue_t *g;
	const char **origins;
	size_t norigins;
	uid_t *uids;
	gid_t *gids;
	size_t nuids, ngids;
	int print_routes, print_params;
	const char *crypto_module, *crypto_options, *key_file;
	int key_fd;
} opts_t;

/* One option's value, from the command line or the environment; src names where it came from, for the error. 0, or -1
 * with the reason already printed. */
static int apply(opts_t *o, int id, const char *v, const char *src){
	http_cfg_t *cfg = o->cfg;
	glue_t *g = o->g;
	int b;
	switch(id){
	case O_DIR: g->dir = v; break;
	case O_LISTEN: cfg->listen = v; break;
	case O_MODE: cfg->socket_mode = (unsigned)num(src, v, 07777, 8); break;
	case O_UID:
		o->uids = grow(o->uids, o->nuids + 1, sizeof *o->uids);
		o->uids[o->nuids++] = (uid_t)num(src, v, UINT_MAX - 1, 10);
		break;
	case O_GID:
		o->gids = grow(o->gids, o->ngids + 1, sizeof *o->gids);
		o->gids[o->ngids++] = (gid_t)num(src, v, UINT_MAX - 1, 10);
		break;
	case O_BODY: g->max_body = num(src, v, ULONG_MAX, 10); break;
	case O_MAXREQ: cfg->max_requests = (unsigned)num(src, v, UINT_MAX, 10); break;
	case O_MAXJOB: g->opts.max_size = (size_t)num(src, v, SIZE_MAX / 2, 10); break;
	case O_CMOD: o->crypto_module = v; break;
	case O_COPT: o->crypto_options = v; break;
	case O_KFILE: o->key_file = v; break;
	case O_KFD: o->key_fd = (int)num(src, v, INT_MAX, 10); break;
	case O_RESTORE: g->max_restore = num(src, v, ULONG_MAX, 10); break;
	case O_DEPTH: g->max_depth = num(src, v, 128, 10); break;
	case O_QBUD: g->query_budget = num(src, v, ULONG_MAX, 10); break;
	case O_QDL: g->query_deadline_ms = num(src, v, ULONG_MAX, 10); break;
	case O_QMAX: g->query_max_time_ms = num(src, v, ULONG_MAX, 10); break;
	case O_SPOOL: g->spool_at = num(src, v, SIZE_MAX / 2, 10); break;
	case O_HDR: cfg->header_ms = (int)num(src, v, INT_MAX / 1000, 10) * 1000; if(!cfg->header_ms) cfg->header_ms = 1; break;
	case O_IDLE: cfg->idle_ms = (int)num(src, v, INT_MAX / 1000, 10) * 1000; if(!cfg->idle_ms) cfg->idle_ms = 1000; break;
	case O_WAIT: g->max_wait_s = (unsigned)num(src, v, 3600, 10); break;
	case O_CONNS: cfg->max_conns = (int)num(src, v, 100000, 10); break;
	case O_CORS:
		o->origins = grow(o->origins, o->norigins + 1, sizeof *o->origins);
		o->origins[o->norigins++] = v;
		break;
	case O_CRED:
		if(parse_bool(src, v, &b))
			return -1;
		cfg->cors.credentials = b;
		break;
	case OPT_SYNC:
		if(!strcmp(v, "lazy")) g->sync = LG_SYNC_LAZY;
		else if(!strcmp(v, "commit")) g->sync = LG_SYNC_COMMIT;
		else if(!strcmp(v, "none")) g->sync = LG_SYNC_NONE;
		else{
			fprintf(stderr, "lgd: bad value for %s: %s (lazy, commit or none)\n", src, v);
			return -1;
		}
		break;
	case OPT_SDELAY: sd.cfg.quiet_ms = (int64_t)num(src, v, 86400000, 10); if(!sd.cfg.quiet_ms) sd.cfg.quiet_ms = 1; break;
	case OPT_SMAX: sd.cfg.max_ms = (int64_t)num(src, v, 86400000, 10); if(!sd.cfg.max_ms) sd.cfg.max_ms = 1; break;
	case OPT_STHREADS: sd.cfg.threads = (unsigned)num(src, v, SYNCD_MAX_THREADS, 10); break;
	case OPT_COMP:
		if(parse_bool(src, v, &b))
			return -1;
		cfg->compress = b;
		break;
	case OPT_SERVE: {
		static const char *const names[] = { "inspect", "admin", "audit", "docs" };
		int *off[] = { &g->no_inspect, &g->no_admin, &g->no_audit, &g->no_docs };
		char *list = strdup(v), *save = NULL;
		if(!list){
			fprintf(stderr, "lgd: out of memory\n");
			return -1;
		}
		if(!*v){
			fprintf(stderr, "lgd: bad value for %s: empty (inspect, admin, audit, docs, all or none, comma separated)\n", src);
			free(list);
			return -1;
		}
		for(size_t i = 0; i < 4; i++)
			*off[i] = 1;
		for(char *tok = strtok_r(list, ",", &save); tok; tok = strtok_r(NULL, ",", &save)){
			int ok = !strcmp(tok, "none");
			for(size_t i = 0; i < 4; i++)
				if(!strcmp(tok, "all") || !strcmp(tok, names[i]))
					*off[i] = 0, ok = 1;
			if(!ok){
				fprintf(stderr, "lgd: bad value for %s: %s (inspect, admin, audit, docs, all or none, comma separated)\n", src, tok);
				free(list);
				return -1;
			}
		}
		free(list);
		break;
	}
	case O_LOG:
		if(lg_log_parse(v, &g->log)){
			fprintf(stderr, "lgd: bad value for %s: %s (LEVEL or SUBSYSTEM=LEVEL, comma separated; see --help)\n", src, v);
			return -1;
		}
		break;
	case OPT_ROUTES: o->print_routes = 1; break;
	case OPT_PARAMS: o->print_params = 1; break;
	}
	return 0;
}

/* The cipher and the secret, loaded before anything is forked: children inherit both. 0, or -1 with the reason printed. */
static int crypto_setup(const opts_t *o, glue_t *g){
	char err[512];
	if(!o->crypto_module && !o->key_file && o->key_fd < 0 && !o->crypto_options)
		return 0;
	const char *module = o->crypto_module;
	if(!module && lgd_crypto_has_builtin())
		module = "builtin";
	if(!module || (!o->key_file && o->key_fd < 0)){
		fprintf(stderr, lgd_crypto_has_builtin() ? "lgd: encryption needs one of --key-file and --key-fd\n" :
		                                           "lgd: encryption needs --crypto-module and one of --key-file and --key-fd\n");
		return -1;
	}
	if(o->key_file && o->key_fd >= 0){
		fprintf(stderr, "lgd: give --key-file or --key-fd, not both\n");
		return -1;
	}
	unsigned char *secret;
	size_t len;
	if(lgd_secret_read(o->key_file, o->key_fd, &secret, &len, err, sizeof err) ||
	   lgd_crypto_load(module, o->crypto_options, &g->crypto, err, sizeof err)){
		fprintf(stderr, "lgd: %s\n", err);
		return -1;
	}
	g->secret = secret;
	g->secret_len = len;
	osal_no_dump(); /* no core file and, where the system allows, no ptrace of a process that holds the secret */
	return 0;
}

/* lgd works from inside the job directory, so the spool directory is made absolute to keep meaning what the operator typed */
static const char *pin_tmpdir(void){
	const char *tmp = getenv("TMPDIR");
	if(!tmp || !*tmp || *tmp == '/')
		return NULL;
	char cwd[PATH_MAX], abs[PATH_MAX];
	if(!getcwd(cwd, sizeof cwd))
		return "cannot find the working directory";
	if((size_t)snprintf(abs, sizeof abs, "%s/%s", cwd, tmp) >= sizeof abs || setenv("TMPDIR", abs, 1))
		return "cannot make TMPDIR absolute";
	return NULL;
}

static int give_up(char *sock_path){
	close(sd.listen_fd);
	if(sock_path)
		unlink(sock_path);
	free(sock_path);
	return 1;
}

int main(int argc, char **argv){
	http_cfg_t cfg;
	http_cfg_defaults(&cfg);
	glue_t g = { .sync = LG_SYNC_LAZY, .sync_fd = -1, .max_wait_s = GLUE_DEFAULT_MAX_WAIT, .version = LGD_VERSION };
	cfg.compress = 1;
	for(size_t i = 0; i < LG_SUBS; i++)
		g.log.max[i] = LG_LOG_WARN;
	opts_t o = { .cfg = &cfg, .g = &g, .key_fd = -1 };

	struct option lo[NDEFS + 1] = { { 0 } };
	char shorts[NDEFS * 2 + 1] = "";
	unsigned char seen[NDEFS] = { 0 };
	for(size_t i = 0; i < NDEFS; i++){
		lo[i] = (struct option){ DEFS[i].name, DEFS[i].meta ? 1 : 0, 0, DEFS[i].id };
		if(DEFS[i].id < 256){
			char *e = shorts + strlen(shorts);
			e[0] = (char)DEFS[i].id;
			e[1] = DEFS[i].meta ? ':' : 0;
			e[2] = 0;
		}
	}
	int c;
	while((c = getopt_long(argc, argv, shorts, lo, NULL)) != -1){
		size_t i = 0;
		while(i < NDEFS && DEFS[i].id != c)
			i++;
		if(i == NDEFS){
			usage(stderr);
			return 2;
		}
		if(c == OPT_HELP){
			usage(stdout);
			return 0;
		}
		if(c == OPT_VERSION){
			printf("%s\n", LGD_VERSION);
			return 0;
		}
		char src[64];
		snprintf(src, sizeof src, "--%s", DEFS[i].name);
		seen[i] = 1;
		if(apply(&o, c, optarg, src))
			return 2;
	}
	for(size_t i = 0; i < NDEFS; i++){
		char env[64];
		env_name(env, sizeof env, DEFS[i].name);
		const char *v = DEFS[i].meta && !seen[i] ? getenv(env) : NULL;
		if(!v || !*v)
			continue;
		if(DEFS[i].id != O_UID && DEFS[i].id != O_GID && DEFS[i].id != O_CORS){
			if(apply(&o, DEFS[i].id, v, env))
				return 2;
			continue;
		}
		char *list = strdup(v), *save = NULL; /* kept: the origins point into it */
		if(!list){
			fprintf(stderr, "lgd: out of memory\n");
			return 2;
		}
		for(char *tok = strtok_r(list, ",", &save); tok; tok = strtok_r(NULL, ",", &save))
			if(apply(&o, DEFS[i].id, tok, env))
				return 2;
	}
	if(optind != argc){
		usage(stderr);
		return 2;
	}
	if(!g.dir && (o.print_routes || o.print_params))
		g.dir = "."; // setup only needs a directory to exist; printing must not create one
	else if(!g.dir){
		g.dir = "lg-data";
		if(mkdir(g.dir, 0770) && errno != EEXIST){
			fprintf(stderr, "lgd: cannot create %s: %s (give --dir DIR to use another directory)\n", g.dir, strerror(errno));
			return 2;
		}
	}
	cfg.cors.origins = (const char *const *)o.origins;
	cfg.cors.norigins = o.norigins;
	cfg.allow_uids = o.uids;
	cfg.nuids = o.nuids;
	cfg.allow_gids = o.gids;
	cfg.ngids = o.ngids;

	const char *why;
	if(crypto_setup(&o, &g))
		return 2;
	if(glue_setup(&g, &cfg, &why)){
		fprintf(stderr, "lgd: %s\n", why);
		return 2;
	}
	if(o.print_params){
		glue_print_params(stdout);
		return 0;
	}
	if(o.print_routes){
		for(size_t i = 0; i < cfg.nroutes; i++)
			printf("%s %s\n", cfg.routes[i].method, cfg.routes[i].pattern);
		return 0;
	}
	if(glue_crypto_check(&g, &why)){
		fprintf(stderr, "lgd: %s\n", why);
		return 1;
	}
	const char *jobs = g.dir;
	/* bound before entering the job directory, so a relative unix: path resolves where the operator meant it, and a bad
	 * one stops lgd before any helper starts */
	char *sock_path = NULL;
	if((sd.listen_fd = http_listen(cfg.listen, cfg.socket_mode, &sock_path)) < 0){
		fprintf(stderr, "lgd: cannot serve on %s: %s\n", cfg.listen, strerror(errno));
		return 1;
	}
	if((why = pin_tmpdir())){
		fprintf(stderr, "lgd: %s\n", why);
		return give_up(sock_path);
	}
	if(chdir(g.dir)){
		fprintf(stderr, "lgd: cannot enter %s: %s\n", g.dir, strerror(errno));
		return give_up(sock_path);
	}
	g.dir = "."; // the library uses the path as given, so a short relative one is enough once we are inside
	sd.log = g.log;
	if(g.sync == LG_SYNC_LAZY){
		int fds[2];
		if(pipe(fds)){
			fprintf(stderr, "lgd: pipe: %s\n", strerror(errno));
			return give_up(sock_path);
		}
		fcntl(fds[1], F_SETFL, fcntl(fds[1], F_GETFL) | O_NONBLOCK);
		sd.pipe_w = g.sync_fd = fds[1];
		sd.cfg.dir = g.dir;
		sd.cfg.fd = fds[0];
		sd.cfg.log = sd_log;
		/* forked before the server runs anything, so no LMDB environment is open here */
		if(sd_spawn()){
			fprintf(stderr, "lgd: cannot start syncd: %s\n", strerror(errno));
			return give_up(sock_path);
		}
	}
	if(ix_spawn(&g))
		fprintf(stderr, "lgd: cannot start the job index helper: %s; the index is built by the first request\n", strerror(errno));
	cfg.master_tick = master_tick;
	cfg.master_stop = master_stop;
	cfg.pool_report = pool_report;
	master_logf(LG_SUB_HTTP, LG_LOG_INFO, "starting on %s, jobs in %s%s%s", cfg.listen, jobs, g.crypto ? ", encrypted with " : "", g.crypto ? g.crypto->name : "");
	if(isatty(STDERR_FILENO) && cfg.listen && strncmp(cfg.listen, "unix:", 5) && strncmp(cfg.listen, "fd:", 3)){
		fprintf(stderr, "\nlgd is serving http://%s/\n", cfg.listen);
#ifdef LG_DOCS
		if(!g.no_docs)
			fprintf(stderr, "  API docs  http://%s/docs/\n", cfg.listen);
#endif
#ifdef LG_UI
		if(!g.no_admin)
			fprintf(stderr, "  admin     http://%s/admin/\n", cfg.listen);
		if(!g.no_audit)
			fprintf(stderr, "  audit     http://%s/audit/\n", cfg.listen);
		if(!g.no_inspect)
			fprintf(stderr, "  inspect   http://%s/inspect/\n", cfg.listen);
#endif
		fputc('\n', stderr);
	}
	int serving = http_serve_on(&cfg, sd.listen_fd, sock_path);
	if(serving){
		fprintf(stderr, "lgd: cannot serve on %s: %s\n", cfg.listen, strerror(errno));
		if(sd.index_pid > 0)
			kill(sd.index_pid, SIGTERM);
		return 1;
	}
	return 0;
}
