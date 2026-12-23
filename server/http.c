#define _GNU_SOURCE
#include <errno.h>
#include <fcntl.h>
#include <netdb.h>
#include <poll.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include <sys/mman.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <sys/uio.h>
#include <sys/un.h>
#include <sys/wait.h>
#include <time.h>
#include <limits.h>
#include <unistd.h>

#include "ascii.h"
#include "osal.h"
#include "http.h"
#include "zc.h"
#include "mono.h"

#define MAX_PARAMS 8
#ifndef MSG_NOSIGNAL
#define MSG_NOSIGNAL 0 /* the master, the only caller, ignores SIGPIPE anyway */
#endif
#define SLICE_MS 200
#define OBUF 8192

/* the one global: set by SIGTERM/SIGINT in the master and in children */
static volatile sig_atomic_t g_stop;
static void on_stop(int sig){ (void)sig; g_stop = 1; }
static void on_chld(int sig){ (void)sig; }

/* ------------------------------------------------------------------ helpers */

const char *http_reason(int s){
	switch(s){
	case 100: return "Continue";
	case 200: return "OK";
	case 201: return "Created";
	case 202: return "Accepted";
	case 204: return "No Content";
	case 206: return "Partial Content";
	case 301: return "Moved Permanently";
	case 302: return "Found";
	case 303: return "See Other";
	case 304: return "Not Modified";
	case 307: return "Temporary Redirect";
	case 308: return "Permanent Redirect";
	case 400: return "Bad Request";
	case 401: return "Unauthorized";
	case 403: return "Forbidden";
	case 404: return "Not Found";
	case 405: return "Method Not Allowed";
	case 406: return "Not Acceptable";
	case 408: return "Request Timeout";
	case 409: return "Conflict";
	case 410: return "Gone";
	case 411: return "Length Required";
	case 412: return "Precondition Failed";
	case 413: return "Content Too Large";
	case 414: return "URI Too Long";
	case 415: return "Unsupported Media Type";
	case 416: return "Range Not Satisfiable";
	case 417: return "Expectation Failed";
	case 418: return "I'm a teapot";
	case 421: return "Misdirected Request";
	case 422: return "Unprocessable Content";
	case 429: return "Too Many Requests";
	case 431: return "Request Header Fields Too Large";
	case 500: return "Internal Server Error";
	case 501: return "Not Implemented";
	case 502: return "Bad Gateway";
	case 503: return "Service Unavailable";
	case 504: return "Gateway Timeout";
	case 505: return "HTTP Version Not Supported";
	case 507: return "Insufficient Storage";
	default: return s < 200 ? "Informational" : s < 300 ? "Success" : s < 400 ? "Redirect" : s < 500 ? "Client Error" : "Server Error";
	}
}

ssize_t http_unescape(char *dst, const char *src, size_t n, int plus){
	size_t o = 0;
	for(size_t i = 0; i < n; i++){
		int c = (unsigned char)src[i];
		if(c == '%'){
			int h, l;
			if(i + 2 >= n)
				return -1;
			if((h = hexval(src[i + 1])) < 0 || (l = hexval(src[i + 2])) < 0)
				return -1;
			c = h * 16 + l;
			i += 2;
		}else if(plus && c == '+'){
			c = ' ';
		}
		if(!c)
			return -1;
		dst[o++] = (char)c;
	}
	dst[o] = 0;
	return (ssize_t)o;
}

static int escapes_ok(const char *s, size_t n){
	for(size_t i = 0; i < n; i++)
		if(s[i] == '%'){
			if(i + 2 >= n || hexval(s[i + 1]) < 0 || hexval(s[i + 2]) < 0)
				return 0;
			if(s[i + 1] == '0' && s[i + 2] == '0')
				return 0;
			i += 2;
		}
	return 1;
}

static int is_tchar(int c){
	if((c >= '0' && c <= '9') || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z'))
		return 1;
	return c && strchr("!#$%&'*+-.^_`|~", c) != NULL;
}

typedef struct { char *p; size_t n, cap; } sb_t;

static int sb_put(sb_t *b, const void *d, size_t n){
	if(b->n + n + 1 > b->cap){
		size_t nc = b->cap ? b->cap * 2 : 256;
		while(nc < b->n + n + 1)
			nc *= 2;
		char *p = realloc(b->p, nc);
		if(!p)
			return -1;
		b->p = p;
		b->cap = nc;
	}
	memcpy(b->p + b->n, d, n);
	b->n += n;
	b->p[b->n] = 0;
	return 0;
}
static int sb_str(sb_t *b, const char *s){ return sb_put(b, s, strlen(s)); }
/* "name: value\r\n" */
static int sb_hdr(sb_t *b, const char *name, const char *value){
	return sb_str(b, name) || sb_str(b, ": ") || sb_str(b, value) || sb_str(b, "\r\n");
}
static void sb_free(sb_t *b){ free(b->p); *b = (sb_t){ 0 }; }

/* ------------------------------------------------------------------ config */

/* the compiled-in defaults: http_cfg_defaults copies them, and prep_cfg puts them in for the limits left unset */
static const http_cfg_t cfg_defaults = {
	.listen = "127.0.0.1:8000",
	.max_conns = 256,
	.retry_after = 1,
	.idle_ms = 30000,
	.header_ms = 10000,
	.write_ms = 30000,
	.grace_ms = 5000,
	.pool_report_ms = 10000,
	.max_requests = 1000,
	.max_header_bytes = HTTP_MAX_HEADER_BYTES,
	.max_headers = HTTP_MAX_HEADERS,
	.max_url = HTTP_MAX_URL,
	.max_body = (uint64_t)64 << 20,
	.compress_min = HTTP_COMPRESS_MIN,
	.compress_level = HTTP_COMPRESS_LEVEL,
	.cors = { .max_age = HTTP_CORS_MAX_AGE },
};

void http_cfg_defaults(http_cfg_t *c){ *c = cfg_defaults; }

static const char *default_error_body(int status, const char *msg, char *buf, size_t cap, size_t *len){
	int n = snprintf(buf, cap, "%d %s\n", status, msg && *msg ? msg : http_reason(status));
	*len = n < 0 ? 0 : (size_t)n >= cap ? cap - 1 : (size_t)n;
	return "text/plain; charset=utf-8";
}

static const char *format_error(const http_cfg_t *cfg, int status, const char *msg, char *buf, size_t cap, size_t *len){
	if(cfg->error_body)
		return cfg->error_body(status, msg, buf, cap, len, cfg->ud);
	return default_error_body(status, msg, buf, cap, len);
}

/* returns the Access-Control-Allow-Origin value to send for `origin`, or NULL */
static const char *cors_match(const http_cors_t *c, const char *origin){
	if(!origin || !c->norigins)
		return NULL;
	for(size_t i = 0; i < c->norigins; i++){
		if(!strcmp(c->origins[i], "*"))
			return "*";
		if(!strcmp(c->origins[i], origin))
			return c->origins[i];
	}
	return NULL;
}

/* the CORS headers of a response to an allowed origin (the value cors_match gave) */
static int cors_headers(sb_t *h, const http_cors_t *c, const char *origin){
	return sb_hdr(h, "Access-Control-Allow-Origin", origin) || (strcmp(origin, "*") && sb_str(h, "Vary: Origin\r\n")) ||
	       (c->credentials && sb_str(h, "Access-Control-Allow-Credentials: true\r\n")) ||
	       (c->expose_headers && sb_hdr(h, "Access-Control-Expose-Headers", c->expose_headers));
}

/* ------------------------------------------------------------------ listener */

/* the unlink target is recorded absolute so a later chdir cannot redirect it */
static char *abs_path(const char *p){
	if(*p == '/')
		return strdup(p);
	char cwd[PATH_MAX];
	if(!getcwd(cwd, sizeof cwd))
		return NULL;
	size_t n = strlen(cwd) + strlen(p) + 2;
	char *r = malloc(n);
	if(r)
		snprintf(r, n, "%s/%s", cwd, p);
	return r;
}

int http_listen(const char *spec, unsigned mode, char **unlink_path){
	int fd = -1;
	if(unlink_path)
		*unlink_path = NULL;
	if(!spec){
		errno = EINVAL;
		return -1;
	}
	if(!strncmp(spec, "fd:", 3)){
		char *end;
		long n = strtol(spec + 3, &end, 10);
		int type = 0;
		socklen_t tl = sizeof type;
		if(*end || end == spec + 3 || n < 0 || n > INT_MAX || getsockopt((int)n, SOL_SOCKET, SO_TYPE, &type, &tl) < 0)
			return errno = EBADF, -1;
		/* a socket already listening keeps its backlog; where SO_ACCEPTCONN cannot be read (macOS), listen() is called
		 * anyway, which on a listening socket only sets the backlog again */
		int acc = 0;
		socklen_t al = sizeof acc;
		if(getsockopt((int)n, SOL_SOCKET, SO_ACCEPTCONN, &acc, &al) < 0)
			acc = 0;
		if(!acc && listen((int)n, 128) < 0)
			return -1;
		return (int)n;
	}
	if(!strncmp(spec, "unix:", 5)){
		const char *path = spec + 5;
		struct sockaddr_un sa;
		memset(&sa, 0, sizeof sa);
		sa.sun_family = AF_UNIX;
		if(!*path || strlen(path) >= sizeof sa.sun_path)
			return errno = ENAMETOOLONG, -1;
		strcpy(sa.sun_path, path);
		if((fd = socket(AF_UNIX, SOCK_STREAM, 0)) < 0)
			return -1;
		fcntl(fd, F_SETFD, FD_CLOEXEC);
		/* a stale socket file is removed only if nothing is listening on it */
		if(connect(fd, (struct sockaddr *)&sa, sizeof sa) == 0){
			close(fd);
			return errno = EADDRINUSE, -1;
		}
		/* connect's error on a path that is not a socket varies (ECONNREFUSED on Linux, not on macOS), so the type decides */
		int ce = errno;
		struct stat st;
		if(lstat(path, &st) == 0){
			if(!S_ISSOCK(st.st_mode)){
				close(fd);
				return errno = EEXIST, -1;
			}
			if(ce == ECONNREFUSED)
				unlink(path);
		}
		close(fd);
		if((fd = socket(AF_UNIX, SOCK_STREAM, 0)) < 0)
			return -1;
		fcntl(fd, F_SETFD, FD_CLOEXEC);
		/* the mode goes in through the umask so the socket never exists with wider permissions; startup is single-threaded */
		mode_t old = mode ? umask(~(mode_t)mode & 0777) : 0;
		int br = bind(fd, (struct sockaddr *)&sa, sizeof sa);
		int be = errno;
		if(mode)
			umask(old);
		if(br < 0){
			errno = be;
			goto fail;
		}
		if(unlink_path && !(*unlink_path = abs_path(path)))
			goto fail_unlink;
		if(listen(fd, 128) < 0)
			goto fail_unlink;
		return fd;
	fail_unlink:
		unlink(path);
		if(unlink_path){
			free(*unlink_path);
			*unlink_path = NULL;
		}
	fail:;
		int e = errno;
		close(fd);
		errno = e;
		return -1;
	}

	/* host:port or [v6]:port */
	char host[256], port[16];
	const char *colon;
	if(*spec == '['){
		const char *rb = strchr(spec, ']');
		if(!rb || rb[1] != ':' || (size_t)(rb - spec) >= sizeof host)
			return errno = EINVAL, -1;
		memcpy(host, spec + 1, (size_t)(rb - spec - 1));
		host[rb - spec - 1] = 0;
		colon = rb + 1;
	}else{
		colon = strrchr(spec, ':');
		if(!colon || (size_t)(colon - spec) >= sizeof host)
			return errno = EINVAL, -1;
		memcpy(host, spec, (size_t)(colon - spec));
		host[colon - spec] = 0;
	}
	if(!colon[1] || strlen(colon + 1) >= sizeof port)
		return errno = EINVAL, -1;
	strcpy(port, colon + 1);
	struct addrinfo hints, *res, *ai;
	memset(&hints, 0, sizeof hints);
	hints.ai_socktype = SOCK_STREAM;
	hints.ai_flags = AI_PASSIVE | AI_NUMERICSERV;
	if(getaddrinfo(*host && strcmp(host, "*") ? host : NULL, port, &hints, &res))
		return errno = EINVAL, -1;
	int err = EINVAL;
	for(ai = res; ai; ai = ai->ai_next){
		if((fd = socket(ai->ai_family, ai->ai_socktype, ai->ai_protocol)) < 0){
			err = errno;
			continue;
		}
		fcntl(fd, F_SETFD, FD_CLOEXEC);
		int one = 1;
		setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one);
		if(bind(fd, ai->ai_addr, ai->ai_addrlen) == 0 && listen(fd, 128) == 0)
			break;
		err = errno;
		close(fd);
		fd = -1;
	}
	freeaddrinfo(res);
	if(fd < 0)
		errno = err;
	return fd;
}

/* ------------------------------------------------------------------ connection and request */

/* mmap gives the pool's shared array a page-aligned base and an 8-byte stride.
 * Tell 32-bit compilers its 64-bit timestamps are aligned for atomic access. */
typedef int64_t idle_stamp_t __attribute__((aligned(8)));

typedef struct {
	int fd;
	unsigned char *buf;
	size_t cap, off, len;
	const http_cfg_t *cfg;
	int last; /* final request this connection will serve */
	/* this connection's slot in the pool's shared array: when it began waiting for a request, 0 while busy. In mono_us
	 * microseconds; on a coarse clock, waits that began within one tick tie and the master takes the first it finds */
	idle_stamp_t *idle;
	int64_t held; /* when the request in progress first called http_resp_wait (us), 0 before; a hold counts as idle from then on */
} conn_t;

enum { B_NONE, B_FIXED, B_CHSIZE, B_CHDATA, B_DONE, B_ERR };

struct http_req {
	conn_t *c;
	char *raw;
	const char *method, *path;
	int minor;
	struct { const char *name, *val; } *hdrs;
	size_t nhdrs;
	http_kv_t *query;
	size_t nquery;
	char *qmem;
	struct { const char *name; size_t nlen; const char *val; } params[MAX_PARAMS];
	size_t nparams;
	char *pmem;
	size_t poff;
	int64_t clen;
	int chunked;
	int bs;
	uint64_t remaining, total, max;
	int expect, cont_sent;
	int err;
	int close;
	const char *cors_origin;
	int preerr;
};

size_t http_req_nquery(const http_req_t *r){ return r->nquery; }
http_kv_t http_req_query_at(const http_req_t *r, size_t i){ return r->query[i]; }
int64_t http_req_content_length(const http_req_t *r){ return r->clen; }
int http_req_error(const http_req_t *r){ return r->err; }

const char *http_req_method(const http_req_t *r){
	return r->method;
}

const char *http_req_header(const http_req_t *r, const char *name){
	for(size_t i = 0; i < r->nhdrs; i++)
		if(!strcasecmp(r->hdrs[i].name, name))
			return r->hdrs[i].val;
	return NULL;
}

const char *http_req_param(const http_req_t *r, const char *name){
	size_t n = strlen(name);
	for(size_t i = 0; i < r->nparams; i++)
		if(r->params[i].nlen == n && !memcmp(r->params[i].name, name, n))
			return r->params[i].val;
	return NULL;
}

const char *http_req_query(const http_req_t *r, const char *key){
	for(size_t i = 0; i < r->nquery; i++)
		if(!strcmp(r->query[i].key, key))
			return r->query[i].val;
	return NULL;
}

static void req_free(http_req_t *r){
	free(r->raw);
	free(r->hdrs);
	free(r->query);
	free(r->qmem);
	free(r->pmem);
	memset(r, 0, sizeof *r);
}

/* waits for input: 1 readable, 0 timeout, -1 error. If `idle`, also returns -2 when asked to stop. */
static int wait_in_loop(conn_t *c, int ms, int idle){
	int64_t t0 = mono_ms();
	for(;;){
		int64_t now = mono_ms();
		int64_t left = ms - (now - t0);
		if(left <= 0)
			return 0;
		if(idle && g_stop)
			return -2;
		struct pollfd p = { c->fd, POLLIN, 0 };
		int r = poll(&p, 1, left > SLICE_MS ? SLICE_MS : (int)left);
		if(r > 0)
			return 1;
		if(r < 0 && errno != EINTR)
			return -1;
	}
}

/* an idle wait (between requests, nothing received) is published to the master, which prefers such a connection when
 * it needs a slot */
static int wait_in(conn_t *c, int ms, int idle){
	if(!idle || !c->idle)
		return wait_in_loop(c, ms, idle);
	c->held = 0;
	__atomic_store_n(c->idle, mono_us(), __ATOMIC_RELAXED);
	int r = wait_in_loop(c, ms, idle);
	__atomic_store_n(c->idle, 0, __ATOMIC_RELAXED);
	return r;
}

/* appends to the buffer; returns bytes read, 0 on EOF, -1 error, -2 stop, -3 timeout. `deadline` is optional (abs ms). */
static ssize_t fill(conn_t *c, size_t max, int idle, int64_t deadline){
	for(;;){
		ssize_t n = recv(c->fd, c->buf + c->len, max, 0);
		if(n >= 0)
			return n;
		if(errno == EINTR)
			continue;
		if(errno != EAGAIN && errno != EWOULDBLOCK)
			return -1;
		int ms = c->cfg->idle_ms;
		if(deadline){
			int64_t now = mono_ms();
			if(deadline - now < ms)
				ms = deadline > now ? (int)(deadline - now) : 0;
		}
		int w = wait_in(c, ms, idle);
		if(w == 0)
			return -3;
		if(w < 0)
			return w;
	}
}

/* writes it all; -1 when the peer fails, stalls for write_ms, or it is not done by `by` (abs ms; 0: no bound) */
static int write_all(conn_t *c, struct iovec *iov, int n, int64_t by){
	while(n > 0){
		ssize_t w = writev(c->fd, iov, n);
		if(w < 0){
			if(errno == EINTR)
				continue;
			if(errno == EAGAIN || errno == EWOULDBLOCK){
				struct pollfd p = { c->fd, POLLOUT, 0 };
				int ms = c->cfg->write_ms;
				if(by){
					int64_t now = mono_ms();
					if(now >= by)
						return -1;
					if(by - now < ms)
						ms = (int)(by - now);
				}
				int r = poll(&p, 1, ms);
				if(r == 0 || (r < 0 && errno != EINTR))
					return -1;
				continue;
			}
			return -1;
		}
		size_t left = (size_t)w;
		while(n > 0 && left >= iov->iov_len){
			left -= iov->iov_len;
			iov++;
			n--;
		}
		if(n > 0){
			iov->iov_base = (char *)iov->iov_base + left;
			iov->iov_len -= left;
		}
	}
	return 0;
}

/* ------------------------------------------------------------------ response */

enum { M_FIXED, M_CHUNK, M_CLOSE };

struct http_resp {
	conn_t *c;
	http_req_t *req;
	int status;
	sb_t hdr;       /* user headers, "Name: value\r\n" */
	sb_t head;      /* composed head, pending until first flush */
	int begun, head_pending, ended;
	int mode;
	int suppress;   /* HEAD, 204, 304: no body bytes on the wire */
	int closing;
	int failed;
	int64_t remaining;
	int64_t write_by; /* http_resp_deadline: the abs ms the rest must be written by (0: none) */
	size_t on;
	zc_def_t *z;    /* the deflater when compressing */
	int zdirty;     /* input fed since the last sync flush */
	char obuf[OBUF];
};

void http_resp_status(http_resp_t *r, int s){ r->status = s; }

void http_resp_deadline(http_resp_t *r, int64_t ms){
	r->write_by = mono_ms() + (ms > 0 ? ms : 0);
}

/* Holding a request open is an idle wait as far as the pool goes: published like a keep-alive wait, so the master sheds
 * it before any busy connection, the one held longest first (the time of the first call counts, however many calls the
 * hold is made of). It stays published between calls, while the handler looks for news, until http_resp_unhold or the
 * handler returns: a slot that went busy for those moments could make the master shed an idle client instead. SIGTERM
 * (a request to leave, or shutdown) ends it. */
void http_resp_hold(http_resp_t *r){
	conn_t *c = r->c;
	if(!c->held)
		c->held = mono_us();
	if(c->idle)
		__atomic_store_n(c->idle, c->held, __ATOMIC_RELAXED);
}

int http_resp_wait(http_resp_t *r, int ms){
	conn_t *c = r->c;
	int64_t t0 = mono_ms();
	http_resp_hold(r);
	int peek = 1, res = HTTP_WAIT_TIMEOUT;
	for(;;){
		if(g_stop){
			res = HTTP_WAIT_STOP;
			break;
		}
		int64_t now = mono_ms();
		int64_t left = ms - (now - t0);
		if(left <= 0)
			break;
		int slice = left > SLICE_MS ? SLICE_MS : (int)left;
		if(!peek){
			poll(NULL, 0, slice);
			continue;
		}
		struct pollfd p = { c->fd, POLLIN, 0 };
		int n = poll(&p, 1, slice);
		if(n < 0 && errno != EINTR){
			res = HTTP_WAIT_PEER_GONE;
			break;
		}
		if(n <= 0)
			continue;
		char b;
		ssize_t k = recv(c->fd, &b, 1, MSG_PEEK | MSG_DONTWAIT);
		if(k == 0 || (k < 0 && errno != EAGAIN && errno != EWOULDBLOCK && errno != EINTR)){
			res = HTTP_WAIT_PEER_GONE;
			break;
		}
		if(k > 0)
			peek = 0; // a pipelined request is waiting; POLLIN would now return at once, so only sleep from here
	}
	return res;
}

void http_resp_unhold(http_resp_t *r){
	if(r->c->idle)
		__atomic_store_n(r->c->idle, 0, __ATOMIC_RELAXED);
}

int http_resp_header(http_resp_t *r, const char *name, const char *value){
	if(r->begun || !*name)
		return -1;
	for(const char *p = name; *p; p++)
		if(!is_tchar((unsigned char)*p))
			return -1;
	if(!strcasecmp(name, "content-length") || !strcasecmp(name, "transfer-encoding") || !strcasecmp(name, "connection"))
		return -1;
	for(const char *p = value; *p; p++)
		if(*p == '\r' || *p == '\n')
			return -1;
	return sb_hdr(&r->hdr, name, value) ? -1 : 0;
}

static void http_date(char *out, size_t n){
	static const char *D[] = { "Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat" };
	static const char *M[] = { "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec" };
	time_t t = time(NULL);
	struct tm tm;
	gmtime_r(&t, &tm);
	snprintf(out, n, "%s, %02d %s %04d %02d:%02d:%02d GMT", D[tm.tm_wday], tm.tm_mday, M[tm.tm_mon], tm.tm_year + 1900,
	         tm.tm_hour, tm.tm_min, tm.tm_sec);
}


/* ---- response compression ---- */

/* Accept-Encoding -> 0 none, 1 gzip, 2 deflate (highest q wins, gzip on ties; q=0 refuses; "*" covers the unnamed) */
static int q_milli(const char *p){
	/* p points just past "q="; returns 0..1000, or -1 if malformed */
	if(*p != '0' && *p != '1')
		return -1;
	int v = (*p++ - '0') * 1000, scale = 100;
	if(*p == '.'){
		for(p++; *p >= '0' && *p <= '9' && scale; p++, scale /= 10)
			v += (*p - '0') * scale;
	}
	return v > 1000 ? -1 : v;
}

/* q values (milli) for gzip and deflate after "*" is applied; -1 when unnamed and uncovered */
static void accept_q(const char *h, int *gzq, int *dfq){
	*gzq = *dfq = -1;
	if(!h)
		return;
	int gz = -1, df = -1, star = -1;
	while(*h){
		while(*h == ' ' || *h == '\t' || *h == ',')
			h++;
		const char *e = h;
		while(*e && *e != ',' && *e != ';' && *e != ' ' && *e != '\t')
			e++;
		size_t n = (size_t)(e - h);
		int q = 1000;
		const char *t = e;
		while(*t && *t != ','){
			if(*t == ';'){
				t++;
				while(*t == ' ' || *t == '\t')
					t++;
				if((*t == 'q' || *t == 'Q') && t[1] == '='){
					int v = q_milli(t + 2);
					q = v < 0 ? 0 : v;
				}
			}else
				t++;
		}
		if((n == 4 && !strncasecmp(h, "gzip", 4)) || (n == 6 && !strncasecmp(h, "x-gzip", 6)))
			gz = q;
		else if(n == 7 && !strncasecmp(h, "deflate", 7))
			df = q;
		else if(n == 1 && *h == '*')
			star = q;
		h = t;
	}
	*gzq = gz < 0 ? star : gz;
	*dfq = df < 0 ? star : df;
}

static int accept_encoding(const char *h){
	int gz, df;
	accept_q(h, &gz, &df);
	if(gz > 0 && gz >= df)
		return 1;
	return df > 0 ? 2 : 0;
}

static int hdr_has(const sb_t *h, const char *name){
	size_t nl = strlen(name);
	for(const char *p = h->p, *end = h->p ? h->p + h->n : NULL; p && p < end;){
		const char *eol = memchr(p, '\n', (size_t)(end - p));
		if(!eol)
			break;
		if((size_t)(eol - p) > nl && p[nl] == ':' && !strncasecmp(p, name, nl))
			return 1;
		p = eol + 1;
	}
	return 0;
}

static int zstart(http_resp_t *r, int mode){
	r->z = zc_def_new(mode == 1 ? ZC_GZIP : ZC_ZLIB, r->c->cfg->compress_level);
	return r->z ? 0 : -1;
}

static void zfree(http_resp_t *r){
	zc_def_free(r->z);
	r->z = NULL;
}

static int raw_write(http_resp_t *r, const void *buf, size_t len);

static int zsink(void *ud, const void *p, size_t n){
	return raw_write(ud, p, n);
}

/* feeds the deflater and flushes as `flush` says; compressed bytes go to the raw writer */
static int zrun(http_resp_t *r, const void *in, size_t n, zc_flush_t flush){
	if(zc_def_run(r->z, in, n, flush, zsink, r)){
		r->failed = r->closing = 1;
		return -1;
	}
	return 0;
}

static int zwrite(http_resp_t *r, const void *buf, size_t len){
	if(zrun(r, buf, len, ZC_NONE))
		return -1;
	r->zdirty = 1;
	return 0;
}

/* statuses that never carry a body */
static int bodyless_status(int s){ return s < 200 || s == 204 || s == 304; }

/* the request has body bytes the handler has not read */
static int body_unread(const http_req_t *q){ return q->bs == B_FIXED || q->bs == B_CHSIZE || q->bs == B_CHDATA; }

int http_resp_begin(http_resp_t *r, int64_t len){
	if(r->begun)
		return -1;
	http_req_t *q = r->req;
	if(!r->status)
		r->status = 200;
	int s = r->status;
	int bodyless = bodyless_status(s);
	r->suppress = bodyless || (q->method && !strcmp(q->method, "HEAD"));

	r->closing = q->close || q->minor == 0 || r->c->last || g_stop || r->failed ||
	             (body_unread(q) && (q->expect || q->bs != B_FIXED || q->remaining > 65536));

	/* compression: the decision depends only on the request and the declared length, so HEAD matches GET */
	const http_cfg_t *cfg = r->c->cfg;
	int zmode = 0, vary_enc = 0;
	if(cfg->compress && !bodyless){
		vary_enc = 1;
		if(q->minor >= 1 && (len < 0 || (uint64_t)len >= cfg->compress_min) && !hdr_has(&r->hdr, "content-encoding"))
			zmode = accept_encoding(http_req_header(q, "accept-encoding"));
		if(zmode && !r->suppress && zstart(r, zmode))
			zmode = 0;
	}

	char tmp[64];
	sb_t *h = &r->head;
	snprintf(tmp, sizeof tmp, "HTTP/1.%d %d ", q->minor, s);
	int bad = sb_str(h, tmp) || sb_str(h, http_reason(s)) || sb_str(h, "\r\n");
	http_date(tmp, sizeof tmp);
	bad |= sb_hdr(h, "Date", tmp);

	if(bodyless){
		r->mode = M_FIXED;
		r->remaining = 0;
	}else if(len >= 0 && !zmode){
		r->mode = M_FIXED;
		r->remaining = len;
		snprintf(tmp, sizeof tmp, "%lld", (long long)len);
		bad |= sb_hdr(h, "Content-Length", tmp);
	}else if(q->minor >= 1){
		r->mode = M_CHUNK;
		if(!r->suppress)
			bad |= sb_str(h, "Transfer-Encoding: chunked\r\n");
	}else{
		r->mode = M_CLOSE;
		r->closing = 1;
	}
	if(r->closing)
		bad |= sb_str(h, "Connection: close\r\n");
	if(zmode)
		bad |= sb_str(h, zmode == 1 ? "Content-Encoding: gzip\r\n" : "Content-Encoding: deflate\r\n");
	if(vary_enc)
		bad |= sb_str(h, "Vary: Accept-Encoding\r\n");

	if(q->cors_origin)
		bad |= cors_headers(h, &cfg->cors, q->cors_origin);
	if(r->hdr.n)
		bad |= sb_put(h, r->hdr.p, r->hdr.n);
	if(cfg->cache_control && !hdr_has(&r->hdr, "cache-control"))
		bad |= sb_hdr(h, "Cache-Control", cfg->cache_control);
	bad |= sb_str(h, "\r\n");
	if(bad){
		zfree(r);
		r->failed = r->closing = 1;
		return -1;
	}
	r->begun = r->head_pending = 1;
	return 0;
}

static int emit(http_resp_t *r, const void *data, size_t n, int final){
	struct iovec iov[5];
	int k = 0;
	char ch[24];
	if(r->head_pending){
		iov[k].iov_base = r->head.p;
		iov[k++].iov_len = r->head.n;
	}
	if(!r->suppress){
		if(r->mode == M_CHUNK){
			if(n){
				int l = snprintf(ch, sizeof ch, "%zx\r\n", n);
				iov[k].iov_base = ch;
				iov[k++].iov_len = (size_t)l;
				iov[k].iov_base = (void *)data;
				iov[k++].iov_len = n;
				iov[k].iov_base = (void *)"\r\n";
				iov[k++].iov_len = 2;
			}
			if(final){
				iov[k].iov_base = (void *)"0\r\n\r\n";
				iov[k++].iov_len = 5;
			}
		}else if(n){
			iov[k].iov_base = (void *)data;
			iov[k++].iov_len = n;
		}
	}
	if(!k)
		return 0;
	int rc = r->failed ? -1 : write_all(r->c, iov, k, r->write_by);
	if(r->head_pending){
		r->head_pending = 0;
		sb_free(&r->head);
	}
	if(rc < 0)
		r->failed = r->closing = 1;
	return rc;
}

static int raw_flush(http_resp_t *r){
	if(!r->begun)
		return -1;
	if(!r->on && !r->head_pending)
		return r->failed ? -1 : 0;
	size_t n = r->on;
	r->on = 0;
	return emit(r, r->obuf, n, 0);
}

static int raw_write(http_resp_t *r, const void *buf, size_t len){
	if(!r->begun || r->ended || r->failed)
		return -1;
	if(r->mode == M_FIXED){
		if((int64_t)len > r->remaining){
			r->failed = r->closing = 1;
			return -1;
		}
		r->remaining -= (int64_t)len;
	}
	if(r->suppress || !len)
		return 0;
	if(len > OBUF - r->on){
		if(raw_flush(r))
			return -1;
		if(len >= OBUF)
			return emit(r, buf, len, 0);
	}
	memcpy(r->obuf + r->on, buf, len);
	r->on += len;
	return 0;
}

static int raw_end(http_resp_t *r){
	if(!r->begun)
		return -1;
	if(r->ended)
		return r->failed ? -1 : 0;
	r->ended = 1;
	if(r->mode == M_FIXED && r->remaining > 0 && !r->suppress)
		r->failed = r->closing = 1; /* short body: the framing is broken, hang up */
	size_t n = r->on;
	r->on = 0;
	return emit(r, r->obuf, n, 1);
}

int http_resp_write(http_resp_t *r, const void *buf, size_t len){
	if(r->z){
		if(!r->begun || r->ended || r->failed)
			return -1;
		return len ? zwrite(r, buf, len) : 0;
	}
	return raw_write(r, buf, len);
}

int http_resp_flush(http_resp_t *r){
	if(r->z && r->begun && !r->ended && !r->failed && r->zdirty){
		r->zdirty = 0;
		if(zrun(r, NULL, 0, ZC_SYNC))
			return -1;
	}
	return raw_flush(r);
}

int http_resp_end(http_resp_t *r){
	if(r->z){
		int rc = 0;
		if(r->begun && !r->ended && !r->failed)
			rc = zrun(r, NULL, 0, ZC_FINISH);
		zfree(r);
		if(rc){
			r->ended = 1;
			return -1;
		}
	}
	return raw_end(r);
}

int http_resp_send(http_resp_t *r, const void *body, size_t len){
	if(bodyless_status(r->status ? r->status : 200))
		len = 0;
	if(http_resp_begin(r, (int64_t)len))
		return -1;
	if(len && http_resp_write(r, body, len))
		return -1;
	return http_resp_end(r);
}

int http_resp_error(http_resp_t *r, int status, const char *msg){
	if(r->begun)
		return -1;
	char buf[1024];
	size_t n = 0;
	const char *ct = format_error(r->c->cfg, status, msg, buf, sizeof buf, &n);
	r->status = status;
	if(ct && *ct)
		http_resp_header(r, "Content-Type", ct);
	return http_resp_send(r, buf, n);
}

/* ------------------------------------------------------------------ request body */

static int body_fail(http_req_t *r, int status){
	r->bs = B_ERR;
	r->err = status;
	r->close = 1;
	return -1;
}

/* refills the empty connection buffer with up to max bytes of body: >0 bytes, or -1 with the failure set (408 on a stall,
 * 0 when the peer went away) */
static ssize_t body_fill(http_req_t *r, size_t max){
	conn_t *c = r->c;
	c->off = c->len = 0;
	ssize_t n = fill(c, max, 0, 0);
	if(n <= 0)
		return body_fail(r, n == -3 ? 408 : 0);
	return n;
}

/* next raw byte of the body framing, or -1 with the failure set */
static int rd_byte(http_req_t *r){
	conn_t *c = r->c;
	if(c->off == c->len){
		ssize_t n = body_fill(r, c->cap);
		if(n < 0)
			return -1;
		c->len = (size_t)n;
	}
	return c->buf[c->off++];
}

/* reads a framing line (CRLF-terminated) into line[], without the CRLF. 0 ok, -1 with the failure set */
static int rd_line(http_req_t *r, char *line, size_t cap){
	size_t n = 0;
	for(;;){
		int ch = rd_byte(r);
		if(ch < 0)
			return -1;
		if(ch == '\n'){
			if(!n || line[n - 1] != '\r')
				return body_fail(r, 400);
			line[n - 1] = 0;
			return 0;
		}
		if(n + 1 >= cap)
			return body_fail(r, 400);
		line[n++] = (char)ch;
	}
}

ssize_t http_req_read(http_req_t *r, void *buf, size_t len){
	conn_t *c = r->c;
	if(r->bs == B_DONE || r->bs == B_NONE)
		return 0;
	if(r->bs == B_ERR)
		return -1;
	if(r->expect && !r->cont_sent){
		r->cont_sent = 1;
		struct iovec iov = { (void *)"HTTP/1.1 100 Continue\r\n\r\n", 25 };
		if(write_all(c, &iov, 1, 0) < 0)
			return body_fail(r, 0);
	}
	if(!len)
		return 0;
	for(;;){
		if(r->bs == B_CHSIZE){
			char line[128];
			if(rd_line(r, line, sizeof line))
				return -1;
			uint64_t sz = 0;
			size_t i = 0;
			for(; line[i] && hexval(line[i]) >= 0; i++){
				if(i >= 16)
					return body_fail(r, 400);
				sz = sz * 16 + (uint64_t)hexval(line[i]);
			}
			if(!i || (line[i] && line[i] != ';'))
				return body_fail(r, 400);
			if(!sz){
				/* trailers: skip up to a small bound */
				for(int t = 0; t < 32; t++){
					if(rd_line(r, line, sizeof line))
						return -1;
					if(!line[0]){
						r->bs = B_DONE;
						return 0;
					}
				}
				return body_fail(r, 431);
			}
			if(sz > r->max || r->total > r->max - sz)
				return body_fail(r, 413);
			r->remaining = sz;
			r->bs = B_CHDATA;
		}
		size_t want = len < r->remaining ? len : (size_t)r->remaining;
		size_t got = 0;
		if(c->off < c->len){
			got = c->len - c->off;
			if(got > want)
				got = want;
			memcpy(buf, c->buf + c->off, got);
			c->off += got;
		}else{
			ssize_t n = body_fill(r, want < c->cap ? want : c->cap);
			if(n < 0)
				return -1;
			memcpy(buf, c->buf, (size_t)n);
			got = (size_t)n;
		}
		r->remaining -= got;
		r->total += got;
		if(!r->remaining){
			if(r->bs == B_FIXED){
				r->bs = B_DONE;
			}else{
				char crlf[4];
				if(rd_line(r, crlf, sizeof crlf))
					return -1;
				if(crlf[0])
					return body_fail(r, 400);
				r->bs = B_CHSIZE;
			}
		}
		return (ssize_t)got;
	}
}

/* ------------------------------------------------------------------ request parsing */

/* 1 = request ready, 0 = clean close (EOF, idle timeout, stop), -1 = error: *status set (answer then close) */
#define BAD(s) do{ *status = (s); return -1; }while(0)
static int read_request(conn_t *c, http_req_t *r, int *status){
	const http_cfg_t *cfg = c->cfg;
	size_t hmax = cfg->max_header_bytes;
	size_t scan = 0, end = 0;
	int64_t deadline = c->len ? mono_ms() + cfg->header_ms : 0;
	memset(r, 0, sizeof *r);
	r->c = c;
	r->minor = 1; /* no known version yet: use HTTP/1.1 for an early parse failure */
	r->clen = -1;
	r->max = cfg->max_body;

	for(;;){
		/* skip leading blank lines between pipelined requests */
		while(c->len >= 2 && c->buf[0] == '\r' && c->buf[1] == '\n'){
			memmove(c->buf, c->buf + 2, c->len - 2);
			c->len -= 2;
			scan = 0;
		}
		if(c->len > 3){
			for(size_t i = scan; i + 4 <= c->len; i++)
				if(c->buf[i] == '\r' && c->buf[i + 1] == '\n' && c->buf[i + 2] == '\r' && c->buf[i + 3] == '\n'){
					end = i + 4;
					break;
				}
			scan = c->len - 3;
		}
		if(end)
			break;
		if(c->len >= hmax)
			BAD(!memchr(c->buf, '\n', c->len) && c->len > cfg->max_url ? 414 : 431);
		if(c->len > cfg->max_url + 32 && !memchr(c->buf, '\n', c->len))
			BAD(414);
		ssize_t n = fill(c, c->cap - c->len, !c->len, deadline);
		if(n == -3){
			if(!c->len)
				return 0;
			BAD(408);
		}
		if(n == -2)
			return 0;
		if(n <= 0){
			if(n < 0 || !c->len)
				return 0;
			BAD(400); /* EOF in the middle of a request */
		}
		if(!c->len)
			deadline = mono_ms() + cfg->header_ms;
		c->len += (size_t)n;
	}
	if(end > hmax)
		BAD(431);

	r->raw = malloc(end + 1);
	if(!r->raw)
		BAD(500);
	memcpy(r->raw, c->buf, end);
	r->raw[end] = 0;
	memmove(c->buf, c->buf + end, c->len - end);
	c->len -= end;
	c->off = 0;
	if(memchr(r->raw, 0, end))
		BAD(400);

	/* request line */
	char *p = r->raw, *eol = strstr(p, "\r\n");
	*eol = 0;
	char *sp1 = strchr(p, ' ');
	if(!sp1)
		BAD(400);
	*sp1++ = 0;
	char *sp2 = strchr(sp1, ' ');
	if(!sp2)
		BAD(400);
	*sp2++ = 0;
	size_t mlen = strlen(p);
	if(!mlen || mlen > 16)
		BAD(400);
	for(size_t i = 0; i < mlen; i++)
		if(!is_tchar((unsigned char)p[i]))
			BAD(400);
	r->method = p;
	size_t tlen = strlen(sp1);
	if(tlen > cfg->max_url)
		BAD(414);
	if(!strcmp(sp2, "HTTP/1.1"))
		r->minor = 1;
	else if(!strcmp(sp2, "HTTP/1.0"))
		r->minor = 0;
	else
		BAD(strncmp(sp2, "HTTP/", 5) ? 400 : 505);
	if(*sp1 != '/')
		BAD(400);
	for(const char *t = sp1; *t; t++)
		if((unsigned char)*t <= 0x20 || *t == 0x7f)
			BAD(400);
	char *q = strchr(sp1, '?');
	if(q)
		*q++ = 0;
	r->path = sp1;
	if(!escapes_ok(sp1, strlen(sp1)) || (q && !escapes_ok(q, strlen(q))))
		BAD(400);

	/* headers */
	size_t cap = 16;
	r->hdrs = malloc(cap * sizeof *r->hdrs);
	if(!r->hdrs)
		BAD(500);
	p = eol + 2;
	while(*p){
		char *le = strstr(p, "\r\n");
		if(le == p)
			break;
		*le = 0;
		if(*p == ' ' || *p == '\t')
			BAD(400);
		char *colon = strchr(p, ':');
		if(!colon || colon == p)
			BAD(400);
		for(char *t = p; t < colon; t++)
			if(!is_tchar((unsigned char)*t))
				BAD(400);
		*colon++ = 0;
		while(*colon == ' ' || *colon == '\t')
			colon++;
		char *ve = colon + strlen(colon);
		while(ve > colon && (ve[-1] == ' ' || ve[-1] == '\t'))
			*--ve = 0;
		for(const char *t = colon; *t; t++) /* a bare CR or LF would read as a line break to a more lenient peer */
			if(((unsigned char)*t < 0x20 && *t != '\t') || *t == 0x7f)
				BAD(400);
		if(r->nhdrs >= cfg->max_headers)
			BAD(431);
		if(r->nhdrs == cap){
			cap *= 2;
			void *nh = realloc(r->hdrs, cap * sizeof *r->hdrs);
			if(!nh)
				BAD(500);
			r->hdrs = nh;
		}
		r->hdrs[r->nhdrs].name = p;
		r->hdrs[r->nhdrs++].val = colon;
		p = le + 2;
	}

	/* framing */
	const char *te = NULL;
	for(size_t i = 0; i < r->nhdrs; i++){
		const char *n = r->hdrs[i].name, *v = r->hdrs[i].val;
		if(!strcasecmp(n, "content-length")){
			size_t vl = strlen(v);
			if(!vl || vl > 18 || strspn(v, "0123456789") != vl)
				BAD(400);
			int64_t l = (int64_t)strtoll(v, NULL, 10);
			if(r->clen >= 0 && r->clen != l)
				BAD(400);
			r->clen = l;
		}else if(!strcasecmp(n, "transfer-encoding")){
			te = v;
		}else if(!strcasecmp(n, "connection")){
			char *t = strdup(v), *sv = NULL;
			if(t){
				for(char *tok = strtok_r(t, ", \t", &sv); tok; tok = strtok_r(NULL, ", \t", &sv))
					if(!strcasecmp(tok, "close"))
						r->close = 1;
				free(t);
			}
		}
	}
	if(te){
		if(r->clen >= 0 || r->minor == 0)
			BAD(400);
		if(strcasecmp(te, "chunked"))
			BAD(501);
		r->chunked = 1;
		r->clen = -1;
	}
	if(r->minor == 1 && !http_req_header(r, "host"))
		BAD(400);
	const char *ex = http_req_header(r, "expect");
	if(ex){
		if(strcasecmp(ex, "100-continue"))
			BAD(417);
		r->expect = r->minor == 1 && (r->chunked || r->clen > 0);
	}
	if(r->chunked){
		r->bs = B_CHSIZE;
	}else if(r->clen > 0){
		r->bs = B_FIXED;
		r->remaining = (uint64_t)r->clen;
	}else{
		r->bs = B_NONE;
	}

	r->cors_origin = cors_match(&cfg->cors, http_req_header(r, "origin"));

	if(q && *q){
		size_t ql = strlen(q);
		r->qmem = malloc(ql + 1);
		size_t pairs = 1;
		for(size_t i = 0; i < ql; i++)
			pairs += q[i] == '&';
		r->query = malloc(pairs * sizeof *r->query);
		if(!r->qmem || !r->query)
			BAD(500);
		memcpy(r->qmem, q, ql + 1);
		char *sv = r->qmem;
		while(sv){
			char *amp = strchr(sv, '&'), *next = NULL;
			if(amp){
				*amp = 0;
				next = amp + 1;
			}
			if(*sv){
				char *eq = strchr(sv, '=');
				const char *k = sv, *v = sv + strlen(sv);
				if(eq){
					*eq = 0;
					v = eq + 1;
				}
				if(http_unescape((char *)k, k, strlen(k), 1) < 0 || http_unescape((char *)v, v, strlen(v), 1) < 0)
					BAD(400);
				r->query[r->nquery].key = k;
				r->query[r->nquery++].val = v;
			}
			sv = next;
		}
	}

	if(r->clen >= 0 && (uint64_t)r->clen > r->max)
		r->preerr = 413;
	return 1;
}
#undef BAD

/* ------------------------------------------------------------------ static assets */

/* If-None-Match against one entity tag, weak comparison; "*" matches anything */
static int etag_match(const char *inm, const char *etag){
	size_t el = strlen(etag);
	for(const char *p = inm; p && *p;){
		while(*p == ' ' || *p == '\t' || *p == ',')
			p++;
		if(!*p)
			break;
		if(*p == '*')
			return 1;
		const char *s = p, *e;
		if(s[0] == 'W' && s[1] == '/')
			s += 2;
		e = s;
		if(*e == '"'){
			for(e++; *e && *e != '"'; e++)
				;
			if(*e)
				e++;
		}else{
			while(*e && *e != ',')
				e++;
		}
		if((size_t)(e - s) == el && !memcmp(s, etag, el))
			return 1;
		p = e > p ? e : p + 1;
	}
	return 0;
}

/* the identity form of a gzip asset, for a client that does not accept gzip */
static int asset_inflate(http_resp_t *resp, const http_asset_t *a){
	zc_inf_t *z = zc_inf_new(ZC_GZIP);
	if(!z)
		return http_resp_error(resp, 500, NULL);
	if(http_resp_begin(resp, -1)){
		zc_inf_free(z);
		return -1;
	}
	if(resp->suppress){
		zc_inf_free(z);
		return 0;
	}
	unsigned char out[16384];
	const void *in = a->data;
	size_t left = a->len;
	int rc;
	do{
		size_t n = sizeof out;
		rc = zc_inf_run(z, &in, &left, out, &n);
		if(rc == ZC_ERR || (rc == ZC_OK && !n && !left) || (n && http_resp_write(resp, out, n))){
			zc_inf_free(z);
			return -1; /* headers are out: the connection closes */
		}
	}while(rc != ZC_END);
	zc_inf_free(z);
	return 0;
}

int http_asset_serve(http_req_t *req, http_resp_t *resp, void *ud){
	const http_asset_t *a = ud;
	if(a->redirect){
		http_resp_status(resp, 308);
		http_resp_header(resp, "Location", a->redirect);
		return http_resp_send(resp, NULL, 0);
	}
	char tag[96] = "";
	if(a->etag){
		if(snprintf(tag, sizeof tag, "W/%s", a->etag) >= (int)sizeof tag)
			tag[0] = 0;
		else
			http_resp_header(resp, "ETag", tag);
	}
	http_resp_header(resp, "Cache-Control", a->cache ? a->cache : "no-cache");
	http_resp_header(resp, "X-Content-Type-Options", "nosniff");
	int vary = a->gzip && !resp->c->cfg->compress; /* with compression on, the response layer adds Vary itself */
	if(*tag && etag_match(http_req_header(req, "if-none-match"), a->etag)){
		if(a->gzip)
			http_resp_header(resp, "Vary", "Accept-Encoding");
		http_resp_status(resp, 304);
		return http_resp_send(resp, NULL, 0);
	}
	if(vary)
		http_resp_header(resp, "Vary", "Accept-Encoding");
	http_resp_status(resp, 200);
	http_resp_header(resp, "Content-Type", a->type ? a->type : "application/octet-stream");
	if(!a->gzip)
		return http_resp_send(resp, a->data, a->len);
	int gz, df;
	accept_q(http_req_header(req, "accept-encoding"), &gz, &df);
	if(gz > 0){
		http_resp_header(resp, "Content-Encoding", "gzip");
		return http_resp_send(resp, a->data, a->len);
	}
	return asset_inflate(resp, a);
}

size_t http_asset_routes(http_route_t *out, size_t max, const http_asset_t *assets, size_t n){
	size_t i = 0;
	for(; i < n && i < max; i++)
		out[i] = (http_route_t){ "GET", assets[i].path, http_asset_serve, (void *)(uintptr_t)&assets[i], 0 };
	return i;
}

/* ------------------------------------------------------------------ routing */

static int match_route(http_req_t *r, const char *pattern){
	const char *pp = pattern, *sp = r->path;
	r->nparams = 0;
	r->poff = 0;
	if(!r->pmem){
		r->pmem = malloc(strlen(r->path) + MAX_PARAMS + 2);
		if(!r->pmem)
			return 0;
	}
	for(;;){
		if(*pp != '/' || *sp != '/')
			return !*pp && !*sp;
		pp++;
		sp++;
		const char *pe = pp + strcspn(pp, "/"), *se = sp + strcspn(sp, "/");
		size_t pl = (size_t)(pe - pp), sl = (size_t)(se - sp);
		if(pl >= 2 && *pp == '<' && pe[-1] == '>'){
			if(!sl || r->nparams >= MAX_PARAMS)
				return 0;
			char *dst = r->pmem + r->poff;
			ssize_t n = http_unescape(dst, sp, sl, 0);
			if(n < 0)
				return 0;
			r->poff += (size_t)n + 1;
			r->params[r->nparams].name = pp + 1;
			r->params[r->nparams].nlen = pl - 2;
			r->params[r->nparams++].val = dst;
		}else{
			char tmp[256];
			if(sl >= sizeof tmp || http_unescape(tmp, sp, sl, 0) < 0 || strlen(tmp) != pl || memcmp(tmp, pp, pl))
				return 0;
		}
		pp = pe;
		sp = se;
	}
}

/* whether the comma-separated list holds method m */
static int has_method(const sb_t *allow, const char *m){
	const char *p = allow->p;
	size_t ml = strlen(m);
	while(p && *p){
		const char *e = p + strcspn(p, ",");
		if((size_t)(e - p) == ml && !memcmp(p, m, ml))
			return 1;
		p = *e ? e + 1 : e;
	}
	return 0;
}

static void add_method(sb_t *allow, const char *m){
	if(has_method(allow, m))
		return;
	if(allow->n)
		sb_str(allow, ",");
	sb_str(allow, m);
}

static void dispatch(conn_t *c, http_req_t *req, http_resp_t *resp){
	const http_cfg_t *cfg = c->cfg;
	const http_route_t *hit = NULL;
	sb_t allow = { 0 };
	int path_hit = 0;
	int is_head = !strcmp(req->method, "HEAD");

	for(size_t i = 0; i < cfg->nroutes && !hit; i++){
		const http_route_t *rt = &cfg->routes[i];
		if(!match_route(req, rt->pattern))
			continue;
		path_hit = 1;
		if(!strcmp(rt->method, req->method) || (is_head && !strcmp(rt->method, "GET")))
			hit = rt;
		else
			add_method(&allow, rt->method);
	}

	/* CORS preflight is answered before dispatch; it needs a matching path but no particular method */
	if(!strcmp(req->method, "OPTIONS") && cfg->cors.norigins && http_req_header(req, "origin") &&
	   http_req_header(req, "access-control-request-method")){
		if(!path_hit){
			http_resp_error(resp, 404, NULL);
			goto done;
		}
		if(!req->cors_origin){
			http_resp_status(resp, 204); /* not an allowed origin: answer, but bless nothing */
			http_resp_send(resp, NULL, 0);
			goto done;
		}
		sb_t m = { 0 };
		for(size_t i = 0; i < cfg->nroutes; i++)
			if(match_route(req, cfg->routes[i].pattern)){
				add_method(&m, cfg->routes[i].method);
				if(!strcmp(cfg->routes[i].method, "GET"))
					add_method(&m, "HEAD");
			}
		add_method(&m, "OPTIONS");
		const char *ah = cfg->cors.allow_headers ? cfg->cors.allow_headers : http_req_header(req, "access-control-request-headers");
		http_resp_status(resp, 204);
		http_resp_header(resp, "Access-Control-Allow-Methods", m.p ? m.p : "OPTIONS");
		if(ah)
			http_resp_header(resp, "Access-Control-Allow-Headers", ah);
		{
			int star = !strcmp(req->cors_origin, "*");
			const char *v = cfg->cors.allow_headers ? (star ? NULL : "Origin")
			                                        : (star ? "Access-Control-Request-Headers" : "Origin, Access-Control-Request-Headers");
			if(v)
				http_resp_header(resp, "Vary", v);
		}
		if(cfg->cors.max_age > 0){
			char n[16];
			snprintf(n, sizeof n, "%d", cfg->cors.max_age);
			http_resp_header(resp, "Access-Control-Max-Age", n);
		}
		sb_free(&m);
		http_resp_send(resp, NULL, 0);
		goto done;
	}

	if(hit && hit->max_body){
		req->max = hit->max_body;
		req->preerr = req->clen >= 0 && (uint64_t)req->clen > req->max ? 413 : 0;
	}
	if(req->preerr){
		http_resp_error(resp, req->preerr, NULL);
		req->close = 1;
		goto done;
	}
	if(!hit){
		if(!path_hit){
			http_resp_error(resp, 404, NULL);
		}else{
			if(has_method(&allow, "GET"))
				add_method(&allow, "HEAD");
			if(cfg->cors.norigins)
				add_method(&allow, "OPTIONS");
			http_resp_header(resp, "Allow", allow.p ? allow.p : "");
			http_resp_error(resp, 405, NULL);
		}
		goto done;
	}
	if(!hit->fn){
		http_resp_error(resp, 500, NULL);
		goto done;
	}
	{
		int rc = hit->fn(req, resp, hit->ud);
		http_resp_unhold(resp); /* a hold the handler did not end itself */
		if(resp->begun){
			if(rc && !resp->ended){
				resp->failed = resp->closing = 1; /* abandon mid-stream: no terminating chunk */
			}else{
				http_resp_end(resp);
			}
		}else if(rc >= 400 && rc < 600){
			http_resp_error(resp, rc, NULL);
		}else{
			http_resp_error(resp, 500, "handler sent no response");
		}
	}
done:
	sb_free(&allow);
}

/* ------------------------------------------------------------------ child */

static void resp_release(http_resp_t *resp){
	sb_free(&resp->hdr);
	sb_free(&resp->head);
	zfree(resp);
}

/* child_init failed: the one answer this connection gets is a 500 */
static void answer_child_init_failure(conn_t *c, http_resp_t *resp){
	http_req_t dummy;
	memset(&dummy, 0, sizeof dummy);
	dummy.minor = 1;
	dummy.close = 1;
	resp->c = c;
	resp->req = &dummy;
	http_resp_error(resp, 500, NULL);
}

/* Reads and answers one request. 1 = the connection can carry another (c.buf is already shifted past this request),
 * 0 = it is done. n counts the requests served so far, for max_requests. */
static int serve_request(conn_t *c, http_resp_t *resp, unsigned n){
	const http_cfg_t *cfg = c->cfg;
	http_req_t req;
	int status = 0;
	int rr = read_request(c, &req, &status);
	if(rr == 0){
		req_free(&req);
		return 0;
	}
	resp_release(resp);
	memset(resp, 0, sizeof *resp);
	resp->c = c;
	resp->req = &req;
	c->last = cfg->max_requests && n + 1 >= cfg->max_requests;
	if(rr < 0){
		req.close = 1;
		req.bs = B_ERR;
		http_resp_error(resp, status, NULL);
		if(cfg->access)
			cfg->access(cfg->ud, "", "", resp->status, resp->failed, 0);
		req_free(&req);
		return 0;
	}
	int64_t began = cfg->access ? mono_us() : 0;
	dispatch(c, &req, resp);
	if(cfg->access)
		cfg->access(cfg->ud, req.method, req.path, resp->status, resp->failed, mono_us() - began);
	int again = !resp->closing && !resp->failed && !req.close;
	if(again && body_unread(&req)){ /* the handler left some body unread */
		char scratch[2048];
		while(http_req_read(&req, scratch, sizeof scratch) > 0)
			;
		again = req.bs == B_DONE;
	}
	req_free(&req);
	if(again){
		memmove(c->buf, c->buf + c->off, c->len - c->off);
		c->len -= c->off;
		c->off = 0;
	}
	return again;
}

/* unread request bytes at close time would turn into a reset that can destroy our response: stop sending, drain what
 * arrives until the client is quiet for 100 ms, has sent 128 MiB or has had 10 seconds, then close. Bytes and time bound
 * it, not reads: one read takes what the socket buffer holds, which differs widely (about 8 KiB for a unix socket on macOS) */
static void close_lingering(int fd){
	shutdown(fd, SHUT_WR);
	char sink[65536];
	size_t drained = 0;
	for(int64_t t0 = mono_us(); drained < ((size_t)128 << 20) && mono_us() - t0 < 10000000;){
		struct pollfd p = { fd, POLLIN, 0 };
		if(poll(&p, 1, 100) <= 0)
			break;
		ssize_t n = recv(fd, sink, sizeof sink, 0);
		if(n <= 0)
			break;
		drained += (size_t)n;
	}
	close(fd);
}

static void serve_conn(const http_cfg_t *cfg, int fd, idle_stamp_t *idle){
	conn_t c;
	memset(&c, 0, sizeof c);
	c.fd = fd;
	c.cfg = cfg;
	c.idle = idle;
	c.cap = cfg->max_header_bytes + 4096;
	c.buf = malloc(c.cap);
	fcntl(fd, F_SETFL, fcntl(fd, F_GETFL) | O_NONBLOCK);
	http_resp_t *resp = calloc(1, sizeof *resp);
	int ok = c.buf && resp;
	if(ok && cfg->child_init && cfg->child_init(cfg->ud)){
		answer_child_init_failure(&c, resp);
		ok = 0;
	}
	for(unsigned n = 0; ok && serve_request(&c, resp, n); n++)
		;
	if(resp){
		resp_release(resp);
		free(resp);
	}
	if(cfg->child_exit)
		cfg->child_exit(cfg->ud);
	free(c.buf);
	close_lingering(fd);
}

/* ------------------------------------------------------------------ master */

/* the master's answer to a connection it will not fork for: best effort, without blocking, then close. retry_after > 0 adds
 * Retry-After; origin is what cors_match allowed, or NULL. */
static void refuse(const http_cfg_t *cfg, int fd, int status, const char *msg, int retry_after, const char *origin){
	char body[512], line[64];
	size_t bl = 0;
	const char *ct = format_error(cfg, status, msg, body, sizeof body, &bl);
	sb_t h = { 0 };
	snprintf(line, sizeof line, "HTTP/1.1 %d ", status);
	int bad = sb_str(&h, line) || sb_str(&h, http_reason(status)) || sb_str(&h, "\r\n");
	if(retry_after > 0){
		snprintf(line, sizeof line, "%d", retry_after);
		bad |= sb_hdr(&h, "Retry-After", line);
	}
	bad |= sb_str(&h, "Connection: close\r\n");
	if(ct && *ct)
		bad |= sb_hdr(&h, "Content-Type", ct);
	bad |= sb_hdr(&h, "Cache-Control", cfg->cache_control ? cfg->cache_control : "no-store");
	snprintf(line, sizeof line, "%zu", bl);
	bad |= sb_hdr(&h, "Content-Length", line);
	if(origin)
		bad |= cors_headers(&h, &cfg->cors, origin);
	bad |= sb_str(&h, "\r\n");
	if(!bad){
		struct iovec iov[2] = { { h.p, h.n }, { body, bl } };
		struct msghdr mh;
		memset(&mh, 0, sizeof mh);
		mh.msg_iov = iov;
		mh.msg_iovlen = 2;
		if(sendmsg(fd, &mh, MSG_DONTWAIT | MSG_NOSIGNAL) < 0){
			/* nothing useful to do: the peer will see a plain close */
		}
	}
	sb_free(&h);
	shutdown(fd, SHUT_WR);
	close(fd);
}

/* over the cap: 503 without forking. Reads what has already arrived so the close is not a reset. */
static void reject(const http_cfg_t *cfg, int fd){
	char in[4096];
	fcntl(fd, F_SETFL, fcntl(fd, F_GETFL) | O_NONBLOCK);
	if(cfg->cors.norigins){
		struct pollfd pf = { fd, POLLIN, 0 };
		poll(&pf, 1, 100); /* the request is usually in flight; wait briefly so its Origin can be honored */
	}
	ssize_t n = recv(fd, in, sizeof in - 1, 0);
	const char *origin = NULL;
	char ob[256];
	if(n > 0 && cfg->cors.norigins){
		in[n] = 0;
		for(char *l = strstr(in, "\r\n"); l; l = strstr(l + 2, "\r\n"))
			if(!strncasecmp(l + 2, "origin:", 7)){
				const char *v = l + 9;
				while(*v == ' ')
					v++;
				size_t k = strcspn(v, "\r\n");
				if(k < sizeof ob){
					memcpy(ob, v, k);
					ob[k] = 0;
					origin = cors_match(&cfg->cors, ob);
				}
				break;
			}
	}
	refuse(cfg, fd, 503, "too many connections", cfg->retry_after, origin);
}

typedef struct { pid_t pid; int64_t t0; int termed; int slot; } kid_t;

/* the master's view of its children. `idle` is shared with them (one entry per slot, see conn_t); a child's slot stays
 * the same for its life, so it is handed back when the child is reaped. */
typedef struct {
	kid_t *kids;
	int n, nfree, max;
	int *freeslot;
	int64_t recent_t0;
	unsigned recent; /* connections turned away since recent_t0 (about the last second) */
	idle_stamp_t *idle;
	unsigned rejected, evicted_idle, evicted_busy; /* since the last report window began */
} pool_t;


/* 1 = serve, 0 = refuse. Non-unix peers are unaffected by the lists (they cannot be identified). */
static int peer_allowed(const http_cfg_t *cfg, int fd){
	if(!cfg->nuids && !cfg->ngids)
		return 1;
#ifdef OSAL_HAVE_PEER_IDS
	struct sockaddr_storage ss;
	socklen_t sl = sizeof ss;
	if(getsockname(fd, (struct sockaddr *)&ss, &sl) < 0 || ss.ss_family != AF_UNIX)
		return 1;
	uid_t uid;
	gid_t gid;
	if(osal_peer_ids(fd, &uid, &gid) < 0)
		return 0;
	for(size_t i = 0; i < cfg->nuids; i++)
		if(cfg->allow_uids[i] == uid)
			return 1;
	for(size_t i = 0; i < cfg->ngids; i++)
		if(cfg->allow_gids[i] == gid)
			return 1;
	return 0;
#else
	(void)fd;
	return 0;
#endif
}

static int reap(pool_t *pl){
	int reaped = 0;
	for(int i = 0; i < pl->n;){
		int st;
		pid_t r = waitpid(pl->kids[i].pid, &st, WNOHANG);
		if(r == pl->kids[i].pid || (r < 0 && errno == ECHILD)){
			pl->freeslot[pl->nfree++] = pl->kids[i].slot;
			pl->kids[i] = pl->kids[--pl->n];
			reaped++;
		}else{
			i++;
		}
	}
	return reaped;
}

static int pool_init(pool_t *pl, int max){
	memset(pl, 0, sizeof *pl);
	pl->max = max;
	pl->kids = calloc((size_t)max, sizeof *pl->kids);
	pl->freeslot = calloc((size_t)max, sizeof *pl->freeslot);
	void *m = mmap(NULL, (size_t)max * sizeof *pl->idle, PROT_READ | PROT_WRITE, MAP_SHARED | MAP_ANONYMOUS, -1, 0);
	if(!pl->kids || !pl->freeslot || m == MAP_FAILED){
		free(pl->kids);
		free(pl->freeslot);
		if(m != MAP_FAILED)
			munmap(m, (size_t)max * sizeof *pl->idle);
		return -1;
	}
	pl->idle = m;
	for(int i = 0; i < max; i++)
		pl->freeslot[pl->nfree++] = max - 1 - i;
	return 0;
}

static void pool_free(pool_t *pl){
	free(pl->kids);
	free(pl->freeslot);
	munmap(pl->idle, (size_t)pl->max * sizeof *pl->idle);
}

/* the longest-idle child that has not been asked to leave yet, or -1 */
static int idlest_kid(const pool_t *pl){
	int v = -1;
	int64_t since = 0;
	for(int i = 0; i < pl->n; i++){
		int64_t t = pl->kids[i].termed ? 0 : __atomic_load_n(&pl->idle[pl->kids[i].slot], __ATOMIC_RELAXED);
		if(t && (v < 0 || t < since)){
			v = i;
			since = t;
		}
	}
	return v;
}

static void ask_to_leave(pool_t *pl, int v, unsigned *counter){
	pl->kids[v].termed = 1;
	kill(pl->kids[v].pid, SIGTERM);
	++*counter;
}

/* the pool is full and a connection was turned away: asks children to leave after their current request so retries find
 * slots. One is asked per connection turned away in the last second (at most max/8, at least one), counting those
 * already asked and not yet gone. Prefers the child idle the longest (a keep-alive client waiting for a request that
 * may never come). The first one asked, if none is idle, is the oldest connection; further ones are always idle, so a
 * burst never cuts into busy work. */
static void evict(pool_t *pl, int64_t now){
	if(now - pl->recent_t0 > 1000){
		pl->recent = 0;
		pl->recent_t0 = now;
	}
	pl->recent++;
	int cap = pl->max / 8 > 1 ? pl->max / 8 : 1;
	int want = pl->recent < (unsigned)cap ? (int)pl->recent : cap, pending = 0;
	for(int i = 0; i < pl->n; i++)
		pending += pl->kids[i].termed;
	for(; pending < want; pending++){
		int v = idlest_kid(pl);
		if(v >= 0){
			ask_to_leave(pl, v, &pl->evicted_idle);
			continue;
		}
		if(pending)
			return;
		int oldest = -1;
		for(int i = 0; i < pl->n; i++)
			if(oldest < 0 || pl->kids[i].t0 < pl->kids[oldest].t0)
				oldest = i;
		if(oldest >= 0)
			ask_to_leave(pl, oldest, &pl->evicted_busy);
		return;
	}
}

static int prep_cfg(http_cfg_t *cfg, const http_cfg_t *user){
	*cfg = *user;
	const http_cfg_t *d = &cfg_defaults;
	if(cfg->max_conns <= 0) cfg->max_conns = d->max_conns;
	if(cfg->retry_after <= 0) cfg->retry_after = d->retry_after;
	if(cfg->idle_ms <= 0) cfg->idle_ms = d->idle_ms;
	if(cfg->header_ms <= 0) cfg->header_ms = d->header_ms;
	if(cfg->write_ms <= 0) cfg->write_ms = d->write_ms;
	if(cfg->grace_ms < 0) cfg->grace_ms = 0;
	if(cfg->pool_report_ms <= 0) cfg->pool_report_ms = d->pool_report_ms;
	if(!cfg->max_header_bytes) cfg->max_header_bytes = d->max_header_bytes;
	if(!cfg->max_headers) cfg->max_headers = d->max_headers;
	if(!cfg->max_url) cfg->max_url = d->max_url;
	if(!cfg->max_body) cfg->max_body = d->max_body;
	if(cfg->cors.credentials)
		for(size_t i = 0; i < cfg->cors.norigins; i++)
			if(!strcmp(cfg->cors.origins[i], "*"))
				return errno = EINVAL, -1;

#ifndef OSAL_HAVE_PEER_IDS
	if(cfg->nuids || cfg->ngids)
		return errno = ENOTSUP, -1;
#endif
	return 0;
}

static int serve_on(const http_cfg_t *user, int lfd, char *unlink_path){
	http_cfg_t cfg = *user;
	pool_t pool;
	if(pool_init(&pool, cfg.max_conns) < 0){
		close(lfd);
		free(unlink_path);
		return errno = ENOMEM, -1;
	}
	int64_t window_t0 = mono_ms();
	fcntl(lfd, F_SETFL, fcntl(lfd, F_GETFL) | O_NONBLOCK); // a connection that aborts between poll and accept must not block the master

	struct sigaction sa, old_term, old_int, old_chld, old_pipe;
	g_stop = 0; /* before the handler is in: a stop that arrives as it goes in must not be cleared */
	memset(&sa, 0, sizeof sa);
	sigemptyset(&sa.sa_mask);
	sa.sa_handler = on_stop; /* no SA_RESTART: poll must see EINTR */
	sigaction(SIGTERM, &sa, &old_term);
	sigaction(SIGINT, &sa, &old_int);
	sa.sa_handler = on_chld;
	sa.sa_flags = SA_NOCLDSTOP;
	sigaction(SIGCHLD, &sa, &old_chld);
	sa.sa_handler = SIG_IGN;
	sa.sa_flags = 0;
	sigaction(SIGPIPE, &sa, &old_pipe);
	if(cfg.master_start)
		cfg.master_start(cfg.ud);

	while(!g_stop){
		reap(&pool);
		if(cfg.master_tick)
			cfg.master_tick(cfg.ud);
		int64_t tick = mono_ms();
		if(tick - window_t0 >= cfg.pool_report_ms){
			if(cfg.pool_report && pool.rejected){
				http_pool_report_t rep = { pool.rejected, pool.evicted_idle, pool.evicted_busy, cfg.max_conns, (int)(tick - window_t0) };
				cfg.pool_report(cfg.ud, &rep);
			}
			pool.rejected = pool.evicted_idle = pool.evicted_busy = 0;
			window_t0 = tick;
		}
		struct pollfd p = { lfd, POLLIN, 0 };
		int r = poll(&p, 1, SLICE_MS);
		if(r <= 0 || g_stop)
			continue;
		int fd = accept(lfd, NULL, NULL);
		if(fd < 0)
			continue;
		fcntl(fd, F_SETFD, FD_CLOEXEC);
		if(!peer_allowed(&cfg, fd)){
			refuse(&cfg, fd, 403, "peer not permitted", 0, NULL);
			continue;
		}
		reap(&pool);
		if(!pool.nfree){
			int64_t at = mono_ms();
			pool.rejected++;
			evict(&pool, at);
			reject(&cfg, fd);
			continue;
		}
		int slot = pool.freeslot[pool.nfree - 1];
		pool.idle[slot] = 0; /* busy until the child first waits for a request */
		pid_t pid = fork();
		if(pid < 0){
			reject(&cfg, fd);
			continue;
		}
		if(pid == 0){
			close(lfd);
			idle_stamp_t *idle = &pool.idle[slot];
			free(pool.kids);
			free(pool.freeslot);
			free(unlink_path);
			sigaction(SIGCHLD, &old_chld, NULL);
			serve_conn(&cfg, fd, idle);
			_exit(0);
		}
		close(fd);
		pool.nfree--;
		kid_t *k = &pool.kids[pool.n++];
		k->pid = pid;
		k->t0 = mono_ms();
		k->termed = 0;
		k->slot = slot;
	}

	/* graceful stop: no new connections; children finish their current request, then everything is reaped */
	close(lfd);
	if(unlink_path)
		unlink(unlink_path);
	for(int i = 0; i < pool.n; i++)
		kill(pool.kids[i].pid, SIGTERM);
	int64_t t0 = mono_ms();
	while(pool.n > 0){
		reap(&pool);
		if(!pool.n)
			break;
		if(mono_ms() - t0 >= cfg.grace_ms){
			for(int i = 0; i < pool.n; i++)
				kill(pool.kids[i].pid, SIGKILL);
			for(int i = 0; i < pool.n; i++){
				int st;
				while(waitpid(pool.kids[i].pid, &st, 0) < 0 && errno == EINTR)
					;
			}
			pool.n = 0;
			break;
		}
		struct timespec ts = { 0, 10 * 1000000 };
		nanosleep(&ts, NULL);
	}
	if(cfg.master_stop)
		cfg.master_stop(cfg.ud);
	sigaction(SIGTERM, &old_term, NULL);
	sigaction(SIGINT, &old_int, NULL);
	sigaction(SIGCHLD, &old_chld, NULL);
	sigaction(SIGPIPE, &old_pipe, NULL);
	pool_free(&pool);
	free(unlink_path);
	return 0;
}

int http_serve_on(const http_cfg_t *user, int lfd, char *unlink_path){
	http_cfg_t cfg;
	if(prep_cfg(&cfg, user)){
		int e = errno;
		close(lfd);
		if(unlink_path)
			unlink(unlink_path);
		free(unlink_path);
		return errno = e, -1;
	}
	return serve_on(&cfg, lfd, unlink_path);
}

int http_serve(const http_cfg_t *user){
	http_cfg_t cfg;
	if(prep_cfg(&cfg, user))
		return -1;
	char *unlink_path = NULL;
	int lfd = http_listen(cfg.listen, cfg.socket_mode, &unlink_path);
	if(lfd < 0)
		return -1;
	return serve_on(&cfg, lfd, unlink_path);
}
