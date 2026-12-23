/* Generic HTTP server: real master and children over unix/tcp sockets, driven by a tiny in-test client. */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE 1 /* glibc declares strcasestr under this feature macro */
#endif
#include <ctype.h>
#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <poll.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/un.h>
#include <sys/wait.h>
#include <netinet/in.h>
#include <time.h>
#include <unistd.h>

#include "http.h"
#include "mono.h"
#include "zc.h"
#include "../core/check.h"
#include "../core/shard.h"
#include "../core/tmphelp.h"

#define SCHECK(got, want) do{ const char *g_ = (got); if(!g_ || strcmp(g_, (want))){ fprintf(stderr, "%s:%d: got [%s] want [%s]\n", __FILE__, __LINE__, g_ ? g_ : "(null)", (want)); exit(1); } }while(0)

static char tmpdir[64];
static int seq;

static void sleep_ms(int ms){
	struct timespec ts = { ms / 1000, (ms % 1000) * 1000000L }, rem;
	while(nanosleep(&ts, &rem) < 0 && errno == EINTR)
		ts = rem;
}

/* ------------------------------------------------------------------ handlers */

static int h_echo(http_req_t *req, http_resp_t *resp, void *ud){
	(void)ud;
	char out[512];
	const char *q = http_req_query(req, "q");
	int n = snprintf(out, sizeof out, "name=%s q=%s n=%zu", http_req_param(req, "name"), q ? q : "-", http_req_nquery(req));
	return http_resp_send(resp, out, (size_t)n);
}

static int h_upload(http_req_t *req, http_resp_t *resp, void *ud){
	(void)ud;
	char buf[512], out[64];
	size_t total = 0;
	unsigned sum = 0;
	ssize_t n;
	while((n = http_req_read(req, buf, sizeof buf)) > 0){
		total += (size_t)n;
		for(ssize_t i = 0; i < n; i++)
			sum += (unsigned char)buf[i];
	}
	if(n < 0)
		return http_req_error(req) ? http_req_error(req) : 400;
	int k = snprintf(out, sizeof out, "len=%zu sum=%u", total, sum);
	return http_resp_send(resp, out, (size_t)k);
}

static int h_doc(http_req_t *req, http_resp_t *resp, void *ud){
	(void)req; (void)ud;
	http_resp_header(resp, "Content-Type", "text/plain");
	http_resp_header(resp, "X-lg-id", "abc");
	return http_resp_send(resp, "hello", 5);
}

static int h_stream(http_req_t *req, http_resp_t *resp, void *ud){
	(void)req; (void)ud;
	if(http_resp_begin(resp, -1))
		return 500;
	for(int i = 0; i < 3; i++){
		char b[16];
		int n = snprintf(b, sizeof b, "chunk%d\n", i);
		if(http_resp_write(resp, b, (size_t)n) || http_resp_flush(resp))
			return 500;
		sleep_ms(200);
	}
	return 0;
}

static int h_big(http_req_t *req, http_resp_t *resp, void *ud){
	(void)req; (void)ud;
	char b[4000];
	memset(b, 'a', sizeof b);
	http_resp_header(resp, "Content-Type", "text/plain");
	return http_resp_send(resp, b, sizeof b);
}

static int h_sleep(http_req_t *req, http_resp_t *resp, void *ud){
	(void)ud;
	const char *ms = http_req_query(req, "ms");
	if(http_req_query(req, "mark")){ /* tells the test the request is in the handler */
		char path[128];
		snprintf(path, sizeof path, "%s/mark", tmpdir);
		int fd = open(path, O_WRONLY | O_CREAT, 0600);
		if(fd >= 0)
			close(fd);
	}
	sleep_ms(ms ? atoi(ms) : 700);
	return http_resp_send(resp, "slept", 5);
}

/* holds the request open for ms with http_resp_wait; records why it stopped in <tmpdir>/waited */
static int h_wait(http_req_t *req, http_resp_t *resp, void *ud){
	(void)ud;
	const char *ms = http_req_query(req, "ms");
	if(http_req_query(req, "mark")){
		char path[128];
		snprintf(path, sizeof path, "%s/mark", tmpdir);
		int fd = open(path, O_WRONLY | O_CREAT, 0600);
		if(fd >= 0)
			close(fd);
	}
	int w = http_resp_wait(resp, ms ? atoi(ms) : 700);
	const char *why = w == HTTP_WAIT_STOP ? "stop" : w == HTTP_WAIT_PEER_GONE ? "gone" : "timeout";
	char path[128];
	snprintf(path, sizeof path, "%s/waited", tmpdir);
	int fd = open(path, O_WRONLY | O_CREAT | O_TRUNC, 0600);
	if(fd >= 0){
		(void)!write(fd, why, strlen(why));
		close(fd);
	}
	return http_resp_send(resp, why, strlen(why));
}

/* holds the way lgd's glue does, in short waits with work between them: after the first wait it marks, then works for
 * ?gap= ms (looking for news: busy, but still holding), then waits again. ?pre=1 starts the hold with http_resp_hold and
 * works before its first wait instead */
static int h_hold(http_req_t *req, http_resp_t *resp, void *ud){
	(void)ud;
	const char *gap = http_req_query(req, "gap");
	int w = HTTP_WAIT_TIMEOUT;
	if(http_req_query(req, "pre"))
		http_resp_hold(resp);
	else
		w = http_resp_wait(resp, 20);
	if(w == HTTP_WAIT_TIMEOUT){
		char path[128];
		snprintf(path, sizeof path, "%s/mark", tmpdir);
		int fd = open(path, O_WRONLY | O_CREAT, 0600);
		if(fd >= 0)
			close(fd);
		struct timespec ts = { 0, 0 };
		int ms = gap ? atoi(gap) : 1000;
		ts.tv_sec = ms / 1000;
		ts.tv_nsec = (long)(ms % 1000) * 1000000;
		while(nanosleep(&ts, &ts) && EINTR == errno)
			;
		w = http_resp_wait(resp, 20000);
	}
	http_resp_unhold(resp);
	const char *why = w == HTTP_WAIT_STOP ? "stop" : w == HTTP_WAIT_PEER_GONE ? "gone" : "timeout";
	return http_resp_send(resp, why, strlen(why));
}

/* what the last h_wait recorded ("" if nothing yet), polling up to ~3 s for it to appear */
static const char *waited(char *buf, size_t cap){
	char path[128];
	snprintf(path, sizeof path, "%s/waited", tmpdir);
	for(int i = 0; i < 300; i++){
		FILE *f = fopen(path, "r");
		if(f){
			size_t n = fread(buf, 1, cap - 1, f);
			fclose(f);
			if(n){
				buf[n] = 0;
				unlink(path);
				return buf;
			}
		}
		sleep_ms(10);
	}
	buf[0] = 0;
	return buf;
}

static void wait_mark(void){
	char path[128];
	snprintf(path, sizeof path, "%s/mark", tmpdir);
	for(int i = 0; i < 1000; i++){
		if(!access(path, F_OK)){
			unlink(path);
			return;
		}
		sleep_ms(10);
	}
	CHECK(!"the handler never started");
}

static int h_info(http_req_t *req, http_resp_t *resp, void *ud){
	(void)ud;
	char out[128];
	size_t n = http_req_nquery(req);
	http_kv_t last = n ? http_req_query_at(req, n - 1) : (http_kv_t){ "-", "-" };
	int k = snprintf(out, sizeof out, "n=%zu %s=%s cl=%lld", n, last.key, last.val, (long long)http_req_content_length(req));
	return http_resp_send(resp, out, (size_t)k);
}

static int h_fail(http_req_t *req, http_resp_t *resp, void *ud){ (void)req; (void)resp; (void)ud; return 418; }
static int h_none(http_req_t *req, http_resp_t *resp, void *ud){ (void)req; (void)resp; (void)ud; return 0; }

/* one header value far larger than the response header buffer's first allocation */
static int h_longhdr(http_req_t *req, http_resp_t *resp, void *ud){
	(void)req; (void)ud;
	char v[2000];
	memset(v, 'v', sizeof v - 1);
	v[sizeof v - 1] = 0;
	return http_resp_header(resp, "X-Long", v) ? 500 : http_resp_send(resp, "ok", 2);
}

/* more body than the declared length: the write is refused and nothing goes out */
static int h_overrun(http_req_t *req, http_resp_t *resp, void *ud){
	(void)req; (void)ud;
	if(http_resp_begin(resp, 5))
		return 500;
	return http_resp_write(resp, "0123456789", 10) == -1 ? 0 : 500;
}

/* less body than the declared length, after the head went out: the server hangs up */
static int h_short(http_req_t *req, http_resp_t *resp, void *ud){
	(void)req; (void)ud;
	if(http_resp_begin(resp, 10) || http_resp_write(resp, "hello", 5) || http_resp_flush(resp))
		return 500;
	return 0;
}

/* 4 MiB: more than a socket buffer holds, so a slow reader forces partial writes */
static int h_huge(http_req_t *req, http_resp_t *resp, void *ud){
	(void)req; (void)ud;
	size_t n = (size_t)4 << 20;
	char *b = malloc(n);
	if(!b)
		return 500;
	memset(b, 'h', n);
	http_resp_header(resp, "Content-Type", "application/octet-stream");
	int rc = http_resp_send(resp, b, n);
	free(b);
	return rc;
}

/* waits before reading the body, so a client that sent Expect: 100-continue and left is gone by then */
static int h_slowup(http_req_t *req, http_resp_t *resp, void *ud){
	sleep_ms(300);
	return h_upload(req, resp, ud);
}

static const http_route_t routes[] = {
	{ "GET", "/longhdr", h_longhdr, NULL, 0 },
	{ "GET", "/overrun", h_overrun, NULL, 0 },
	{ "GET", "/short", h_short, NULL, 0 },
	{ "GET", "/huge", h_huge, NULL, 0 },
	{ "GET", "/nofn", NULL, NULL, 0 },
	{ "POST", "/slowup", h_slowup, NULL, 0 },
	{ "POST", "/info", h_info, NULL, 0 },
	{ "POST", "/small", h_upload, NULL, 10 },
	{ "POST", "/roomy", h_upload, NULL, 5000 },
	{ "GET", "/echo/<name>", h_echo, NULL, 0 },
	{ "POST", "/upload", h_upload, NULL, 0 },
	{ "GET", "/doc", h_doc, NULL, 0 },
	{ "GET", "/stream", h_stream, NULL, 0 },
	{ "GET", "/sleep", h_sleep, NULL, 0 },
	{ "GET", "/wait", h_wait, NULL, 0 },
	{ "GET", "/hold", h_hold, NULL, 0 },
	{ "GET", "/big", h_big, NULL, 0 },
	{ "GET", "/fail", h_fail, NULL, 0 },
	{ "GET", "/none", h_none, NULL, 0 },
	{ "GETX", "/getx", h_none, NULL, 0 },
};

/* ------------------------------------------------------------------ server harness */

/* how long a response may pause: generous, since only a failure waits it out, and a loaded machine can take seconds to
 * fork the connection's child (ASan on macOS) */
enum { READ_MS = 30000 };

/* the servers forked and not yet seen to exit. A failed CHECK (exit) or the alarm halts them, so a failure does not leave
 * them running and holding the output of whatever reads it; only the test process does this, not a server forked from it */
enum { MAX_SERVERS = 8 };
static pid_t servers[MAX_SERVERS];
static pid_t test_pid;

/* fork for a server: the parent gets its pid, the child 0 */
static pid_t fork_server(void){
	fflush(NULL);
	pid_t pid = fork();
	CHECK(pid >= 0);
	if(pid)
		for(int i = 0;; i++){
			CHECK(i < MAX_SERVERS);
			if(!servers[i]){
				servers[i] = pid;
				break;
			}
		}
	return pid;
}

static void forget_server(pid_t pid){
	for(int i = 0; i < MAX_SERVERS; i++)
		if(servers[i] == pid)
			servers[i] = 0;
}

/* async-signal-safe: asks each server to leave (so it takes its connection children with it), then forces it */
static void halt_servers(void){
	if(getpid() != test_pid)
		return;
	for(int i = 0; i < MAX_SERVERS; i++)
		if(servers[i])
			kill(servers[i], SIGTERM);
	for(int i = 0; i < MAX_SERVERS; i++){
		if(!servers[i])
			continue;
		int st, t = 0;
		while(waitpid(servers[i], &st, WNOHANG) == 0 && t++ < 300){
			struct timespec ts = { 0, 10000000L };
			nanosleep(&ts, NULL);
		}
		if(t > 300){
			kill(servers[i], SIGKILL);
			waitpid(servers[i], &st, 0);
		}
		servers[i] = 0;
	}
}

static void on_alarm(int sig){
	(void)sig;
	static const char msg[] = "tests/server/http.c: timed out\n";
	if(write(STDERR_FILENO, msg, sizeof msg - 1) < 0){}
	halt_servers();
	_exit(1);
}

static void wait_no_children(pid_t master);

typedef void (*tune_fn)(http_cfg_t *);

static pid_t start(tune_fn tune, char *sock){
	snprintf(sock, 108, "%s/s%d.sock", tmpdir, ++seq);
	pid_t pid = fork_server();
	if(!pid){
		http_cfg_t cfg;
		http_cfg_defaults(&cfg);
		char spec[128];
		snprintf(spec, sizeof spec, "unix:%s", sock);
		cfg.listen = spec;
		cfg.routes = routes;
		cfg.nroutes = sizeof routes / sizeof *routes;
		cfg.max_body = 1000;
		cfg.max_url = 200;
		cfg.max_header_bytes = 1024;
		cfg.max_headers = 6;
		if(tune)
			tune(&cfg);
		int rc = http_serve(&cfg);
		_exit(rc ? 1 : 0);
	}
	/* generous: it returns as soon as the server answers, and a loaded machine (ASan on macOS) can take seconds to fork it */
	for(int64_t t0 = mono_ms(); mono_ms() - t0 < 30000;){
		int st;
		if(waitpid(pid, &st, WNOHANG) == pid){
			forget_server(pid);
			fprintf(stderr, "server exited at start: %s %d\n", WIFEXITED(st) ? "status" : "signal", WIFEXITED(st) ? WEXITSTATUS(st) : WTERMSIG(st));
			CHECK(!"server came up");
		}
		int fd = socket(AF_UNIX, SOCK_STREAM, 0);
		struct sockaddr_un sa = { .sun_family = AF_UNIX };
		strcpy(sa.sun_path, sock);
		if(connect(fd, (struct sockaddr *)&sa, sizeof sa) == 0){
			/* a connect only reaches the listen queue: the server has taken the probe once it closes it, and the probe's
			 * child holds a connection slot until it is gone */
			shutdown(fd, SHUT_WR);
			char c;
			struct pollfd p = { fd, POLLIN, 0 };
			while(poll(&p, 1, READ_MS) > 0 && read(fd, &c, 1) > 0)
				;
			close(fd);
			wait_no_children(pid);
			return pid;
		}
		close(fd);
		sleep_ms(10);
	}
	CHECK(!"server did not come up");
	return 0;
}

/* waits for a master already told to leave; returns its exit status, or -1 on timeout. A second SIGTERM must not be sent: once
 * http_serve has put the default handler back, it would kill the process before it exits on its own. */
static int await_exit(pid_t pid, int wait_ms){
	int64_t t0 = mono_ms();
	int st;
	while(mono_ms() - t0 < wait_ms){
		if(waitpid(pid, &st, WNOHANG) == pid){
			forget_server(pid);
			return WIFEXITED(st) ? WEXITSTATUS(st) : 128 + WTERMSIG(st);
		}
		sleep_ms(10);
	}
	kill(pid, SIGKILL);
	waitpid(pid, &st, 0);
	forget_server(pid);
	return -1;
}

/* SIGTERM and wait; returns the master's exit status, or -1 on timeout */
static int stop(pid_t pid, int wait_ms){
	kill(pid, SIGTERM);
	return await_exit(pid, wait_ms);
}

/* ------------------------------------------------------------------ client */

typedef struct { int fd; unsigned char buf[1 << 16]; size_t len, off; } cl_t;
typedef struct { int status; char head[8192]; char *body; size_t blen; int eof; } rsp_t;
static const char *rhdr(const rsp_t *, const char *);

static void cl_open(cl_t *c, const char *sock){
	memset(c, 0, offsetof(cl_t, buf));
	c->len = c->off = 0;
	c->fd = socket(AF_UNIX, SOCK_STREAM, 0);
	struct sockaddr_un sa = { .sun_family = AF_UNIX };
	strcpy(sa.sun_path, sock);
	CHECK(connect(c->fd, (struct sockaddr *)&sa, sizeof sa) == 0);
}

static void cl_send(cl_t *c, const void *s, size_t n){
	const char *p = s;
	while(n){
		ssize_t w = send(c->fd, p, n, MSG_NOSIGNAL);
		if(w < 0 && (errno == EPIPE || errno == ECONNRESET))
			return; /* the server already answered and closed (503 over the cap, 403, 431...): the reply is what the test checks */
		CHECK(w > 0);
		p += w;
		n -= (size_t)w;
	}
}
static void cl_puts(cl_t *c, const char *s){ cl_send(c, s, strlen(s)); }

/* appends more bytes: >0 got, 0 EOF, -1 timeout */
static ssize_t cl_fill(cl_t *c, int ms){
	if(c->off == c->len)
		c->off = c->len = 0;
	CHECK(c->len < sizeof c->buf);
	struct pollfd p = { c->fd, POLLIN, 0 };
	int r = poll(&p, 1, ms);
	if(r == 0)
		return -1;
	ssize_t n = recv(c->fd, c->buf + c->len, sizeof c->buf - c->len, 0);
	if(n < 0)
		return errno == ECONNRESET ? 0 : -1;
	c->len += (size_t)n;
	return n;
}

static int cl_getc(cl_t *c, int ms){
	while(c->off == c->len){
		ssize_t n = cl_fill(c, ms);
		if(n == 0) return -1;
		if(n < 0) return -2;
	}
	return c->buf[c->off++];
}

/* true if the peer closes within ms (no more data expected) */
static int cl_eof(cl_t *c, int ms){
	int64_t t0 = mono_ms();
	while(mono_ms() - t0 < ms){
		ssize_t n = cl_fill(c, 50);
		if(n == 0)
			return 1;
		if(n > 0)
			c->off = c->len; /* discard stray bytes */
	}
	return 0;
}

static int cl_line(cl_t *c, char *out, size_t cap, int ms){
	size_t n = 0;
	for(;;){
		int ch = cl_getc(c, ms);
		if(ch < 0)
			return -1;
		if(ch == '\n'){
			if(n && out[n - 1] == '\r')
				n--;
			out[n] = 0;
			return 0;
		}
		CHECK(n + 1 < cap);
		out[n++] = (char)ch;
	}
}

/* 0 ok, -1 EOF before a response, -2 timeout */
static int cl_read(cl_t *c, rsp_t *r, int head_req){
	memset(r, 0, sizeof *r);
	size_t hn = 0;
	for(;;){
		int ch = cl_getc(c, READ_MS);
		if(ch < 0)
			return ch;
		CHECK(hn + 2 < sizeof r->head);
		r->head[hn++] = (char)ch;
		if(hn >= 4 && !memcmp(r->head + hn - 4, "\r\n\r\n", 4))
			break;
	}
	r->head[hn] = 0;
	CHECK(sscanf(r->head, "HTTP/%*d.%*d %d", &r->status) == 1);
	r->body = calloc(1, 1);
	if(r->status < 200 || head_req || r->status == 204 || r->status == 304)
		return 0;
	const char *te = rhdr(r, "Transfer-Encoding"), *cl = rhdr(r, "Content-Length");
	size_t cap = 0;
	#define PUSH(ch) do{ if(r->blen + 2 > cap){ cap = cap ? cap * 2 : 256; r->body = realloc(r->body, cap); } r->body[r->blen++] = (char)(ch); r->body[r->blen] = 0; }while(0)
	if(te && !strcasecmp(te, "chunked")){
		for(;;){
			char line[64];
			if(cl_line(c, line, sizeof line, 4000))
				return -2;
			size_t sz = strtoul(line, NULL, 16);
			if(!sz){
				cl_line(c, line, sizeof line, 4000); /* the empty line after the last chunk */
				return 0;
			}
			for(size_t i = 0; i < sz; i++){
				int ch = cl_getc(c, READ_MS);
				if(ch < 0)
					return ch;
				PUSH(ch);
			}
			CHECK(cl_line(c, line, sizeof line, 4000) == 0 && !line[0]);
		}
	}
	if(cl){
		size_t n = strtoul(cl, NULL, 10);
		for(size_t i = 0; i < n; i++){
			int ch = cl_getc(c, READ_MS);
			if(ch < 0)
				return ch;
			PUSH(ch);
		}
		return 0;
	}
	for(;;){
		int ch = cl_getc(c, READ_MS);
		if(ch == -1){
			r->eof = 1;
			return 0;
		}
		if(ch < 0)
			return ch;
		PUSH(ch);
	}
	#undef PUSH
}

static const char *rhdr(const rsp_t *r, const char *name){
	static char val[512];
	size_t nl = strlen(name);
	for(const char *p = strstr(r->head, "\r\n"); p; p = strstr(p + 2, "\r\n")){
		if(!strncasecmp(p + 2, name, nl) && p[2 + nl] == ':'){
			const char *v = p + 3 + nl;
			while(*v == ' ')
				v++;
			size_t k = strcspn(v, "\r");
			CHECK(k < sizeof val);
			memcpy(val, v, k);
			val[k] = 0;
			return val;
		}
	}
	return NULL;
}

static void rsp_free(rsp_t *r){ free(r->body); r->body = NULL; }

/* one request, one response on a fresh connection */
static int once(const char *sock, const char *req, rsp_t *r){
	cl_t *c = malloc(sizeof *c);
	cl_open(c, sock);
	cl_puts(c, req);
	int rc = cl_read(c, r, !strncmp(req, "HEAD", 4));
	close(c->fd);
	free(c);
	return rc;
}

#define GET(path) "GET " path " HTTP/1.1\r\nHost: t\r\n\r\n"

/* ------------------------------------------------------------------ tests */

static void test_basic(void){
	char sock[128];
	pid_t pid = start(NULL, sock);
	rsp_t r;
	CHECK(0 == once(sock, GET("/echo/a%20b?q=x%26y+z&r=1"), &r));
	CHECK(r.status == 200);
	CHECK(!strncmp(r.head, "HTTP/1.1 200 ", 13));
	SCHECK(r.body, "name=a b q=x&y z n=2");
	CHECK(rhdr(&r, "Date") && rhdr(&r, "Content-Length"));
	rsp_free(&r);

	/* an encoded slash stays inside one segment; the empty segment does not match <name> */
	CHECK(0 == once(sock, GET("/echo/a%2Fb"), &r));
	SCHECK(r.body, "name=a/b q=- n=0");
	rsp_free(&r);
	CHECK(0 == once(sock, GET("/echo/"), &r) && r.status == 404);
	rsp_free(&r);
	CHECK(0 == once(sock, GET("/echo/a/b"), &r) && r.status == 404);
	SCHECK(r.body, "404 Not Found\n");
	SCHECK(rhdr(&r, "Content-Type"), "text/plain; charset=utf-8");
	rsp_free(&r);

	/* wrong method on a known path: 405 + Allow; unknown path: 404 */
	CHECK(0 == once(sock, "POST /doc HTTP/1.1\r\nHost: t\r\nContent-Length: 0\r\n\r\n", &r));
	CHECK(r.status == 405);
	SCHECK(rhdr(&r, "Allow"), "GET,HEAD");
	rsp_free(&r);
	CHECK(0 == once(sock, GET("/upload"), &r) && r.status == 405);
	SCHECK(rhdr(&r, "Allow"), "POST");
	rsp_free(&r);
	/* HEAD comes with GET itself, not with a method that merely starts with it */
	CHECK(0 == once(sock, GET("/getx"), &r) && r.status == 405);
	SCHECK(rhdr(&r, "Allow"), "GETX");
	rsp_free(&r);
	CHECK(0 == once(sock, GET("/nowhere"), &r) && r.status == 404);
	CHECK(!rhdr(&r, "Allow"));
	rsp_free(&r);

	/* handler error codes and silence */
	CHECK(0 == once(sock, GET("/fail"), &r) && r.status == 418);
	SCHECK(r.body, "418 I'm a teapot\n");
	rsp_free(&r);
	CHECK(0 == once(sock, GET("/none"), &r) && r.status == 500);
	rsp_free(&r);

	/* query edge cases */
	CHECK(0 == once(sock, GET("/echo/x?q&q=2&=z&%41=%42&&"), &r));
	SCHECK(r.body, "name=x q= n=4");
	rsp_free(&r);
	CHECK(0 == once(sock, GET("/echo/x?q=%zz"), &r) && r.status == 400);
	rsp_free(&r);
	CHECK(0 == once(sock, GET("/echo/%00"), &r) && r.status == 400);
	rsp_free(&r);
	/* a bare LF or CR inside a header value is refused, not folded into the value */
	CHECK(0 == once(sock, "GET /echo/x HTTP/1.1\r\nHost: t\r\nX: a\nTransfer-Encoding: chunked\r\n\r\n", &r) && r.status == 400);
	rsp_free(&r);
	CHECK(0 == once(sock, "GET /echo/x HTTP/1.1\r\nHost: t\r\nX: a\rb\r\n\r\n", &r) && r.status == 400);
	rsp_free(&r);
	CHECK(0 == once(sock, "GET /echo/x HTTP/1.1\r\nHost: t\r\nX: a\tb\r\n\r\n", &r) && r.status == 200);
	rsp_free(&r);
	CHECK(0 == stop(pid, 3000));
}

static void test_keepalive(void){
	char sock[128];
	pid_t pid = start(NULL, sock);
	cl_t *c = malloc(sizeof *c);
	cl_open(c, sock);
	cl_puts(c, GET("/echo/1")
	        "POST /upload HTTP/1.1\r\nHost: t\r\nContent-Length: 5\r\n\r\nhello"
	        GET("/echo/2")
	        "\r\n" /* stray blank line between requests is ignored */
	        GET("/echo/3"));
	rsp_t r;
	CHECK(0 == cl_read(c, &r, 0)); SCHECK(r.body, "name=1 q=- n=0"); rsp_free(&r);
	CHECK(0 == cl_read(c, &r, 0)); SCHECK(r.body, "len=5 sum=532"); rsp_free(&r);
	CHECK(0 == cl_read(c, &r, 0)); SCHECK(r.body, "name=2 q=- n=0"); rsp_free(&r);
	CHECK(0 == cl_read(c, &r, 0)); SCHECK(r.body, "name=3 q=- n=0"); rsp_free(&r);
	/* same connection later */
	cl_puts(c, GET("/echo/4"));
	CHECK(0 == cl_read(c, &r, 0)); SCHECK(r.body, "name=4 q=- n=0"); rsp_free(&r);
	/* an unread body is drained so the next request still parses */
	cl_puts(c, "POST /doc HTTP/1.1\r\nHost: t\r\nContent-Length: 3\r\n\r\nabc" GET("/echo/5"));
	CHECK(0 == cl_read(c, &r, 0) && r.status == 405); rsp_free(&r);
	CHECK(0 == cl_read(c, &r, 0)); SCHECK(r.body, "name=5 q=- n=0"); rsp_free(&r);
	cl_puts(c, "GET /echo/6 HTTP/1.1\r\nHost: t\r\nConnection: close\r\n\r\n");
	CHECK(0 == cl_read(c, &r, 0)); SCHECK(r.body, "name=6 q=- n=0");
	SCHECK(rhdr(&r, "Connection"), "close");
	rsp_free(&r);
	CHECK(cl_eof(c, 1000));
	close(c->fd);

	/* HTTP/1.0 uses its own response version and closes, even with a known length. */
	CHECK(0 == once(sock, "GET /echo/z HTTP/1.0\r\n\r\n", &r));
	CHECK(r.status == 200);
	CHECK(!strncmp(r.head, "HTTP/1.0 200 ", 13));
	SCHECK(rhdr(&r, "Connection"), "close");
	rsp_free(&r);
	CHECK(0 == once(sock, "GET /missing HTTP/1.0\r\n\r\n", &r) && r.status == 404);
	CHECK(!strncmp(r.head, "HTTP/1.0 404 ", 13));
	rsp_free(&r);
	free(c);
	CHECK(0 == stop(pid, 3000));
}

static void test_chunked_request(void){
	char sock[128];
	pid_t pid = start(NULL, sock);
	rsp_t r;
	const char *ok = "POST /upload HTTP/1.1\r\nHost: t\r\nTransfer-Encoding: chunked\r\n\r\n"
	                 "5\r\nhello\r\n6;ext=1\r\n world\r\n0\r\nTrailer: x\r\n\r\n";
	CHECK(0 == once(sock, ok, &r) && r.status == 200);
	SCHECK(r.body, "len=11 sum=1116"); /* "hello world" */
	rsp_free(&r);

	/* chunks may arrive in pieces, and a request after it still works */
	cl_t *c = malloc(sizeof *c);
	cl_open(c, sock);
	cl_puts(c, "POST /upload HTTP/1.1\r\nHost: t\r\nTransfer-Encoding: chunked\r\n\r\n3\r\nab");
	sleep_ms(100);
	cl_puts(c, "c\r\n");
	sleep_ms(100);
	cl_puts(c, "0\r\n\r\n" GET("/echo/n"));
	CHECK(0 == cl_read(c, &r, 0)); SCHECK(r.body, "len=3 sum=294"); rsp_free(&r);
	CHECK(0 == cl_read(c, &r, 0)); SCHECK(r.body, "name=n q=- n=0"); rsp_free(&r);
	close(c->fd);
	free(c);

	CHECK(0 == once(sock, "POST /upload HTTP/1.1\r\nHost: t\r\nTransfer-Encoding: chunked\r\n\r\nzz\r\nhello\r\n0\r\n\r\n", &r) && r.status == 400);
	rsp_free(&r);
	CHECK(0 == once(sock, "POST /upload HTTP/1.1\r\nHost: t\r\nTransfer-Encoding: chunked\r\n\r\n3\r\nabcXX0\r\n\r\n", &r) && r.status == 400);
	rsp_free(&r);
	CHECK(0 == once(sock, "POST /upload HTTP/1.1\r\nHost: t\r\nTransfer-Encoding: gzip, chunked\r\n\r\n", &r) && r.status == 501);
	rsp_free(&r);
	CHECK(0 == once(sock, "POST /upload HTTP/1.1\r\nHost: t\r\nTransfer-Encoding: chunked\r\nContent-Length: 3\r\n\r\n", &r) && r.status == 400);
	rsp_free(&r);

	/* a chunk size of more than 16 hex digits is refused rather than overflowed */
	CHECK(0 == once(sock, "POST /upload HTTP/1.1\r\nHost: t\r\nTransfer-Encoding: chunked\r\n\r\n11111111111111111\r\n", &r) && r.status == 400);
	rsp_free(&r);
	/* more trailer lines than the server will skip */
	{
		char tr[1024] = "POST /upload HTTP/1.1\r\nHost: t\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n";
		size_t tn = strlen(tr);
		for(int i = 0; i < 40; i++)
			tn += (size_t)snprintf(tr + tn, sizeof tr - tn, "T%d: v\r\n", i);
		snprintf(tr + tn, sizeof tr - tn, "\r\n");
		CHECK(0 == once(sock, tr, &r) && r.status == 431);
		rsp_free(&r);
	}
	/* the connection ends inside the trailers, and inside a fixed-length body: no answer is owed, the child just leaves */
	const char *cut[] = {
		"POST /upload HTTP/1.1\r\nHost: t\r\nTransfer-Encoding: chunked\r\n\r\n0\r\nTrailer: x\r\n",
		"POST /upload HTTP/1.1\r\nHost: t\r\nContent-Length: 10\r\n\r\nabc",
		"POST /upload HTTP/1.1\r\nHost: t\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nab",
	};
	for(size_t i = 0; i < sizeof cut / sizeof *cut; i++){
		c = malloc(sizeof *c);
		cl_open(c, sock);
		cl_puts(c, cut[i]);
		shutdown(c->fd, SHUT_WR);
		CHECK(cl_eof(c, 2000));
		close(c->fd);
		free(c);
	}

	/* body over the limit while streaming chunks: the reader fails with 413 */
	char big[2200];
	int n = snprintf(big, sizeof big, "POST /upload HTTP/1.1\r\nHost: t\r\nTransfer-Encoding: chunked\r\n\r\n");
	for(int i = 0; i < 3; i++){
		n += snprintf(big + n, sizeof big - (size_t)n, "190\r\n");
		memset(big + n, 'a', 0x190);
		n += 0x190;
		n += snprintf(big + n, sizeof big - (size_t)n, "\r\n");
	}
	n += snprintf(big + n, sizeof big - (size_t)n, "0\r\n\r\n");
	c = malloc(sizeof *c);
	cl_open(c, sock);
	cl_send(c, big, (size_t)n);
	CHECK(0 == cl_read(c, &r, 0) && r.status == 413);
	rsp_free(&r);
	CHECK(cl_eof(c, 1000));
	close(c->fd);
	free(c);
	CHECK(0 == stop(pid, 3000));
}

static void test_limits(void){
	char sock[128];
	pid_t pid = start(NULL, sock);
	rsp_t r;
	/* header block over 1024 bytes */
	char *req = malloc(4096);
	int n = snprintf(req, 4096, "GET /echo/x HTTP/1.1\r\nHost: t\r\nX-Big: ");
	memset(req + n, 'a', 2000);
	n += 2000;
	snprintf(req + n, 4096 - (size_t)n, "\r\n\r\n");
	CHECK(0 == once(sock, req, &r) && r.status == 431);
	rsp_free(&r);
	/* a header block that never ends */
	{
		cl_t *c = malloc(sizeof *c);
		cl_open(c, sock);
		cl_puts(c, "GET /echo/x HTTP/1.1\r\nHost: t\r\n");
		char junk[100];
		memset(junk, 'h', sizeof junk);
		junk[sizeof junk - 1] = '\n';
		for(int i = 0; i < 20; i++)
			cl_send(c, junk, sizeof junk);
		CHECK(0 == cl_read(c, &r, 0) && r.status == 431);
		rsp_free(&r);
		close(c->fd);
		free(c);
	}
	/* too many headers (limit 6) */
	CHECK(0 == once(sock, "GET /echo/x HTTP/1.1\r\nHost: t\r\nA: 1\r\nB: 2\r\nC: 3\r\nD: 4\r\nE: 5\r\nF: 6\r\n\r\n", &r) && r.status == 431);
	rsp_free(&r);
	CHECK(0 == once(sock, "GET /echo/x HTTP/1.1\r\nHost: t\r\nA: 1\r\nB: 2\r\nC: 3\r\nD: 4\r\nE: 5\r\n\r\n", &r) && r.status == 200);
	rsp_free(&r);

	/* URL: 200 allowed, 201 not; far too long with no line ending is cut off early */
	char url[400];
	for(int len = 200; len <= 201; len++){
		n = snprintf(url, sizeof url, "GET /echo/");
		memset(url + n, 'u', (size_t)(len - 6)); /* target = "/echo/" + filler */
		n += len - 6;
		snprintf(url + n, sizeof url - (size_t)n, " HTTP/1.1\r\nHost: t\r\n\r\n");
		CHECK(0 == once(sock, url, &r) && r.status == (len == 200 ? 200 : 414));
		rsp_free(&r);
	}
	{
		cl_t *c = malloc(sizeof *c);
		cl_open(c, sock);
		cl_puts(c, "GET /");
		char junk[100];
		memset(junk, 'u', sizeof junk);
		for(int i = 0; i < 4; i++)
			cl_send(c, junk, sizeof junk);
		CHECK(0 == cl_read(c, &r, 0) && r.status == 414);
		rsp_free(&r);
		close(c->fd);
		free(c);
	}
	{
		/* the same arriving in one piece, already past the header limit */
		char blob[1100];
		memset(blob, 'u', sizeof blob);
		blob[0] = '/';
		cl_t *c = malloc(sizeof *c);
		cl_open(c, sock);
		cl_puts(c, "GET ");
		cl_send(c, blob, sizeof blob);
		CHECK(0 == cl_read(c, &r, 0) && r.status == 414);
		rsp_free(&r);
		close(c->fd);
		free(c);
	}

	/* body limit: Content-Length over 1000 is refused before any body is read */
	{
		cl_t *c = malloc(sizeof *c);
		cl_open(c, sock);
		cl_puts(c, "POST /upload HTTP/1.1\r\nHost: t\r\nContent-Length: 1001\r\n\r\n");
		CHECK(0 == cl_read(c, &r, 0) && r.status == 413);
		rsp_free(&r);
		CHECK(cl_eof(c, 1000));
		close(c->fd);
		free(c);
	}
	char body[1001];
	memset(body, 'b', sizeof body);
	{
		cl_t *c = malloc(sizeof *c);
		cl_open(c, sock);
		cl_puts(c, "POST /upload HTTP/1.1\r\nHost: t\r\nContent-Length: 1000\r\n\r\n");
		cl_send(c, body, 1000);
		CHECK(0 == cl_read(c, &r, 0) && r.status == 200);
		SCHECK(r.body, "len=1000 sum=98000");
		rsp_free(&r);
		close(c->fd);
		free(c);
	}
	free(req);
	CHECK(0 == stop(pid, 3000));
}

static void test_bad_requests(void){
	char sock[128];
	pid_t pid = start(NULL, sock);
	rsp_t r;
	const char *bad[] = {
		"GARBAGE\r\n\r\n",
		"GET\r\n\r\n",
		"GET /x\r\n\r\n",
		"GET x HTTP/1.1\r\nHost: t\r\n\r\n",
		"GET * HTTP/1.1\r\nHost: t\r\n\r\n",
		"GET /x HTTP/1.1\r\n\r\n",                                /* HTTP/1.1 needs Host */
		"GET /x HTTP/1.1\r\nHost: t\r\nno colon here\r\n\r\n",
		"GET /x HTTP/1.1\r\nHost: t\r\n folded: y\r\n\r\n",
		"GET /x HTTP/1.1\r\nHost: t\r\nBad Name: y\r\n\r\n",
		"POST /upload HTTP/1.1\r\nHost: t\r\nContent-Length: abc\r\n\r\n",
		"POST /upload HTTP/1.1\r\nHost: t\r\nContent-Length: 1\r\nContent-Length: 2\r\n\r\n",
		"POST /upload HTTP/1.1\r\nHost: t\r\nContent-Length: -1\r\n\r\n",
		"GET /x y HTTP/1.1\r\nHost: t\r\n\r\n",
		" /x HTTP/1.1\r\nHost: t\r\n\r\n",                          /* empty method */
		"ABCDEFGHIJKLMNOPQ /x HTTP/1.1\r\nHost: t\r\n\r\n",        /* method over 16 bytes */
		"G(T /x HTTP/1.1\r\nHost: t\r\n\r\n",                      /* method with a non-token byte */
		"GET /x\ty HTTP/1.1\r\nHost: t\r\n\r\n",                   /* control byte in the target */
		"GET /x\x7f HTTP/1.1\r\nHost: t\r\n\r\n",
		"GET /x%zz HTTP/1.1\r\nHost: t\r\n\r\n",                   /* bad escape in the path */
		"GET /x?a=%4 HTTP/1.1\r\nHost: t\r\n\r\n",                 /* bad escape in the query */
		"GET /x HTTP/1.1\r\nHost: t\r\n: nameless\r\n\r\n",
		"GET /x HTTP/1.1\r\nHost: t\r\nA\tB: y\r\n\r\n",           /* tab inside a header name */
		"POST /upload HTTP/1.1\r\nHost: t\r\nContent-Length: 99999999999999999999\r\n\r\n", /* too many digits */
		"POST /upload HTTP/1.1\r\nHost: t\r\nContent-Length: \r\n\r\n",
		"POST /upload HTTP/1.0\r\nTransfer-Encoding: chunked\r\n\r\n", /* chunked is HTTP/1.1 only */
	};
	for(size_t i = 0; i < sizeof bad / sizeof *bad; i++){
		CHECK(0 == once(sock, bad[i], &r));
		if(r.status != 400)
			fprintf(stderr, "case %zu: status %d\n", i, r.status);
		CHECK(r.status == 400);
		if(strstr(bad[i], "HTTP/1.0")) /* known version, even on a framing error */
			CHECK(!strncmp(r.head, "HTTP/1.0 400 ", 13));
		SCHECK(rhdr(&r, "Connection"), "close");
		rsp_free(&r);
	}
	CHECK(0 == once(sock, "GET /x HTTP/2.0\r\nHost: t\r\n\r\n", &r) && r.status == 505);
	rsp_free(&r);
	CHECK(0 == once(sock, "GET /x HTTP/1.1\r\nHost: t\r\nExpect: tea\r\n\r\n", &r) && r.status == 417);
	rsp_free(&r);
	/* a NUL byte anywhere in the head is refused */
	{
		static const char nul[] = "GET /x HTTP/1.1\r\nHost: t\r\nX-Nul: a\0b\r\n\r\n";
		cl_t *nc = malloc(sizeof *nc);
		cl_open(nc, sock);
		cl_send(nc, nul, sizeof nul - 1);
		CHECK(0 == cl_read(nc, &r, 0) && r.status == 400);
		rsp_free(&r);
		close(nc->fd);
		free(nc);
	}
	/* blanks around a header value are trimmed */
	CHECK(0 == once(sock, "GET /echo/h HTTP/1.1\r\nHost: t \t\r\nX-Pad:   v \t \r\n\r\n", &r) && r.status == 200);
	SCHECK(r.body, "name=h q=- n=0");
	rsp_free(&r);
	/* identical repeated Content-Length is fine */
	CHECK(0 == once(sock, "POST /upload HTTP/1.1\r\nHost: t\r\nContent-Length: 2\r\nContent-Length: 2\r\n\r\nhi", &r) && r.status == 200);
	rsp_free(&r);
	/* EOF in the middle of a request is dropped quietly (or answered 400), never hangs the child */
	cl_t *c = malloc(sizeof *c);
	cl_open(c, sock);
	cl_puts(c, "GET /x HTT");
	shutdown(c->fd, SHUT_WR);
	cl_eof(c, 1000);
	close(c->fd);
	free(c);
	CHECK(0 == stop(pid, 3000));
}

static void tune_many_headers(http_cfg_t *c){ c->max_headers = 40; }

/* the header table grows past its first allocation (16) and still honors max_headers */
static void test_many_headers(void){
	char sock[128];
	pid_t pid = start(tune_many_headers, sock);
	rsp_t r;
	for(int total = 40; total <= 41; total++){ /* Host counts: 40 headers are accepted, 41 are not */
		char req[1024] = "GET /echo/m HTTP/1.1\r\nHost: t\r\n";
		size_t len = strlen(req);
		for(int i = 1; i < total; i++)
			len += (size_t)snprintf(req + len, sizeof req - len, "H%d: v\r\n", i);
		snprintf(req + len, sizeof req - len, "\r\n");
		CHECK(0 == once(sock, req, &r));
		CHECK(r.status == (total == 40 ? 200 : 431));
		rsp_free(&r);
	}
	CHECK(0 == stop(pid, 3000));
}

static void tune_idle(http_cfg_t *c){ c->idle_ms = 400; c->header_ms = 600; }

static void test_idle(void){
	char sock[128];
	pid_t pid = start(tune_idle, sock);
	cl_t *c = malloc(sizeof *c);
	rsp_t r;
	/* nothing ever sent: silent close */
	cl_open(c, sock);
	int64_t t0 = mono_ms();
	CHECK(cl_eof(c, 3000));
	CHECK(mono_ms() - t0 >= 300);
	close(c->fd);
	/* idle between requests */
	cl_open(c, sock);
	cl_puts(c, GET("/echo/1"));
	CHECK(0 == cl_read(c, &r, 0) && r.status == 200);
	rsp_free(&r);
	t0 = mono_ms();
	CHECK(cl_eof(c, 3000));
	CHECK(mono_ms() - t0 >= 300);
	close(c->fd);
	/* a request that stalls halfway gets 408 */
	cl_open(c, sock);
	cl_puts(c, "GET /echo/1 HTTP/1.1\r\nHost: ");
	CHECK(0 == cl_read(c, &r, 0) && r.status == 408);
	rsp_free(&r);
	close(c->fd);
	/* ...and so does a stalled body */
	cl_open(c, sock);
	cl_puts(c, "POST /upload HTTP/1.1\r\nHost: t\r\nContent-Length: 10\r\n\r\nabc");
	CHECK(0 == cl_read(c, &r, 0) && r.status == 408);
	rsp_free(&r);
	close(c->fd);
	/* slow but steady headers beat the per-read limit yet not the overall header deadline */
	cl_open(c, sock);
	cl_puts(c, "GET /echo/1 HTTP/1.1\r\n");
	for(int i = 0; i < 6; i++){
		sleep_ms(150);
		if(send(c->fd, "X: y\r\n", 6, MSG_NOSIGNAL) < 0)
			break;
	}
	CHECK(0 == cl_read(c, &r, 0) && r.status == 408);
	rsp_free(&r);
	close(c->fd);
	free(c);
	CHECK(0 == stop(pid, 3000));
}

static void tune_header(http_cfg_t *c){ c->idle_ms = 3000; c->header_ms = 400; }

static void test_header_timeout(void){
	char sock[128];
	pid_t pid = start(tune_header, sock);
	cl_t *c = malloc(sizeof *c);
	rsp_t r;
	/* a header drip that outlasts header_ms is cut off even though each read is well within idle_ms */
	cl_open(c, sock);
	cl_puts(c, "GET /echo/1 HTTP/1.1\r\n");
	int64_t t0 = mono_ms();
	for(int i = 0; i < 4; i++){
		sleep_ms(150);
		if(send(c->fd, "X: y\r\n", 6, MSG_NOSIGNAL) < 0)
			break;
	}
	CHECK(0 == cl_read(c, &r, 0) && r.status == 408);
	CHECK(mono_ms() - t0 < 2500);
	rsp_free(&r);
	close(c->fd);
	/* a head with bare LF line endings never completes: it is answered 408 at header_ms */
	cl_open(c, sock);
	cl_puts(c, "GET /echo/1 HTTP/1.1\nHost: t\n\n");
	CHECK(0 == cl_read(c, &r, 0) && r.status == 408);
	rsp_free(&r);
	close(c->fd);
	/* header_ms does not govern keep-alive idle: the connection outlives it */
	cl_open(c, sock);
	cl_puts(c, GET("/echo/1"));
	CHECK(0 == cl_read(c, &r, 0) && r.status == 200);
	rsp_free(&r);
	sleep_ms(800);
	cl_puts(c, GET("/echo/2"));
	CHECK(0 == cl_read(c, &r, 0) && r.status == 200);
	rsp_free(&r);
	close(c->fd);
	free(c);
	CHECK(0 == stop(pid, 3000));
}

static void tune_requests(http_cfg_t *c){ c->max_requests = 3; }

static void test_max_requests(void){
	char sock[128];
	pid_t pid = start(tune_requests, sock);
	cl_t *c = malloc(sizeof *c);
	rsp_t r;
	cl_open(c, sock);
	for(int i = 0; i < 3; i++){
		cl_puts(c, GET("/echo/1"));
		CHECK(0 == cl_read(c, &r, 0) && r.status == 200);
		if(i < 2)
			CHECK(!rhdr(&r, "Connection"));
		else
			SCHECK(rhdr(&r, "Connection"), "close");
		rsp_free(&r);
	}
	CHECK(cl_eof(c, 1000));
	close(c->fd);
	free(c);
	CHECK(0 == stop(pid, 3000));
}

static const char *const a_origin[] = { "http://a.example" };

static void tune_cap(http_cfg_t *c){
	c->max_conns = 2;
	c->retry_after = 7;
	c->cors.origins = a_origin;
	c->cors.norigins = 1;
	c->cors.expose_headers = "Retry-After";
	c->cors.credentials = 1;
}

static void test_cap(void){
	char sock[128];
	pid_t pid = start(tune_cap, sock);
	cl_t *a = malloc(sizeof *a), *b = malloc(sizeof *b), *x = malloc(sizeof *x);
	rsp_t r;
	cl_open(a, sock);
	cl_puts(a, GET("/echo/a"));
	CHECK(0 == cl_read(a, &r, 0) && r.status == 200); rsp_free(&r);
	cl_open(b, sock);
	cl_puts(b, GET("/echo/b"));
	CHECK(0 == cl_read(b, &r, 0) && r.status == 200); rsp_free(&r);
	sleep_ms(100); /* both have gone back to waiting, a first */

	cl_open(x, sock);
	cl_puts(x, "GET /echo/x HTTP/1.1\r\nHost: t\r\nOrigin: http://a.example\r\n\r\n");
	CHECK(0 == cl_read(x, &r, 0) && r.status == 503);
	SCHECK(rhdr(&r, "Retry-After"), "7");
	SCHECK(rhdr(&r, "Access-Control-Allow-Origin"), "http://a.example");
	SCHECK(rhdr(&r, "Vary"), "Origin");
	SCHECK(rhdr(&r, "Access-Control-Expose-Headers"), "Retry-After");
	SCHECK(rhdr(&r, "Access-Control-Allow-Credentials"), "true");
	SCHECK(r.body, "503 too many connections\n");
	rsp_free(&r);
	close(x->fd);
	/* an origin not on the list gets no CORS headers */
	cl_open(x, sock);
	cl_puts(x, "GET /echo/x HTTP/1.1\r\nHost: t\r\nOrigin: http://evil.example\r\n\r\n");
	CHECK(0 == cl_read(x, &r, 0) && r.status == 503);
	CHECK(!rhdr(&r, "Access-Control-Allow-Origin"));
	rsp_free(&r);
	close(x->fd);

	/* each refusal asks the child idle the longest (a) to leave; it does so when idle, which frees a slot for the retry */
	int ok = 0;
	for(int i = 0; i < 50 && !ok; i++){
		cl_open(x, sock);
		cl_puts(x, GET("/echo/x"));
		CHECK(0 == cl_read(x, &r, 0));
		ok = r.status == 200;
		rsp_free(&r);
		close(x->fd);
		if(!ok)
			sleep_ms(50);
	}
	CHECK(ok);
	CHECK(cl_eof(a, 2000)); /* the evicted connection was closed by the server */
	/* the newer one was not touched */
	cl_puts(b, GET("/echo/b2"));
	CHECK(0 == cl_read(b, &r, 0) && r.status == 200); rsp_free(&r);
	close(b->fd);
	close(a->fd);
	free(a); free(b); free(x);
	CHECK(0 == stop(pid, 3000));
}

static void test_route_body_limit(void){
	char sock[128];
	pid_t pid = start(NULL, sock); /* the server-wide limit is 1000 bytes */
	rsp_t r;
	CHECK(0 == once(sock, "POST /small HTTP/1.1\r\nHost: t\r\nContent-Length: 10\r\n\r\n0123456789", &r) && r.status == 200);
	SCHECK(r.body, "len=10 sum=525");
	rsp_free(&r);
	CHECK(0 == once(sock, "POST /small HTTP/1.1\r\nHost: t\r\nContent-Length: 11\r\n\r\n", &r) && r.status == 413);
	rsp_free(&r);
	CHECK(0 == once(sock, "POST /small HTTP/1.1\r\nHost: t\r\nTransfer-Encoding: chunked\r\n\r\nb\r\n01234567890\r\n0\r\n\r\n", &r) && r.status == 413);
	rsp_free(&r);
	/* a route may also raise the limit above the server's */
	CHECK(0 == once(sock, "POST /upload HTTP/1.1\r\nHost: t\r\nContent-Length: 1001\r\n\r\n", &r) && r.status == 413);
	rsp_free(&r);
	char body[1201], req[160];
	memset(body, 'x', 1200);
	body[1200] = 0;
	snprintf(req, sizeof req, "POST /roomy HTTP/1.1\r\nHost: t\r\nContent-Length: 1200\r\n\r\n");
	cl_t *c = malloc(sizeof *c);
	cl_open(c, sock);
	cl_puts(c, req);
	cl_send(c, body, 1200);
	CHECK(0 == cl_read(c, &r, 0) && r.status == 200);
	SCHECK(r.body, "len=1200 sum=144000");
	rsp_free(&r);
	close(c->fd);
	free(c);
	CHECK(0 == stop(pid, 3000));
}

static void test_response_edges(void){
	char sock[128];
	pid_t pid = start(NULL, sock);
	cl_t *c = malloc(sizeof *c);
	rsp_t r;

	/* a response header bigger than the header buffer's first allocation grows it in one step */
	CHECK(0 == once(sock, GET("/longhdr"), &r) && r.status == 200);
	CHECK(strstr(r.head, "X-Long: vvvv") && strlen(r.head) > 2000);
	SCHECK(r.body, "ok");
	rsp_free(&r);

	/* a route without a handler is a server error, not a crash */
	CHECK(0 == once(sock, GET("/nofn"), &r) && r.status == 500);
	rsp_free(&r);

	/* a handler that writes past its declared length gets an error and the client gets no answer */
	cl_open(c, sock);
	cl_puts(c, GET("/overrun"));
	CHECK(-1 == cl_read(c, &r, 0));
	rsp_free(&r);
	close(c->fd);

	/* one that writes less: the head and the bytes written go out, then the connection is dropped so the framing is not reused */
	cl_open(c, sock);
	cl_puts(c, GET("/short"));
	CHECK(-1 == cl_read(c, &r, 0) && r.status == 200);
	SCHECK(rhdr(&r, "Content-Length"), "10");
	rsp_free(&r);
	close(c->fd);

	/* a reader slower than the writer: the response is larger than the socket buffers, so writes go out in pieces */
	cl_open(c, sock);
	cl_puts(c, GET("/huge"));
	sleep_ms(400);
	CHECK(0 == cl_read(c, &r, 0) && r.status == 200 && r.blen == (size_t)4 << 20);
	CHECK(r.body[0] == 'h' && r.body[r.blen - 1] == 'h');
	rsp_free(&r);
	close(c->fd);

	/* the client sends Expect: 100-continue and leaves; the server finds out when it tries to answer, and carries on */
	cl_open(c, sock);
	cl_puts(c, "POST /slowup HTTP/1.1\r\nHost: t\r\nContent-Length: 4\r\nExpect: 100-continue\r\n\r\n");
	close(c->fd);
	sleep_ms(600);
	CHECK(0 == once(sock, GET("/echo/after"), &r) && r.status == 200);
	rsp_free(&r);
	free(c);
	CHECK(0 == stop(pid, 3000));
}

static void test_head(void){
	char sock[128];
	pid_t pid = start(NULL, sock);
	cl_t *c = malloc(sizeof *c);
	rsp_t r;
	cl_open(c, sock);
	cl_puts(c, "HEAD /doc HTTP/1.1\r\nHost: t\r\n\r\n");
	CHECK(0 == cl_read(c, &r, 1) && r.status == 200);
	SCHECK(rhdr(&r, "Content-Length"), "5");
	SCHECK(rhdr(&r, "X-lg-id"), "abc");
	rsp_free(&r);
	/* no body bytes followed: the next response parses cleanly on the same connection */
	cl_puts(c, "HEAD /stream HTTP/1.1\r\nHost: t\r\n\r\n");
	CHECK(0 == cl_read(c, &r, 1) && r.status == 200);
	CHECK(!rhdr(&r, "Transfer-Encoding"));
	rsp_free(&r);
	cl_puts(c, GET("/doc"));
	CHECK(0 == cl_read(c, &r, 0) && r.status == 200);
	SCHECK(r.body, "hello");
	rsp_free(&r);
	/* HEAD on a missing route and a POST-only one */
	cl_puts(c, "HEAD /nope HTTP/1.1\r\nHost: t\r\n\r\n");
	CHECK(0 == cl_read(c, &r, 1) && r.status == 404);
	rsp_free(&r);
	cl_puts(c, "HEAD /upload HTTP/1.1\r\nHost: t\r\n\r\n");
	CHECK(0 == cl_read(c, &r, 1) && r.status == 405);
	SCHECK(rhdr(&r, "Allow"), "POST");
	rsp_free(&r);
	close(c->fd);
	free(c);
	CHECK(0 == stop(pid, 3000));
}

static void test_expect(void){
	char sock[128];
	pid_t pid = start(NULL, sock);
	cl_t *c = malloc(sizeof *c);
	rsp_t r;
	cl_open(c, sock);
	cl_puts(c, "POST /upload HTTP/1.1\r\nHost: t\r\nContent-Length: 4\r\nExpect: 100-continue\r\n\r\n");
	CHECK(0 == cl_read(c, &r, 0) && r.status == 100);
	rsp_free(&r);
	CHECK(cl_getc(c, 150) == -2); /* nothing else until the body arrives */
	cl_puts(c, "abcd");
	CHECK(0 == cl_read(c, &r, 0) && r.status == 200);
	SCHECK(r.body, "len=4 sum=394");
	rsp_free(&r);
	/* the connection is reusable afterwards */
	cl_puts(c, GET("/echo/after"));
	CHECK(0 == cl_read(c, &r, 0) && r.status == 200);
	rsp_free(&r);
	close(c->fd);

	/* refused before the body: no 100, final status directly, then the connection ends */
	cl_open(c, sock);
	cl_puts(c, "POST /upload HTTP/1.1\r\nHost: t\r\nContent-Length: 5000\r\nExpect: 100-continue\r\n\r\n");
	CHECK(0 == cl_read(c, &r, 0) && r.status == 413);
	rsp_free(&r);
	CHECK(cl_eof(c, 1000));
	close(c->fd);

	/* a handler that never reads the body does not send 100 either */
	cl_open(c, sock);
	cl_puts(c, "GET /doc HTTP/1.1\r\nHost: t\r\nContent-Length: 4\r\nExpect: 100-continue\r\n\r\n");
	CHECK(0 == cl_read(c, &r, 0) && r.status == 200);
	rsp_free(&r);
	CHECK(cl_eof(c, 1000));
	close(c->fd);
	free(c);
	CHECK(0 == stop(pid, 3000));
}

static const char *const star_origin[] = { "*" };

static void tune_cors(http_cfg_t *c){
	c->cors.origins = a_origin;
	c->cors.norigins = 1;
	c->cors.expose_headers = "Location, X-lg-id";
	c->cors.max_age = 600;
	c->cors.credentials = 1;
	c->cors.allow_headers = "Content-Type, X-Trace";
}
static void tune_cors_star(http_cfg_t *c){
	c->cors.origins = star_origin;
	c->cors.norigins = 1;
}

static void test_cors(void){
	char sock[128];
	rsp_t r;
	/* default off: preflight is just an unsupported method, and no CORS headers anywhere */
	pid_t pid = start(NULL, sock);
	CHECK(0 == once(sock, "OPTIONS /doc HTTP/1.1\r\nHost: t\r\nOrigin: http://a.example\r\nAccess-Control-Request-Method: GET\r\n\r\n", &r));
	CHECK(r.status == 405);
	CHECK(!rhdr(&r, "Access-Control-Allow-Origin"));
	rsp_free(&r);
	CHECK(0 == once(sock, "GET /doc HTTP/1.1\r\nHost: t\r\nOrigin: http://a.example\r\n\r\n", &r) && r.status == 200);
	CHECK(!rhdr(&r, "Access-Control-Allow-Origin") && !rhdr(&r, "Vary"));
	rsp_free(&r);
	CHECK(0 == stop(pid, 3000));

	pid = start(tune_cors, sock);
	CHECK(0 == once(sock, "OPTIONS /doc HTTP/1.1\r\nHost: t\r\nOrigin: http://a.example\r\nAccess-Control-Request-Method: GET\r\n\r\n", &r));
	CHECK(r.status == 204);
	CHECK(r.blen == 0);
	SCHECK(rhdr(&r, "Access-Control-Allow-Origin"), "http://a.example");
	SCHECK(rhdr(&r, "Access-Control-Allow-Methods"), "GET,HEAD,OPTIONS");
	SCHECK(rhdr(&r, "Access-Control-Allow-Headers"), "Content-Type, X-Trace");
	SCHECK(rhdr(&r, "Access-Control-Max-Age"), "600");
	SCHECK(rhdr(&r, "Access-Control-Allow-Credentials"), "true");
	SCHECK(rhdr(&r, "Vary"), "Origin");
	CHECK(!rhdr(&r, "Content-Length") && !rhdr(&r, "Transfer-Encoding"));
	rsp_free(&r);
	/* preflight for a path that does not exist is a 404, and one from a stranger is not blessed */
	CHECK(0 == once(sock, "OPTIONS /nope HTTP/1.1\r\nHost: t\r\nOrigin: http://a.example\r\nAccess-Control-Request-Method: GET\r\n\r\n", &r) && r.status == 404);
	rsp_free(&r);
	CHECK(0 == once(sock, "OPTIONS /doc HTTP/1.1\r\nHost: t\r\nOrigin: http://evil.example\r\nAccess-Control-Request-Method: GET\r\n\r\n", &r));
	CHECK(r.status == 204 && !rhdr(&r, "Access-Control-Allow-Origin") && !rhdr(&r, "Access-Control-Allow-Methods"));
	rsp_free(&r);
	/* actual requests: headers on success and on every kind of error */
	CHECK(0 == once(sock, "GET /doc HTTP/1.1\r\nHost: t\r\nOrigin: http://a.example\r\n\r\n", &r) && r.status == 200);
	SCHECK(rhdr(&r, "Access-Control-Allow-Origin"), "http://a.example");
	SCHECK(rhdr(&r, "Access-Control-Expose-Headers"), "Location, X-lg-id");
	SCHECK(rhdr(&r, "Vary"), "Origin");
	rsp_free(&r);
	const char *errs[] = {
		"GET /nope HTTP/1.1\r\nHost: t\r\nOrigin: http://a.example\r\n\r\n",
		"POST /doc HTTP/1.1\r\nHost: t\r\nOrigin: http://a.example\r\nContent-Length: 0\r\n\r\n",
		"POST /upload HTTP/1.1\r\nHost: t\r\nOrigin: http://a.example\r\nContent-Length: 5000\r\n\r\n",
		"GET /fail HTTP/1.1\r\nHost: t\r\nOrigin: http://a.example\r\n\r\n",
	};
	int want[] = { 404, 405, 413, 418 };
	for(int i = 0; i < 4; i++){
		CHECK(0 == once(sock, errs[i], &r) && r.status == want[i]);
		SCHECK(rhdr(&r, "Access-Control-Allow-Origin"), "http://a.example");
		rsp_free(&r);
	}
	/* 405 on a CORS server also advertises OPTIONS */
	CHECK(0 == once(sock, "POST /doc HTTP/1.1\r\nHost: t\r\nContent-Length: 0\r\n\r\n", &r) && r.status == 405);
	SCHECK(rhdr(&r, "Allow"), "GET,HEAD,OPTIONS");
	CHECK(!rhdr(&r, "Access-Control-Allow-Origin"));
	rsp_free(&r);
	/* a different origin: no headers */
	CHECK(0 == once(sock, "GET /doc HTTP/1.1\r\nHost: t\r\nOrigin: http://evil.example\r\n\r\n", &r) && r.status == 200);
	CHECK(!rhdr(&r, "Access-Control-Allow-Origin"));
	rsp_free(&r);
	CHECK(0 == stop(pid, 3000));

	pid = start(tune_cors_star, sock);
	CHECK(0 == once(sock, "GET /doc HTTP/1.1\r\nHost: t\r\nOrigin: http://anything.example\r\n\r\n", &r) && r.status == 200);
	SCHECK(rhdr(&r, "Access-Control-Allow-Origin"), "*");
	CHECK(!rhdr(&r, "Vary") && !rhdr(&r, "Access-Control-Allow-Credentials"));
	rsp_free(&r);
	CHECK(0 == once(sock, "OPTIONS /doc HTTP/1.1\r\nHost: t\r\nOrigin: http://x.example\r\nAccess-Control-Request-Method: POST\r\nAccess-Control-Request-Headers: x-a, x-b\r\n\r\n", &r));
	SCHECK(rhdr(&r, "Access-Control-Allow-Headers"), "x-a, x-b"); /* echoed when none configured */
	SCHECK(rhdr(&r, "Vary"), "Access-Control-Request-Headers");
	rsp_free(&r);
	CHECK(0 == stop(pid, 3000));

	/* "*" with credentials is a configuration error */
	http_cfg_t cfg;
	http_cfg_defaults(&cfg);
	cfg.listen = "unix:/nonexistent-dir/x.sock";
	cfg.cors.origins = star_origin;
	cfg.cors.norigins = 1;
	cfg.cors.credentials = 1;
	errno = 0;
	CHECK(http_serve(&cfg) == -1 && errno == EINVAL);
}

static uid_t other_uid, my_uid;
static gid_t other_gid, my_gid;
static void tune_deny_uid(http_cfg_t *c){ c->allow_uids = &other_uid; c->nuids = 1; }
static void tune_allow_uid(http_cfg_t *c){ c->allow_uids = &my_uid; c->nuids = 1; }
static void tune_deny_gid(http_cfg_t *c){ c->allow_gids = &other_gid; c->ngids = 1; }
static void tune_allow_gid(http_cfg_t *c){ c->allow_uids = &other_uid; c->nuids = 1; c->allow_gids = &my_gid; c->ngids = 1; }

static void test_peer(void){
	char sock[128];
	rsp_t r;
	my_uid = geteuid();
	other_uid = my_uid + 1;
	my_gid = getegid();
	other_gid = my_gid + 1;
	pid_t pid = start(tune_deny_uid, sock);
	CHECK(0 == once(sock, GET("/echo/x"), &r) && r.status == 403);
	SCHECK(r.body, "403 peer not permitted\n");
	rsp_free(&r);
	CHECK(0 == stop(pid, 3000));
	pid = start(tune_deny_gid, sock);
	CHECK(0 == once(sock, GET("/echo/x"), &r) && r.status == 403);
	rsp_free(&r);
	CHECK(0 == stop(pid, 3000));
	pid = start(tune_allow_uid, sock);
	CHECK(0 == once(sock, GET("/echo/x"), &r) && r.status == 200);
	rsp_free(&r);
	CHECK(0 == stop(pid, 3000));
	pid = start(tune_allow_gid, sock); /* uid does not match, gid does: allowed */
	CHECK(0 == once(sock, GET("/echo/x"), &r) && r.status == 200);
	rsp_free(&r);
	CHECK(0 == stop(pid, 3000));
}

static void test_streaming(void){
	char sock[128];
	pid_t pid = start(NULL, sock);
	cl_t *c = malloc(sizeof *c);
	rsp_t r;
	cl_open(c, sock);
	cl_puts(c, GET("/stream"));
	/* the first chunk is on the wire long before the handler finishes */
	int64_t t0 = mono_ms();
	for(;;){
		CHECK(cl_fill(c, 3000) > 0);
		c->buf[c->len] = 0;
		if(strstr((char *)c->buf, "chunk0"))
			break;
	}
	CHECK(mono_ms() - t0 < 300);
	CHECK(!strstr((char *)c->buf, "chunk2") && !strstr((char *)c->buf, "\r\n0\r\n\r\n"));
	CHECK(0 == cl_read(c, &r, 0) && r.status == 200);
	SCHECK(rhdr(&r, "Transfer-Encoding"), "chunked");
	CHECK(!rhdr(&r, "Content-Length"));
	SCHECK(r.body, "chunk0\nchunk1\nchunk2\n");
	rsp_free(&r);
	/* chunked end leaves the connection reusable */
	cl_puts(c, GET("/echo/again"));
	CHECK(0 == cl_read(c, &r, 0) && r.status == 200);
	rsp_free(&r);
	close(c->fd);

	/* HTTP/1.0 gets a close-delimited body */
	cl_open(c, sock);
	cl_puts(c, "GET /stream HTTP/1.0\r\n\r\n");
	CHECK(0 == cl_read(c, &r, 0) && r.status == 200);
	CHECK(!strncmp(r.head, "HTTP/1.0 200 ", 13));
	CHECK(!rhdr(&r, "Transfer-Encoding") && !rhdr(&r, "Content-Length"));
	SCHECK(rhdr(&r, "Connection"), "close");
	CHECK(r.eof);
	SCHECK(r.body, "chunk0\nchunk1\nchunk2\n");
	rsp_free(&r);
	close(c->fd);
	free(c);
	CHECK(0 == stop(pid, 3000));
}

static void test_shutdown(void){
	char sock[128];
	pid_t pid = start(NULL, sock);
	cl_t *idle = malloc(sizeof *idle), *busy = malloc(sizeof *busy);
	rsp_t r;
	cl_open(idle, sock);
	cl_puts(idle, GET("/echo/1"));
	CHECK(0 == cl_read(idle, &r, 0)); rsp_free(&r);
	cl_open(busy, sock);
	cl_puts(busy, GET("/sleep?ms=600&mark=1"));
	wait_mark();
	kill(pid, SIGTERM);
	/* the request in flight finishes, tells the client the connection is ending; the idle one is closed */
	CHECK(0 == cl_read(busy, &r, 0) && r.status == 200);
	SCHECK(r.body, "slept");
	SCHECK(rhdr(&r, "Connection"), "close");
	rsp_free(&r);
	CHECK(cl_eof(idle, 2000));
	int st, done = 0;
	for(int64_t t0 = mono_ms(); mono_ms() - t0 < 30000 && !done;){
		if(waitpid(pid, &st, WNOHANG) == pid)
			done = 1;
		else
			sleep_ms(10);
	}
	CHECK(done && WIFEXITED(st) && WEXITSTATUS(st) == 0);
	CHECK(access(sock, F_OK) != 0); /* socket file removed */
	struct sockaddr_un sa = { .sun_family = AF_UNIX };
	strcpy(sa.sun_path, sock);
	int fd = socket(AF_UNIX, SOCK_STREAM, 0);
	CHECK(connect(fd, (struct sockaddr *)&sa, sizeof sa) != 0);
	close(fd);
	close(idle->fd);
	close(busy->fd);

	free(idle); free(busy);
}

static void tune_grace(http_cfg_t *c){ c->grace_ms = 300; }

static void test_grace(void){
	char sock[128];
	pid_t pid = start(tune_grace, sock);
	cl_t *c = malloc(sizeof *c);
	rsp_t r;
	cl_open(c, sock);
	cl_puts(c, GET("/sleep?ms=8000&mark=1"));
	wait_mark(); /* the child is in the handler: now stop */
	int64_t t0 = mono_ms();
	int rc = stop(pid, 3000);
	CHECK(rc == 0);
	CHECK(mono_ms() - t0 < 2000);
	CHECK(cl_read(c, &r, 0) == -1); /* hung up without a response */
	close(c->fd);
	free(c);
}



/* how many children the master has, and how many of them are zombies: from /proc on Linux, from ps elsewhere (macOS, the BSDs) */
static void count_children(pid_t master, int *z, int *kids){
	*z = *kids = 0;
#ifdef __linux__
	DIR *d = opendir("/proc");
	CHECK(d);
	struct dirent *e;
	while((e = readdir(d))){
		if(!isdigit((unsigned char)e->d_name[0]))
			continue;
		char path[320], line[512];
		snprintf(path, sizeof path, "/proc/%s/stat", e->d_name);
		FILE *f = fopen(path, "r");
		if(!f)
			continue;
		if(fgets(line, sizeof line, f)){
			char *rp = strrchr(line, ')');
			char state;
			int ppid;
			if(rp && sscanf(rp + 2, "%c %d", &state, &ppid) == 2 && ppid == master){
				(*kids)++;
				if(state == 'Z')
					(*z)++;
			}
		}
		fclose(f);
	}
	closedir(d);
#else
	fflush(NULL);
	FILE *f = popen("ps -A -o ppid= -o stat=", "r");
	CHECK(f);
	int ppid;
	char state[16];
	while(fscanf(f, "%d %15s", &ppid, state) == 2)
		if(ppid == master){
			(*kids)++;
			if(state[0] == 'Z')
				(*z)++;
		}
	CHECK(0 == pclose(f));
#endif
}

static void wait_no_children(pid_t master){
	for(int i = 0; i < 500; i++){
		int z, kids;
		count_children(master, &z, &kids);
		if(!kids)
			return;
		sleep_ms(20);
	}
	CHECK(!"the connection children did not leave");
}

static void test_reaping(void){
	char sock[128];
	pid_t pid = start(NULL, sock);
	rsp_t r;
	for(int i = 0; i < 25; i++){
		CHECK(0 == once(sock, GET("/echo/r"), &r));
		rsp_free(&r);
	}
	/* a few abandoned connections too */
	for(int i = 0; i < 5; i++){
		cl_t *c = malloc(sizeof *c);
		cl_open(c, sock);
		cl_puts(c, "GET /echo");
		close(c->fd);
		free(c);
	}
	int z = 0, kids = 0;
	for(int i = 0; i < 100; i++){
		count_children(pid, &z, &kids);
		if(!z && !kids)
			break;
		sleep_ms(20);
	}
	CHECK(z == 0);
	CHECK(kids == 0);
	CHECK(0 == stop(pid, 3000));
}

static char hookfile[128];

static int hook_init(void *ud){
	int fd = open((const char *)ud, O_WRONLY | O_APPEND | O_CREAT, 0600);
	CHECK(fd >= 0 && write(fd, "i", 1) == 1);
	close(fd);
	return 0;
}
static void hook_exit(void *ud){
	int fd = open((const char *)ud, O_WRONLY | O_APPEND);
	if(fd >= 0 && write(fd, "e", 1) != 1)
		_exit(9);
	close(fd);
}
static int hook_fail(void *ud){ (void)ud; return 1; }

/* reads the hook file until it says init then exit, or gives up (got then holds whatever was there) */
static void hooks_wait(char *got, size_t cap){
	for(int i = 0; i < 500; i++){
		size_t n = 0;
		FILE *f = fopen(hookfile, "r");
		if(f){
			n = fread(got, 1, cap - 1, f);
			fclose(f);
		}
		got[n] = 0;
		if(!strcmp(got, "ie"))
			return;
		sleep_ms(20);
	}
}

static void tune_hooks(http_cfg_t *c){
	c->child_init = hook_init;
	c->child_exit = hook_exit;
	c->ud = hookfile;
}
static void tune_initfail(http_cfg_t *c){ c->child_init = hook_fail; }

static const char *json_error(int status, const char *msg, char *buf, size_t cap, size_t *len, void *ud){
	(void)ud;
	int n = snprintf(buf, cap, "{\"error\":%d,\"message\":\"%s\"}", status, msg ? msg : http_reason(status));
	*len = (size_t)n;
	return "application/json";
}
static void tune_json(http_cfg_t *c){
	c->error_body = json_error;
	c->max_conns = 3;
}

static void test_hooks_and_errors(void){
	char sock[128];
	rsp_t r;
	snprintf(hookfile, sizeof hookfile, "%s/hooks", tmpdir);
	pid_t pid = start(tune_hooks, sock);
	char got[16] = { 0 };
	/* start() probes with one connection: wait for its child to run both hooks, then truncate */
	hooks_wait(got, sizeof got);
	SCHECK(got, "ie");
	CHECK(0 == truncate(hookfile, 0));
	CHECK(0 == once(sock, GET("/echo/h"), &r) && r.status == 200);
	rsp_free(&r);
	hooks_wait(got, sizeof got);
	SCHECK(got, "ie");
	CHECK(0 == stop(pid, 3000));

	pid = start(tune_initfail, sock);
	CHECK(0 == once(sock, GET("/echo/h"), &r) && r.status == 500);
	rsp_free(&r);
	CHECK(0 == stop(pid, 3000));

	/* the glue picks the error format; the server's own errors (404, 400, 503) all go through it */
	pid = start(tune_json, sock);
	CHECK(0 == once(sock, GET("/nope"), &r) && r.status == 404);
	SCHECK(rhdr(&r, "Content-Type"), "application/json");
	SCHECK(r.body, "{\"error\":404,\"message\":\"Not Found\"}");
	rsp_free(&r);
	CHECK(0 == once(sock, "BAD\r\n\r\n", &r) && r.status == 400);
	SCHECK(r.body, "{\"error\":400,\"message\":\"Bad Request\"}");
	rsp_free(&r);
	cl_t *hold = malloc(3 * sizeof *hold);
	wait_no_children(pid); /* the earlier connections' children must be gone, or they count against max_conns */
	for(int i = 0; i < 3; i++){
		cl_open(&hold[i], sock);
		cl_puts(&hold[i], GET("/echo/x"));
		CHECK(0 == cl_read(&hold[i], &r, 0)); rsp_free(&r);
	}
	CHECK(0 == once(sock, GET("/echo/x"), &r) && r.status == 503);
	SCHECK(rhdr(&r, "Content-Type"), "application/json");
	rsp_free(&r);
	for(int i = 0; i < 3; i++)
		close(hold[i].fd);
	free(hold);
	CHECK(0 == stop(pid, 3000));
}

static char logfile[128];

static void log_line(const char *s, size_t n){
	int fd = open(logfile, O_WRONLY | O_APPEND | O_CREAT, 0600);
	if(fd < 0 || write(fd, s, n) != (ssize_t)n)
		_exit(9);
	close(fd);
}
static void hook_access(void *ud, const char *method, const char *path, int status, int aborted, int64_t micros){
	(void)ud;
	char b[160];
	int n = snprintf(b, sizeof b, "[%s] [%s] %d %d %d\n", method, path, status, aborted, micros >= 0);
	log_line(b, (size_t)n);
}
static void hook_tick(void *ud){
	static int first = 1; /* the master's own copy: it ticks about every 200 ms */
	(void)ud;
	if(first)
		log_line("tick\n", 5);
	first = 0;
}
static void hook_stop(void *ud){ (void)ud; log_line("stop\n", 5); }
static void tune_access(http_cfg_t *c){
	c->access = hook_access;
	c->master_tick = hook_tick;
	c->master_stop = hook_stop;
}

/* the whole log file, once it has `lines` lines (or after 3 s) */
static char *log_wait(int lines){
	static char buf[1024];
	for(int i = 0; i < 150; i++){
		buf[0] = 0;
		FILE *f = fopen(logfile, "r");
		if(f){
			size_t n = fread(buf, 1, sizeof buf - 1, f);
			buf[n] = 0;
			fclose(f);
		}
		int nl = 0;
		for(const char *p = buf; *p; p++)
			nl += *p == '\n';
		if(nl >= lines)
			break;
		sleep_ms(20);
	}
	return buf;
}

static void test_access_hooks(void){
	char sock[128];
	rsp_t r;
	snprintf(logfile, sizeof logfile, "%s/access", tmpdir);
	pid_t pid = start(tune_access, sock);
	CHECK(0 == once(sock, GET("/echo/z"), &r) && r.status == 200);
	rsp_free(&r);
	log_wait(2);
	CHECK(0 == once(sock, GET("/nope"), &r) && r.status == 404);
	rsp_free(&r);
	log_wait(3);
	CHECK(0 == once(sock, "BAD\r\n\r\n", &r) && r.status == 400); /* refused before routing: logged with no method or path */
	rsp_free(&r);
	log_wait(4);
	CHECK(0 == once(sock, "POST /info?a=1&b=two HTTP/1.1\r\nHost: t\r\nContent-Length: 3\r\n\r\nabc", &r) && r.status == 200);
	SCHECK(r.body, "n=2 b=two cl=3");
	rsp_free(&r);
	log_wait(5);
	CHECK(0 == stop(pid, 3000));
	SCHECK(log_wait(6), "tick\n[GET] [/echo/z] 200 0 1\n[GET] [/nope] 404 0 1\n[] [] 400 0 1\n[POST] [/info] 200 0 1\nstop\n");
}

static void tune_pool_idle(http_cfg_t *c){ c->max_conns = 2; }

/* a full pool asks an idle keep-alive connection to leave in preference to an older one that is busy */
static void test_pool_prefers_idle(void){
	char sock[128];
	pid_t pid = start(tune_pool_idle, sock);
	wait_no_children(pid);
	cl_t *busy = malloc(sizeof *busy), *idle = malloc(sizeof *idle), *x = malloc(sizeof *x);
	rsp_t r;
	cl_open(busy, sock); /* the older connection */
	cl_puts(busy, GET("/sleep?ms=1500&mark=1"));
	wait_mark();
	cl_open(idle, sock);
	cl_puts(idle, GET("/echo/i"));
	CHECK(0 == cl_read(idle, &r, 0) && r.status == 200); rsp_free(&r);
	sleep_ms(100); /* the idle child publishes that it is waiting just after answering */

	cl_open(x, sock);
	cl_puts(x, GET("/echo/x"));
	CHECK(0 == cl_read(x, &r, 0) && r.status == 503); rsp_free(&r);
	close(x->fd);
	CHECK(cl_eof(idle, 2000));
	/* the busy one finishes and stays a keep-alive connection */
	CHECK(0 == cl_read(busy, &r, 0) && r.status == 200);
	CHECK(!rhdr(&r, "Connection"));
	rsp_free(&r);
	cl_puts(busy, GET("/echo/again"));
	CHECK(0 == cl_read(busy, &r, 0) && r.status == 200); rsp_free(&r);
	close(busy->fd);
	close(idle->fd);
	free(busy); free(idle); free(x);
	CHECK(0 == stop(pid, 3000));
}

/* http_resp_wait: runs its time out, notices a client that hung up, and is not confused by a pipelined request */
static void test_resp_wait(void){
	char sock[128], why[16];
	pid_t pid = start(NULL, sock);
	cl_t *c = malloc(sizeof *c);
	rsp_t r;

	cl_open(c, sock);
	int64_t t0 = mono_ms();
	cl_puts(c, GET("/wait?ms=400"));
	CHECK(0 == cl_read(c, &r, 0) && r.status == 200);
	SCHECK(r.body, "timeout");
	CHECK(mono_ms() - t0 >= 350);
	rsp_free(&r);
	SCHECK(waited(why, sizeof why), "timeout");

	/* a request that arrives behind the held one waits its turn, and the first still gets its full time */
	t0 = mono_ms();
	cl_puts(c, GET("/wait?ms=400") GET("/echo/next"));
	CHECK(0 == cl_read(c, &r, 0) && r.status == 200);
	SCHECK(r.body, "timeout");
	CHECK(mono_ms() - t0 >= 350);
	rsp_free(&r);
	CHECK(0 == cl_read(c, &r, 0) && r.status == 200);
	SCHECK(r.body, "name=next q=- n=0");
	rsp_free(&r);
	close(c->fd);
	waited(why, sizeof why);

	/* the client hangs up mid-wait: the handler finds out long before the wait would have ended */
	cl_open(c, sock);
	cl_puts(c, GET("/wait?ms=20000&mark=1"));
	wait_mark();
	close(c->fd);
	SCHECK(waited(why, sizeof why), "gone");
	free(c);
	CHECK(0 == stop(pid, 3000));
}

/* a stop that arrives as soon as the server handles one (from master_start, the first moment it can) ends the serve: one that
 * came while the handlers went in used to be cleared after them, and the server ran on */
static void term_at_start(void *ud){
	(void)ud;
	raise(SIGTERM);
}

static void test_stop_at_start(void){
	char sock[108], spec[128];
	snprintf(sock, sizeof sock, "%s/s%d.sock", tmpdir, ++seq);
	snprintf(spec, sizeof spec, "unix:%s", sock);
	pid_t pid = fork_server();
	if(!pid){
		http_cfg_t cfg;
		http_cfg_defaults(&cfg);
		cfg.listen = spec;
		cfg.routes = routes;
		cfg.nroutes = sizeof routes / sizeof *routes;
		cfg.master_start = term_at_start;
		_exit(http_serve(&cfg) ? 1 : 0);
	}
	CHECK(0 == await_exit(pid, 5000));
}

/* a request to leave (SIGTERM, as a full pool and shutdown both send it) ends the wait at once */
static void test_resp_wait_stop(void){
	char sock[128], why[16];
	pid_t pid = start(NULL, sock);
	cl_t *c = malloc(sizeof *c);
	rsp_t r;
	cl_open(c, sock);
	cl_puts(c, GET("/wait?ms=20000&mark=1"));
	wait_mark();
	int64_t t0 = mono_ms();
	kill(pid, SIGTERM);
	CHECK(0 == cl_read(c, &r, 0) && r.status == 200);
	SCHECK(r.body, "stop");
	SCHECK(rhdr(&r, "Connection"), "close");
	CHECK(mono_ms() - t0 < 5000);
	rsp_free(&r);
	SCHECK(waited(why, sizeof why), "stop");
	close(c->fd);
	free(c);
	CHECK(0 == await_exit(pid, 3000));
}

/* a full pool sheds a connection that is waiting before it cuts into a busy one, even an older busy one */
static void test_pool_prefers_waiting(void){
	char sock[128];
	pid_t pid = start(tune_pool_idle, sock);
	wait_no_children(pid);
	cl_t *busy = malloc(sizeof *busy), *w = malloc(sizeof *w), *x = malloc(sizeof *x);
	rsp_t r;
	cl_open(busy, sock); /* the older connection */
	cl_puts(busy, GET("/sleep?ms=1500&mark=1"));
	wait_mark();
	cl_open(w, sock);
	cl_puts(w, GET("/wait?ms=20000&mark=1"));
	wait_mark();
	sleep_ms(100); /* the waiting child publishes that it is waiting just after it starts */

	cl_open(x, sock);
	cl_puts(x, GET("/echo/x"));
	CHECK(0 == cl_read(x, &r, 0) && r.status == 503); rsp_free(&r);
	close(x->fd);
	CHECK(0 == cl_read(w, &r, 0) && r.status == 200);
	SCHECK(r.body, "stop");
	SCHECK(rhdr(&r, "Connection"), "close");
	rsp_free(&r);
	CHECK(0 == cl_read(busy, &r, 0) && r.status == 200);
	CHECK(!rhdr(&r, "Connection"));
	rsp_free(&r);
	close(busy->fd);
	close(w->fd);
	free(busy); free(w); free(x);
	CHECK(0 == stop(pid, 3000));
}

/* a holder between its waits (looking for news) still counts as waiting: a full pool sheds it, not a keep-alive client
 * that went idle after it began holding. Its slot once went busy for those moments, and the idle client was cut instead. */
static void test_pool_sheds_holder_between_waits(void){
	/* a hold started with http_resp_hold, before any wait, counts the same */
	for(int pre = 0; pre < 2; pre++){
		char sock[128];
		pid_t pid = start(tune_pool_idle, sock);
		wait_no_children(pid);
		cl_t *h = malloc(sizeof *h), *idle = malloc(sizeof *idle), *x = malloc(sizeof *x);
		rsp_t r;
		cl_open(h, sock);
		cl_puts(h, pre ? GET("/hold?gap=1500&pre=1") : GET("/hold?gap=1500"));
		wait_mark(); /* the holder is between its waits */
		cl_open(idle, sock);
		cl_puts(idle, GET("/echo/a"));
		CHECK(0 == cl_read(idle, &r, 0) && r.status == 200); rsp_free(&r);
		sleep_ms(100); /* the idle child publishes that it is waiting just after it answers */

		cl_open(x, sock);
		cl_puts(x, GET("/echo/x"));
		CHECK(0 == cl_read(x, &r, 0) && r.status == 503); rsp_free(&r);
		close(x->fd);
		CHECK(0 == cl_read(h, &r, 0) && r.status == 200);
		SCHECK(r.body, "stop");
		rsp_free(&r);
		cl_puts(idle, GET("/echo/b")); /* the idle client kept its connection */
		CHECK(0 == cl_read(idle, &r, 0) && r.status == 200); rsp_free(&r);
		close(h->fd);
		close(idle->fd);
		free(h); free(idle); free(x);
		CHECK(0 == stop(pid, 3000));
	}
}

static void hook_pool(void *ud, const http_pool_report_t *r){
	(void)ud;
	char b[96];
	int n = snprintf(b, sizeof b, "pool %u %u %u %d\n", r->rejected, r->evicted_idle, r->evicted_busy, r->max_conns);
	log_line(b, (size_t)n);
}
static void tune_pool_report(http_cfg_t *c){
	c->max_conns = 1;
	c->pool_report = hook_pool;
	c->pool_report_ms = 300;
}

/* the master reports what a full pool did, once per window and only when something was turned away */
static void test_pool_report(void){
	char sock[128];
	rsp_t r;
	snprintf(logfile, sizeof logfile, "%s/pool", tmpdir);
	pid_t pid = start(tune_pool_report, sock);
	wait_no_children(pid);
	cl_t *a = malloc(sizeof *a), *x = malloc(sizeof *x);

	/* an idle connection is evicted */
	cl_open(a, sock);
	cl_puts(a, GET("/echo/a"));
	CHECK(0 == cl_read(a, &r, 0) && r.status == 200); rsp_free(&r);
	sleep_ms(100);
	cl_open(x, sock);
	cl_puts(x, GET("/echo/x"));
	CHECK(0 == cl_read(x, &r, 0) && r.status == 503); rsp_free(&r);
	close(x->fd);
	CHECK(cl_eof(a, 2000));
	close(a->fd);
	SCHECK(log_wait(1), "pool 1 1 0 1\n");

	/* then a busy one, with nothing idle to ask */
	wait_no_children(pid);
	cl_open(a, sock);
	cl_puts(a, GET("/sleep?ms=600&mark=1"));
	wait_mark();
	cl_open(x, sock);
	cl_puts(x, GET("/echo/x"));
	CHECK(0 == cl_read(x, &r, 0) && r.status == 503); rsp_free(&r);
	close(x->fd);
	CHECK(0 == cl_read(a, &r, 0) && r.status == 200);
	SCHECK(rhdr(&r, "Connection"), "close");
	rsp_free(&r);
	close(a->fd);
	SCHECK(log_wait(2), "pool 1 1 0 1\npool 1 0 1 1\n");

	/* quiet windows report nothing */
	sleep_ms(900);
	SCHECK(log_wait(2), "pool 1 1 0 1\npool 1 0 1 1\n");
	free(a); free(x);
	CHECK(0 == stop(pid, 3000));
}

/* the reports so far, summed, once `want` refusals are in them: a window boundary can fall between refusals, so one burst
 * may be reported as two */
static void pool_totals(unsigned want, unsigned *rejected, unsigned *evicted){
	for(int i = 0; i < 150; i++){
		*rejected = *evicted = 0;
		FILE *f = fopen(logfile, "r");
		unsigned rj, ei, eb;
		int mc;
		while(f && 4 == fscanf(f, "pool %u %u %u %d\n", &rj, &ei, &eb, &mc)){
			*rejected += rj;
			*evicted += ei;
		}
		if(f)
			fclose(f);
		if(*rejected >= want)
			return;
		sleep_ms(20);
	}
}

static void hook_slow_exit(void *ud){ (void)ud; sleep_ms(400); }
static void tune_pool_burst(http_cfg_t *c){
	c->max_conns = 16; /* a burst may ask for at most max/8 = 2 */
	c->pool_report = hook_pool;
	c->pool_report_ms = 300;
	c->child_exit = hook_slow_exit; /* an evicted child lingers, so every request to leave is still pending */
}

/* a burst of refusals asks more than one idle child to leave, up to the cap, and never more */
static void test_pool_burst(void){
	char sock[128];
	rsp_t r;
	snprintf(logfile, sizeof logfile, "%s/burst", tmpdir);
	pid_t pid = start(tune_pool_burst, sock);
	wait_no_children(pid);
	cl_t *hold = malloc(16 * sizeof *hold), *x = malloc(sizeof *x);
	for(int i = 0; i < 16; i++){
		cl_open(&hold[i], sock);
		cl_puts(&hold[i], GET("/echo/h"));
		CHECK(0 == cl_read(&hold[i], &r, 0) && r.status == 200); rsp_free(&r);
	}
	sleep_ms(100); /* every child has gone back to waiting */
	for(int i = 0; i < 3; i++){
		cl_open(x, sock);
		cl_puts(x, GET("/echo/x"));
		CHECK(0 == cl_read(x, &r, 0) && r.status == 503); rsp_free(&r);
		close(x->fd);
	}
	unsigned rejected, evicted;
	pool_totals(3, &rejected, &evicted);
	CHECK(rejected == 3 && evicted == 2);
	for(int i = 0; i < 16; i++)
		close(hold[i].fd);
	free(hold); free(x);
	CHECK(0 == stop(pid, 5000));
}

/* Over the cap on real TCP while the refused client is still sending a large body: closing with unread
 * input makes the kernel send RST, which can destroy the 503 before the client reads it. */
static void test_cap_tcp_body(void){
	char *unl;
	int lfd = http_listen("127.0.0.1:0", 0, &unl);
	CHECK(lfd >= 0 && !unl);
	struct sockaddr_in sin;
	socklen_t sl = sizeof sin;
	CHECK(0 == getsockname(lfd, (struct sockaddr *)&sin, &sl));
	pid_t pid = fork_server();
	if(!pid){
		http_cfg_t cfg;
		http_cfg_defaults(&cfg);
		char spec[32];
		snprintf(spec, sizeof spec, "fd:%d", lfd);
		cfg.listen = spec;
		cfg.routes = routes;
		cfg.nroutes = sizeof routes / sizeof *routes;
		cfg.max_conns = 1;
		cfg.retry_after = 3;
		_exit(http_serve(&cfg) ? 1 : 0);
	}
	/* a holds the only slot: its response proves the child is running */
	int a = socket(AF_INET, SOCK_STREAM, 0);
	CHECK(connect(a, (struct sockaddr *)&sin, sizeof sin) == 0);
	const char *req = GET("/echo/a");
	CHECK(write(a, req, strlen(req)) == (ssize_t)strlen(req));
	char buf[1024];
	size_t n = 0;
	struct pollfd pa = { a, POLLIN, 0 };
	buf[0] = 0;
	while(!strstr(buf, "name=a") && poll(&pa, 1, 10000) > 0){
		ssize_t k = read(a, buf + n, sizeof buf - 1 - n);
		if(k <= 0)
			break;
		buf[n += (size_t)k] = 0;
	}
	CHECK(strstr(buf, "200 OK"));

	enum { BODY = 1 << 20 };
	{
		int round = 0;
		int x = socket(AF_INET, SOCK_STREAM, 0);
		CHECK(connect(x, (struct sockaddr *)&sin, sizeof sin) == 0);
		/* the server refuses from the head alone; the body is what is left unread when it closes */
		char head[128];
		int hl = snprintf(head, sizeof head, "POST /upload HTTP/1.1\r\nHost: t\r\nContent-Length: %d\r\n\r\n", BODY);
		CHECK(write(x, head, (size_t)hl) == hl);
		char *chunk = calloc(1, 65536);
		size_t sent = 0;
		fcntl(x, F_SETFL, fcntl(x, F_GETFL) | O_NONBLOCK);
		/* send what the socket buffers take (the server has not read it), then read the answer */
		for(int i = 0; i < 16 && sent < BODY; i++){
			ssize_t w = send(x, chunk, 65536, MSG_NOSIGNAL);
			if(w <= 0)
				break;
			sent += (size_t)w;
		}
		char out[1024];
		size_t on = 0;
		out[0] = 0;
		struct pollfd px = { x, POLLIN, 0 };
		int err = 0;
		while(!strstr(out, "too many connections")){
			if(poll(&px, 1, 10000) <= 0){ err = -2; break; }
			ssize_t k = recv(x, out + on, sizeof out - 1 - on, 0);
			if(k <= 0){ err = k < 0 ? errno : -1; break; }
			out[on += (size_t)k] = 0;
		}
		if(err)
			fprintf(stderr, "round %d: read ended err=%d after %zu bytes, sent %zu\n", round, err, on, sent);
		CHECK(strstr(out, "503") && strstr(out, "Retry-After: 3") && strstr(out, "too many connections"));
		free(chunk);
		close(x);
	}
	close(a);
	CHECK(0 == stop(pid, 3000));
	close(lfd);
}

static void test_tcp_and_listen(void){
	/* tcp via an inherited, already-bound fd on an ephemeral port */
	char *unl;
	int lfd = http_listen("127.0.0.1:0", 0, &unl);
	CHECK(lfd >= 0 && !unl);
	struct sockaddr_in sin;
	socklen_t sl = sizeof sin;
	CHECK(0 == getsockname(lfd, (struct sockaddr *)&sin, &sl));
	pid_t pid = fork_server();
	if(!pid){
		http_cfg_t cfg;
		http_cfg_defaults(&cfg);
		char spec[32];
		snprintf(spec, sizeof spec, "fd:%d", lfd);
		cfg.listen = spec;
		cfg.routes = routes;
		cfg.nroutes = sizeof routes / sizeof *routes;
		_exit(http_serve(&cfg) ? 1 : 0);
	}
	int fd = socket(AF_INET, SOCK_STREAM, 0);
	CHECK(connect(fd, (struct sockaddr *)&sin, sizeof sin) == 0);
	const char *req = GET("/echo/tcp");
	CHECK(write(fd, req, strlen(req)) == (ssize_t)strlen(req));
	char buf[512];
	size_t n = 0;
	struct pollfd p = { fd, POLLIN, 0 };
	while(poll(&p, 1, 10000) > 0 && n < sizeof buf - 1){
		ssize_t k = read(fd, buf + n, sizeof buf - 1 - n);
		if(k <= 0)
			break;
		n += (size_t)k;
		buf[n] = 0;
		if(strstr(buf, "name=tcp"))
			break;
	}
	CHECK(strstr(buf, "200 OK") && strstr(buf, "name=tcp q=- n=0"));
	close(fd);
	CHECK(0 == stop(pid, 3000));
	/* an inherited fd is not closed by the server's shutdown */
	CHECK(fcntl(lfd, F_GETFD) != -1);
	close(lfd);

	/* spec parsing */
	CHECK(-1 == http_listen("nonsense", 0, &unl) && errno == EINVAL);
	CHECK(-1 == http_listen("fd:999", 0, &unl));
	CHECK(-1 == http_listen(NULL, 0, &unl) && errno == EINVAL && !unl);
	CHECK(-1 == http_listen("unix:", 0, &unl) && errno == ENAMETOOLONG);
	char longspec[256];
	memset(longspec, 'p', sizeof longspec);
	memcpy(longspec, "unix:/", 6);
	longspec[sizeof longspec - 1] = 0;
	CHECK(-1 == http_listen(longspec, 0, &unl) && errno == ENAMETOOLONG);
	CHECK(-1 == http_listen("[::1:80", 0, &unl) && errno == EINVAL);  /* no closing bracket */
	CHECK(-1 == http_listen("[::1]80", 0, &unl) && errno == EINVAL);  /* no colon after it */
	CHECK(-1 == http_listen("127.0.0.1:", 0, &unl) && errno == EINVAL); /* empty port */
	CHECK(-1 == http_listen("127.0.0.1:http", 0, &unl) && errno == EINVAL); /* ports are numeric only */
	int v6 = http_listen("[::1]:0", 0, &unl);
	if(v6 >= 0)
		close(v6);
	/* a port that already has a listener */
	int busy = http_listen("127.0.0.1:0", 0, &unl);
	CHECK(busy >= 0);
	struct sockaddr_in bsin;
	socklen_t bl = sizeof bsin;
	CHECK(0 == getsockname(busy, (struct sockaddr *)&bsin, &bl));
	char busyspec[48];
	snprintf(busyspec, sizeof busyspec, "127.0.0.1:%d", ntohs(bsin.sin_port));
	CHECK(-1 == http_listen(busyspec, 0, &unl) && errno == EADDRINUSE);
	close(busy);

	/* unix: stale file is replaced, a live listener is not */
	char path[128], spec[160];
	snprintf(path, sizeof path, "%s/stale.sock", tmpdir);
	snprintf(spec, sizeof spec, "unix:%s", path);
	int s1 = http_listen(spec, 0600, &unl);
	CHECK(s1 >= 0 && unl && !strcmp(unl, path));
	struct stat st;
	CHECK(stat(path, &st) == 0 && (st.st_mode & 0777) == 0600);
	char *unl2;
	CHECK(-1 == http_listen(spec, 0, &unl2) && errno == EADDRINUSE);
	CHECK(stat(path, &st) == 0); /* the live socket's file survived the failed attempt */
	close(s1); /* the file is left behind, as after a crash */
	CHECK(stat(path, &st) == 0);
	int s2 = http_listen(spec, 0, &unl2);
	CHECK(s2 >= 0);
	close(s2);
	unlink(path);
	/* a path that holds something other than a socket is left alone */
	int rf = open(path, O_CREAT | O_WRONLY, 0600);
	CHECK(rf >= 0);
	close(rf);
	char *unl3;
	CHECK(-1 == http_listen(spec, 0, &unl3) && errno == EEXIST);
	CHECK(lstat(path, &st) == 0 && S_ISREG(st.st_mode));
	unlink(path);
	/* bind fails when the directory is missing, and no path is handed back to unlink */
	char nodir[160];
	snprintf(nodir, sizeof nodir, "unix:%s/missing/x.sock", tmpdir);
	char *unl4 = (char *)1;
	CHECK(-1 == http_listen(nodir, 0, &unl4) && errno == ENOENT && !unl4);
	free(unl);
	free(unl2);
}

static void test_helpers(void){
	char out[32];
	CHECK(http_unescape(out, "a%20b+c", 7, 0) == 5 && !strcmp(out, "a b+c"));
	CHECK(http_unescape(out, "a%20b+c", 7, 1) == 5 && !strcmp(out, "a b c"));
	CHECK(http_unescape(out, "%4", 2, 0) == -1);
	CHECK(http_unescape(out, "%zz", 3, 0) == -1);
	CHECK(http_unescape(out, "%00", 3, 0) == -1);
	CHECK(http_unescape(out, "%C3%A9", 6, 0) == 2 && !memcmp(out, "\xc3\xa9", 3));
	CHECK(http_unescape(out, "", 0, 0) == 0 && !out[0]);
	static const struct { int code; const char *text; } reasons[] = {
		{ 100, "Continue" }, { 200, "OK" }, { 201, "Created" }, { 202, "Accepted" }, { 204, "No Content" },
		{ 206, "Partial Content" }, { 301, "Moved Permanently" }, { 302, "Found" }, { 303, "See Other" },
		{ 304, "Not Modified" }, { 307, "Temporary Redirect" }, { 308, "Permanent Redirect" }, { 400, "Bad Request" },
		{ 401, "Unauthorized" }, { 403, "Forbidden" }, { 404, "Not Found" }, { 405, "Method Not Allowed" },
		{ 406, "Not Acceptable" }, { 408, "Request Timeout" }, { 409, "Conflict" }, { 410, "Gone" },
		{ 411, "Length Required" }, { 412, "Precondition Failed" }, { 413, "Content Too Large" }, { 414, "URI Too Long" },
		{ 415, "Unsupported Media Type" }, { 416, "Range Not Satisfiable" }, { 417, "Expectation Failed" },
		{ 418, "I'm a teapot" }, { 421, "Misdirected Request" }, { 422, "Unprocessable Content" },
		{ 429, "Too Many Requests" }, { 431, "Request Header Fields Too Large" }, { 500, "Internal Server Error" },
		{ 501, "Not Implemented" }, { 502, "Bad Gateway" }, { 503, "Service Unavailable" }, { 504, "Gateway Timeout" },
		{ 505, "HTTP Version Not Supported" }, { 507, "Insufficient Storage" },
		/* codes without a name fall back to their class */
		{ 150, "Informational" }, { 299, "Success" }, { 399, "Redirect" }, { 499, "Client Error" }, { 599, "Server Error" },
	};
	for(size_t i = 0; i < sizeof reasons / sizeof *reasons; i++)
		SCHECK(http_reason(reasons[i].code), reasons[i].text);
}


static void tune_compress(http_cfg_t *c){ c->compress = 1; c->compress_min = 256; c->compress_level = -1; }
static void tune_nocompress(http_cfg_t *c){ c->compress = 0; }
/* inflate a gzip/zlib body; returns output length or -1 */
static long gunz(const char *in, size_t n, zc_wrap_t wrap, char *out, size_t cap){
	zc_inf_t *z = zc_inf_new(wrap);
	if(!z)
		return -1;
	const void *p = in;
	size_t got = cap;
	int rc = zc_inf_run(z, &p, &n, out, &got);
	zc_inf_free(z);
	return rc == ZC_END && !n ? (long)got : -1;
}

static void test_compress(void){
	char sock[128], out[8192];
	rsp_t r;
	pid_t pid = start(tune_compress, sock);
	/* gzip negotiated: chunked, Vary, round-trips */
	CHECK(0 == once(sock, "GET /big HTTP/1.1\r\nHost: t\r\nAccept-Encoding: gzip\r\n\r\n", &r) && r.status == 200);
	SCHECK(rhdr(&r, "Content-Encoding"), "gzip");
	SCHECK(rhdr(&r, "Transfer-Encoding"), "chunked");
	CHECK(!rhdr(&r, "Content-Length"));
	CHECK(rhdr(&r, "Vary") && strcasestr(rhdr(&r, "Vary"), "accept-encoding"));
	CHECK(r.blen < 200);
	CHECK(4000 == gunz(r.body, r.blen, ZC_GZIP, out, sizeof out) && out[0] == 'a' && out[3999] == 'a');
	rsp_free(&r);
	/* deflate (zlib wrapper) */
	CHECK(0 == once(sock, "GET /big HTTP/1.1\r\nHost: t\r\nAccept-Encoding: deflate\r\n\r\n", &r) && r.status == 200);
	SCHECK(rhdr(&r, "Content-Encoding"), "deflate");
	CHECK(4000 == gunz(r.body, r.blen, ZC_ZLIB, out, sizeof out));
	rsp_free(&r);
	/* gzip;q=0 and identity, no header, HTTP/1.0: plain */
	const char *plain[] = {
		"GET /big HTTP/1.1\r\nHost: t\r\nAccept-Encoding: gzip;q=0\r\n\r\n",
		"GET /big HTTP/1.1\r\nHost: t\r\nAccept-Encoding: gzip; q=0\r\n\r\n",
		"GET /big HTTP/1.1\r\nHost: t\r\nAccept-Encoding: identity\r\n\r\n",
		"GET /big HTTP/1.1\r\nHost: t\r\n\r\n",
		"GET /big HTTP/1.0\r\nAccept-Encoding: gzip\r\n\r\n",
	};
	for(size_t i = 0; i < sizeof plain / sizeof *plain; i++){
		CHECK(0 == once(sock, plain[i], &r) && r.status == 200);
		CHECK(!rhdr(&r, "Content-Encoding"));
		CHECK(r.blen == 4000);
		rsp_free(&r);
	}
	/* below compress_min: untouched */
	CHECK(0 == once(sock, "GET /doc HTTP/1.1\r\nHost: t\r\nAccept-Encoding: gzip\r\n\r\n", &r) && r.status == 200);
	CHECK(!rhdr(&r, "Content-Encoding"));
	SCHECK(r.body, "hello");
	rsp_free(&r);
	/* HEAD advertises the same headers as GET and carries no body */
	CHECK(0 == once(sock, "HEAD /big HTTP/1.1\r\nHost: t\r\nAccept-Encoding: gzip\r\n\r\n", &r) && r.status == 200);
	SCHECK(rhdr(&r, "Content-Encoding"), "gzip");
	rsp_free(&r);
	/* streamed responses are compressed and still flush per chunk; the gzip stream is complete */
	cl_t *c = malloc(sizeof *c);
	cl_open(c, sock);
	cl_puts(c, "GET /stream HTTP/1.1\r\nHost: t\r\nAccept-Encoding: gzip\r\n\r\n");
	CHECK(0 == cl_read(c, &r, 0) && r.status == 200);
	SCHECK(rhdr(&r, "Content-Encoding"), "gzip");
	CHECK(gunz(r.body, r.blen, ZC_GZIP, out, sizeof out) == 21 && !memcmp(out, "chunk0\nchunk1\nchunk2\n", 21));
	rsp_free(&r);
	/* connection still usable afterwards */
	cl_puts(c, GET("/doc"));
	CHECK(0 == cl_read(c, &r, 0) && r.status == 200);
	rsp_free(&r);
	close(c->fd);
	free(c);
	CHECK(0 == stop(pid, 3000));

	pid = start(tune_nocompress, sock);
	CHECK(0 == once(sock, "GET /big HTTP/1.1\r\nHost: t\r\nAccept-Encoding: gzip\r\n\r\n", &r) && r.status == 200);
	CHECK(!rhdr(&r, "Content-Encoding") && r.blen == 4000);
	rsp_free(&r);
	CHECK(0 == stop(pid, 3000));
}

/* ------------------------------------------------------------------ static assets */

static const char asset_text[] = "plain asset body\n";
static const unsigned char asset_gz[] = {
	0x1f, 0x8b, 0x08, 0x00, 0x00, 0x00, 0x00, 0x00, 0x02, 0x03, 0xcb, 0x48, 0xcd, 0xc9, 0xc9, 0x57, 0x48, 0xaf, 0xca, 0x2c, 0x50,
	0x48, 0x2c, 0x2e, 0x4e, 0x2d, 0xe1, 0x02, 0x00, 0x80, 0x83, 0x30, 0x65, 0x11, 0x00, 0x00, 0x00 };
static const char asset_gz_plain[] = "hello gzip asset\n";
/* a gzip header followed by an invalid deflate block */
static const unsigned char asset_badgz[] = { 0x1f, 0x8b, 0x08, 0x00, 0, 0, 0, 0, 0x02, 0x03, 0xff, 0xff, 0xff, 0xff };
/* too long to be prefixed with W/ and fit the validator buffer */
static const char asset_longetag[] = "\"0123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789\"";
static const http_asset_t assets[] = {
	{ "/s/plain", asset_text, sizeof asset_text - 1, "text/plain; charset=utf-8", 0, "\"p1\"", NULL, NULL },
	{ "/s/gz", asset_gz, sizeof asset_gz, "text/plain; charset=utf-8", 1, "\"g1\"", NULL, NULL },
	{ "/s/noetag", asset_text, sizeof asset_text - 1, "text/plain", 0, NULL, NULL, NULL },
	{ "/s/redir", NULL, 0, NULL, 0, NULL, "/s/plain", NULL },
	{ "/s/badgz", asset_badgz, sizeof asset_badgz, "text/plain", 1, NULL, NULL, NULL },
	{ "/s/longetag", asset_text, sizeof asset_text - 1, "text/plain", 0, asset_longetag, NULL, NULL },
};
static http_route_t asset_routes[32];

static void tune_assets(http_cfg_t *c){
	size_t n = sizeof routes / sizeof *routes;
	memcpy(asset_routes, routes, sizeof routes);
	n += http_asset_routes(asset_routes + n, sizeof asset_routes / sizeof *asset_routes - n, assets, sizeof assets / sizeof *assets);
	c->routes = asset_routes;
	c->nroutes = n;
	c->compress = 0;
}
static void tune_assets_compress(http_cfg_t *c){
	tune_assets(c);
	c->compress = 1;
	c->compress_min = 1;
	c->compress_level = -1;
}

static void test_assets(void){
	char sock[128], req[256];
	rsp_t r;
	pid_t pid = start(tune_assets, sock);

	/* a plain asset: validators, caching and type headers, exact length */
	CHECK(0 == once(sock, GET("/s/plain"), &r) && r.status == 200);
	CHECK(r.blen == sizeof asset_text - 1 && !memcmp(r.body, asset_text, r.blen));
	SCHECK(rhdr(&r, "Content-Type"), "text/plain; charset=utf-8");
	SCHECK(rhdr(&r, "ETag"), "W/\"p1\"");
	SCHECK(rhdr(&r, "Cache-Control"), "no-cache");
	SCHECK(rhdr(&r, "X-Content-Type-Options"), "nosniff");
	CHECK(!rhdr(&r, "Content-Encoding"));
	rsp_free(&r);

	/* HEAD: same headers, no body */
	CHECK(0 == once(sock, "HEAD /s/plain HTTP/1.1\r\nHost: t\r\n\r\n", &r) && r.status == 200 && r.blen == 0);
	SCHECK(rhdr(&r, "ETag"), "W/\"p1\"");
	SCHECK(rhdr(&r, "Content-Length"), "17");
	rsp_free(&r);

	/* If-None-Match: exact, weak, in a list and "*" match; anything else is a full answer */
	const char *hit[] = { "\"p1\"", "W/\"p1\"", "\"zz\", W/\"p1\"", "*" };
	for(size_t i = 0; i < sizeof hit / sizeof *hit; i++){
		snprintf(req, sizeof req, "GET /s/plain HTTP/1.1\r\nHost: t\r\nIf-None-Match: %s\r\n\r\n", hit[i]);
		CHECK(0 == once(sock, req, &r) && r.status == 304 && r.blen == 0);
		SCHECK(rhdr(&r, "ETag"), "W/\"p1\"");
		rsp_free(&r);
	}
	const char *miss[] = { "\"p2\"", "\"p\"", "p1", "" };
	for(size_t i = 0; i < sizeof miss / sizeof *miss; i++){
		snprintf(req, sizeof req, "GET /s/plain HTTP/1.1\r\nHost: t\r\nIf-None-Match: %s\r\n\r\n", miss[i]);
		CHECK(0 == once(sock, req, &r) && r.status == 200 && r.blen == sizeof asset_text - 1);
		rsp_free(&r);
	}

	/* no etag: no validator, If-None-Match is ignored */
	CHECK(0 == once(sock, "GET /s/noetag HTTP/1.1\r\nHost: t\r\nIf-None-Match: *\r\n\r\n", &r) && r.status == 200);
	CHECK(!rhdr(&r, "ETag") && r.blen == sizeof asset_text - 1);
	rsp_free(&r);

	/* read-only: other methods are 405 with Allow */
	CHECK(0 == once(sock, "POST /s/plain HTTP/1.1\r\nHost: t\r\nContent-Length: 0\r\n\r\n", &r) && r.status == 405);
	CHECK(rhdr(&r, "Allow") && strstr(rhdr(&r, "Allow"), "GET") && strstr(rhdr(&r, "Allow"), "HEAD"));
	rsp_free(&r);
	CHECK(0 == once(sock, GET("/s/nothing"), &r) && r.status == 404);
	rsp_free(&r);

	/* redirect */
	CHECK(0 == once(sock, GET("/s/redir"), &r) && r.status == 308 && r.blen == 0);
	SCHECK(rhdr(&r, "Location"), "/s/plain");
	rsp_free(&r);

	/* an etag that will not fit the validator buffer is dropped; the asset is still served */
	CHECK(0 == once(sock, "GET /s/longetag HTTP/1.1\r\nHost: t\r\nIf-None-Match: *\r\n\r\n", &r) && r.status == 200);
	CHECK(!rhdr(&r, "ETag") && r.blen == sizeof asset_text - 1);
	rsp_free(&r);

	/* a corrupt stored stream for a client that cannot take gzip: the head is never sent, the connection just ends */
	{
		cl_t *c = malloc(sizeof *c);
		cl_open(c, sock);
		cl_puts(c, GET("/s/badgz"));
		CHECK(-1 == cl_read(c, &r, 0));
		rsp_free(&r);
		close(c->fd);
		free(c);
	}

	/* gzip asset, client accepts gzip: the stored stream goes out untouched */
	const char *yes[] = { "gzip", "gzip, deflate", "*", "deflate;q=0.5, gzip;q=0.9" };
	for(size_t i = 0; i < sizeof yes / sizeof *yes; i++){
		snprintf(req, sizeof req, "GET /s/gz HTTP/1.1\r\nHost: t\r\nAccept-Encoding: %s\r\n\r\n", yes[i]);
		CHECK(0 == once(sock, req, &r) && r.status == 200);
		SCHECK(rhdr(&r, "Content-Encoding"), "gzip");
		CHECK(rhdr(&r, "Vary") && strcasestr(rhdr(&r, "Vary"), "accept-encoding"));
		SCHECK(rhdr(&r, "Content-Type"), "text/plain; charset=utf-8");
		SCHECK(rhdr(&r, "Content-Length"), "37");
		CHECK(r.blen == sizeof asset_gz && !memcmp(r.body, asset_gz, r.blen));
		rsp_free(&r);
	}
	/* HEAD agrees with GET */
	CHECK(0 == once(sock, "HEAD /s/gz HTTP/1.1\r\nHost: t\r\nAccept-Encoding: gzip\r\n\r\n", &r) && r.status == 200 && r.blen == 0);
	SCHECK(rhdr(&r, "Content-Encoding"), "gzip");
	rsp_free(&r);
	/* validators work on the gzip form too, and say Vary */
	CHECK(0 == once(sock, "GET /s/gz HTTP/1.1\r\nHost: t\r\nAccept-Encoding: gzip\r\nIf-None-Match: \"g1\"\r\n\r\n", &r) && r.status == 304);
	CHECK(rhdr(&r, "Vary") && !rhdr(&r, "Content-Encoding"));
	rsp_free(&r);

	/* client refuses or does not mention gzip: inflated on the fly */
	const char *no[] = { "", "identity", "gzip;q=0", "deflate", "gzip;q=0, *;q=0.5" };
	for(size_t i = 0; i < sizeof no / sizeof *no; i++){
		if(i)
			snprintf(req, sizeof req, "GET /s/gz HTTP/1.1\r\nHost: t\r\nAccept-Encoding: %s\r\n\r\n", no[i]);
		else
			snprintf(req, sizeof req, "GET /s/gz HTTP/1.1\r\nHost: t\r\n\r\n");
		CHECK(0 == once(sock, req, &r));
		CHECK(r.status == 200 && !rhdr(&r, "Content-Encoding"));
		CHECK(r.blen == sizeof asset_gz_plain - 1 && !memcmp(r.body, asset_gz_plain, r.blen));
		SCHECK(rhdr(&r, "ETag"), "W/\"g1\"");
		CHECK(rhdr(&r, "Vary"));
		rsp_free(&r);
	}
	CHECK(0 == once(sock, "HEAD /s/gz HTTP/1.1\r\nHost: t\r\n\r\n", &r) && r.status == 200 && r.blen == 0);
	CHECK(!rhdr(&r, "Content-Encoding"));
	rsp_free(&r);
	/* the connection survives an inflated answer */
	{
		cl_t *c = malloc(sizeof *c);
		cl_open(c, sock);
		cl_puts(c, GET("/s/gz"));
		CHECK(0 == cl_read(c, &r, 0));
		rsp_free(&r);
		cl_puts(c, GET("/s/plain"));
		CHECK(0 == cl_read(c, &r, 0) && r.status == 200 && r.blen == sizeof asset_text - 1);
		rsp_free(&r);
		close(c->fd);
		free(c);
	}
	CHECK(0 == stop(pid, 3000));

	/* response compression on: a gzip asset is not compressed twice, a plain one follows the usual negotiation */
	char out[256];
	pid = start(tune_assets_compress, sock);
	CHECK(0 == once(sock, "GET /s/gz HTTP/1.1\r\nHost: t\r\nAccept-Encoding: gzip\r\n\r\n", &r) && r.status == 200);
	SCHECK(rhdr(&r, "Content-Encoding"), "gzip");
	CHECK(r.blen == sizeof asset_gz && !memcmp(r.body, asset_gz, r.blen));
	rsp_free(&r);
	CHECK(0 == once(sock, "GET /s/plain HTTP/1.1\r\nHost: t\r\nAccept-Encoding: gzip\r\n\r\n", &r) && r.status == 200);
	SCHECK(rhdr(&r, "Content-Encoding"), "gzip");
	CHECK((long)(sizeof asset_text - 1) == gunz(r.body, r.blen, ZC_GZIP, out, sizeof out) && !memcmp(out, asset_text, sizeof asset_text - 1));
	rsp_free(&r);
	CHECK(0 == stop(pid, 3000));
}

static void tune_cache_default(http_cfg_t *c){
	tune_assets(c);
	c->cache_control = "no-store";
}

static void test_cache_control(void){
	char sock[128];
	rsp_t r;
	pid_t pid = start(tune_cache_default, sock);
	/* a response that says nothing gets the server-wide default; one that sets its own keeps it */
	CHECK(0 == once(sock, GET("/doc"), &r) && r.status == 200);
	SCHECK(rhdr(&r, "Cache-Control"), "no-store");
	rsp_free(&r);
	CHECK(0 == once(sock, GET("/s/plain"), &r) && r.status == 200);
	SCHECK(rhdr(&r, "Cache-Control"), "no-cache");
	CHECK(!strstr(r.head, "no-store"));
	rsp_free(&r);
	CHECK(0 == stop(pid, 3000));
}

static void (*const TESTS[])(void) = {
	test_helpers,
	test_stop_at_start,
	test_basic,
	test_keepalive,
	test_chunked_request,
	test_limits,
	test_many_headers,
	test_bad_requests,
	test_idle,
	test_header_timeout,
	test_max_requests,
	test_cap,
	test_head,
	test_response_edges,
	test_route_body_limit,
	test_expect,
	test_cors,
	test_peer,
	test_streaming,
	test_compress,
	test_assets,
	test_cache_control,
	test_shutdown,
	test_grace,
	test_reaping,
	test_hooks_and_errors,
	test_access_hooks,
	test_pool_prefers_idle,
	test_resp_wait,
	test_resp_wait_stop,
	test_pool_prefers_waiting,
	test_pool_sheds_holder_between_waits,
	test_pool_report,
	test_pool_burst,
	test_tcp_and_listen,
	test_cap_tcp_body,
};

int main(int argc, char **argv){
	t_shard_t shard = t_shard(argc, argv);
	test_pid = getpid();
	atexit(halt_servers);
	signal(SIGALRM, on_alarm);
	alarm(240);
	snprintf(tmpdir, sizeof tmpdir, "/tmp/lg-http-XXXXXX");
	t_tmpdir(tmpdir);
	signal(SIGPIPE, SIG_IGN);

	for(size_t i = 0; i < sizeof TESTS / sizeof *TESTS; i++)
		if(t_mine(shard, i))
			TESTS[i]();

	t_rmtree(tmpdir);
	puts("ok");
	return 0;
}
