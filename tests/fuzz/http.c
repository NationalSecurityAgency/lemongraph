/* Fuzz target: the HTTP server's request handling, from raw bytes on a connection to the handler and back. Each input is
 * what a client sends on one connection (pipelined requests included); the server serves it to the end through
 * serve_conn, the child's own loop, over a socketpair. A thread plays the client: it writes the input, closes its sending
 * side and reads every response, so the server never blocks. The routes read what a handler can: path parameters, the
 * query string, headers and the body (fixed, chunked, over a route's limit); one streams a compressed response.
 * http.c is included, not linked, to reach serve_conn and prep_cfg. */
#include <pthread.h>
#include <signal.h>

#include "../../server/http.c"

int LLVMFuzzerTestOneInput(const uint8_t *data, size_t n);

static int h_echo(http_req_t *req, http_resp_t *resp, void *ud){
	(void)ud;
	char out[256];
	size_t k = 0;
	const char *a = http_req_param(req, "a"), *b = http_req_param(req, "b"), *h = http_req_header(req, "x-fuzz");
	for(size_t i = 0; i < http_req_nquery(req); i++){
		http_kv_t kv = http_req_query_at(req, i);
		k += strlen(kv.key) + (kv.val ? strlen(kv.val) : 0);
	}
	int len = snprintf(out, sizeof out, "%s %s %s %zu %s", http_req_method(req), a ? a : "-", b ? b : "-", k, h ? h : "-");
	return http_resp_send(resp, out, len < 0 ? 0 : (size_t)len < sizeof out ? (size_t)len : sizeof out - 1);
}

static int h_body(http_req_t *req, http_resp_t *resp, void *ud){
	(void)ud;
	char buf[300], out[64];
	size_t total = 0;
	ssize_t got;
	while((got = http_req_read(req, buf, sizeof buf)) > 0)
		total += (size_t)got;
	if(got < 0)
		return http_req_error(req) ? http_req_error(req) : 400;
	int len = snprintf(out, sizeof out, "%zu", total);
	return http_resp_send(resp, out, (size_t)len);
}

static int h_stream(http_req_t *req, http_resp_t *resp, void *ud){
	(void)ud;
	const char *q = http_req_query(req, "n");
	int pieces = q ? atoi(q) % 8 : 2;
	if(http_resp_begin(resp, -1))
		return 0;
	for(int i = 0; i < pieces; i++){
		char piece[64];
		int len = snprintf(piece, sizeof piece, "piece %d of the streamed answer\n", i);
		if(http_resp_write(resp, piece, (size_t)len) || http_resp_flush(resp))
			return 0;
	}
	http_resp_end(resp);
	return 0;
}

static const http_route_t ROUTES[] = {
	{ "GET", "/e/<a>/<b>", h_echo, NULL, 0 },
	{ "POST", "/e/<a>/<b>", h_echo, NULL, 0 },
	{ "POST", "/body", h_body, NULL, 0 },
	{ "PUT", "/small", h_body, NULL, 16 },
	{ "GET", "/stream", h_stream, NULL, 0 },
};

static const char *const ORIGINS[] = { "https://ok.example" };

typedef struct { int fd; const uint8_t *data; size_t n; } client_t;

static void *client(void *p){
	client_t *c = p;
	for(size_t off = 0; off < c->n;){
		ssize_t w = send(c->fd, c->data + off, c->n - off, 0);
		if(w < 0 && errno == EINTR)
			continue;
		if(w <= 0)
			break; // the server closed early: what is left is never read
		off += (size_t)w;
	}
	shutdown(c->fd, SHUT_WR);
	char sink[4096];
	while(recv(c->fd, sink, sizeof sink, 0) > 0)
		;
	return NULL;
}

int LLVMFuzzerTestOneInput(const uint8_t *data, size_t n){
	signal(SIGPIPE, SIG_IGN);
	http_cfg_t user, cfg;
	http_cfg_defaults(&user);
	user.routes = ROUTES;
	user.nroutes = sizeof ROUTES / sizeof *ROUTES;
	user.max_header_bytes = 1024; // small limits, so short inputs reach the 413, 414 and 431 paths
	user.max_headers = 16;
	user.max_url = 256;
	user.max_body = 512;
	user.compress = 1;
	user.compress_min = 16;
	user.cors.origins = ORIGINS;
	user.cors.norigins = 1;
	user.cache_control = "no-store";
	user.idle_ms = user.header_ms = user.write_ms = 2000; // the client never stalls: these only bound a bug
	if(prep_cfg(&cfg, &user))
		abort();
	int sv[2];
	if(socketpair(AF_UNIX, SOCK_STREAM, 0, sv))
		abort();
	client_t c = { sv[1], data, n };
	pthread_t th;
	if(pthread_create(&th, NULL, client, &c))
		abort();
	serve_conn(&cfg, sv[0], NULL); // closes sv[0]
	pthread_join(th, NULL);
	close(sv[1]);
	return 0;
}
