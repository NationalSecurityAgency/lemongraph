#ifndef LG_SERVER_HTTP_H
#define LG_SERVER_HTTP_H

/*
 * Generic forking HTTP/1.1 server (layer 1). Knows nothing about LG, LMDB or JSON.
 *
 * Model: a master process that holds only the listening socket, accepts, forks one child per connection and reaps.
 * Each child runs a keep-alive loop and exits when the connection ends. No threads; the only global is the
 * signal flag. A handler runs in the child, so it may open whatever it likes, and must not return to the master.
 *
 * Handler contract: `int handler(http_req_t *, http_resp_t *, void *ud)`.
 *   - Send a response with http_resp_send(), or stream with http_resp_begin()/write()/end().
 *   - Return 0 when done. Returning a status >= 400 before anything was sent makes the server send that error
 *     (through cfg->error_body). If nothing was sent and 0 is returned, the server answers 500. If a handler fails
 *     after headers went out, the connection is closed (the client sees a truncated body).
 *   - A failed http_req_read() returns -1 and sets http_req_error() to the status to answer with (400 malformed
 *     chunking, 408 stalled client, 413 body over max_body); 0 means the peer went away.
 *
 * Response compression (gzip/deflate, negotiated via Accept-Encoding) is built in (core/zc.c, on the vendored miniz) and enabled by
 * cfg->compress; request bodies are decoded by the caller (see glue). Not in this layer: TLS, any body format.
 */

#include <stddef.h>
#include <stdint.h>
#include <sys/types.h>

typedef struct http_req http_req_t;
typedef struct http_resp http_resp_t;

typedef int (*http_handler_t)(http_req_t *req, http_resp_t *resp, void *ud);

typedef struct {
	const char *method;   /* "GET", "POST", ...; a GET route also serves HEAD */
	const char *pattern;  /* "/lg/job/<id>/delta": `<name>` matches exactly one non-empty path segment */
	http_handler_t fn;
	void *ud;
	uint64_t max_body;          /* 0 = the config's max_body; otherwise this route's own limit (higher or lower) */
} http_route_t;

typedef struct {
	const char *const *origins; /* allowlist; {"*"} means any origin. NULL/0 = CORS off (default) */
	size_t norigins;
	const char *allow_headers;  /* Access-Control-Allow-Headers; NULL echoes Access-Control-Request-Headers */
	const char *expose_headers; /* Access-Control-Expose-Headers; NULL = none */
	int max_age;                /* seconds, 0 = omit; default HTTP_CORS_MAX_AGE */
	int credentials;            /* never combined with "*": http_serve rejects that configuration */
} http_cors_t;

/*
 * Formats an error body. Writes into buf (cap bytes), sets *len, returns the Content-Type. msg may be NULL. ud is
 * http_cfg_t.ud, as for the other hooks. Default (cb == NULL): text/plain "<status> <msg or reason>\n".
 */
typedef const char *(*http_error_body_t)(int status, const char *msg, char *buf, size_t cap, size_t *len, void *ud);

/* what the pool turned away in one reporting window (see http_cfg_t.pool_report) */
typedef struct {
	unsigned rejected;      /* connections answered 503 because every slot was taken */
	unsigned evicted_idle;  /* idle keep-alive connections asked to leave to make room */
	unsigned evicted_busy;  /* busy connections asked to leave after their request: no connection was idle */
	int max_conns;
	int window_ms;
} http_pool_report_t;

/* Defaults a builder can override at compile time (-DHTTP_MAX_URL=...); lgd has no options for them. */
#ifndef HTTP_MAX_HEADER_BYTES
#define HTTP_MAX_HEADER_BYTES 16384  /* request line + headers -> 431 */
#endif
#ifndef HTTP_MAX_HEADERS
#define HTTP_MAX_HEADERS 100         /* header fields -> 431 */
#endif
#ifndef HTTP_MAX_URL
#define HTTP_MAX_URL 8192            /* request target -> 414 */
#endif
#ifndef HTTP_COMPRESS_MIN
#define HTTP_COMPRESS_MIN 256        /* responses of a known length under this are not compressed */
#endif
#ifndef HTTP_COMPRESS_LEVEL
#define HTTP_COMPRESS_LEVEL -1       /* deflate level 1..9, or -1 for the default (6) */
#endif
#ifndef HTTP_CORS_MAX_AGE
#define HTTP_CORS_MAX_AGE 0          /* seconds of preflight cache; 0 omits Access-Control-Max-Age */
#endif

typedef struct {
	/* where: "host:port", "[v6]:port", "unix:/path", "fd:N" (an inherited socket, used as is: closed at
	 * shutdown like any listener, never unlinked) */
	const char *listen;
	unsigned socket_mode;       /* unix sockets: permissions the file is created with; 0 = the process umask decides */

	const http_route_t *routes;
	size_t nroutes;

	int max_conns;              /* simultaneous connections (children); over it: 503 + Retry-After and one child is asked to
	                             * leave so a retry finds a slot: the one idle the longest, or if none is idle the oldest
	                             * connection (it finishes its request first). A burst asks for more idle ones, up to
	                             * max_conns/8. default 256 */
	int retry_after;            /* seconds in Retry-After, default 1 */
	int idle_ms;                /* keep-alive idle (wait for a request's first byte) and per-read stall limit, default 30000 */
	int header_ms;              /* from a request's first byte to its complete header block -> 408, default 10000 */
	int write_ms;               /* per-write stall limit, default 30000 */
	int grace_ms;               /* SIGTERM: time children get to finish before SIGKILL, default 5000 */
	unsigned max_requests;      /* per connection, 0 = unlimited. default 1000 */

	size_t max_header_bytes;    /* request line + headers, default HTTP_MAX_HEADER_BYTES -> 431 */
	size_t max_headers;         /* default HTTP_MAX_HEADERS -> 431 */
	size_t max_url;             /* request target, default HTTP_MAX_URL -> 414 */
	uint64_t max_body;          /* default 64 MiB -> 413 */

	/* unix sockets only (SO_PEERCRED on Linux, getpeereid() on macOS and the BSDs; elsewhere http_serve fails with
	 * ENOTSUP): if either list is non-empty, a peer must match a uid OR its primary gid to be served; others get a
	 * bare 403 and no child. Complements socket_mode; also applies to inherited fd: sockets. */
	const uid_t *allow_uids;
	size_t nuids;
	const gid_t *allow_gids;
	size_t ngids;

	/* response compression. Off by default in http_cfg_defaults. Responses of a
	 * known length under compress_min bytes, bodyless statuses, HTTP/1.0 clients and responses that already carry a
	 * Content-Encoding header are left alone; streamed responses (unknown length) are always compressed and each
	 * http_resp_flush is a deflate sync flush, so incremental output still arrives promptly. Compressed responses are
	 * chunked and carry `Vary: Accept-Encoding`. */
	int compress;
	size_t compress_min;        /* default HTTP_COMPRESS_MIN */
	int compress_level;         /* 1..9, or -1 for the default, 6 (default HTTP_COMPRESS_LEVEL) */

	http_cors_t cors;
	/* Cache-Control value added to every response whose handler did not set one (errors the router answers itself
	 * included). NULL adds nothing. */
	const char *cache_control;
	http_error_body_t error_body;

	/* in the child after each request is answered: method, path (no query string), the status sent (the status the
	 * response began with when it was abandoned mid-stream, aborted then 1) and the time it took in microseconds. A
	 * request that could not be read has an empty method and path and takes 0: the status is the rejection sent before
	 * the connection closed */
	void (*access)(void *ud, const char *method, const char *path, int status, int aborted, int64_t micros);
	int (*child_init)(void *ud);  /* in the child after fork; nonzero answers 500 and closes */
	void (*child_exit)(void *ud); /* in the child, before it exits */
	void (*master_start)(void *ud); /* in the master, once, as soon as SIGTERM and SIGINT end the serve (before any accept) */
	void (*master_tick)(void *ud); /* in the master, about every 200 ms and after every accept; must not block */
	void (*master_stop)(void *ud); /* in the master, once, after shutdown has reaped every child */
	/* in the master, at most every pool_report_ms, and only when the pool turned a connection away in that window */
	void (*pool_report)(void *ud, const http_pool_report_t *r);
	int pool_report_ms;         /* default 10000 */
	void *ud;
} http_cfg_t;

/* fills compiled-in defaults (listen "127.0.0.1:8000") */
void http_cfg_defaults(http_cfg_t *cfg);

/* bind+listen per spec (used by http_serve; exposed for embedding and tests). Returns the fd or -1 with errno.
 * *unlink_path is set (malloc'd, absolute) when a unix socket file was created; caller unlinks and frees. */
int http_listen(const char *spec, unsigned mode, char **unlink_path);

/* Runs the master until SIGTERM/SIGINT; returns 0 after a graceful shutdown, -1 (errno) on setup failure. */
int http_serve(const http_cfg_t *cfg);

/* http_serve on a listener the caller opened with http_listen (cfg->listen is not used), so that a unix socket can be bound
 * before the process changes directory. Takes ownership: lfd is closed and unlink_path is unlinked and freed on every return. */
int http_serve_on(const http_cfg_t *cfg, int lfd, char *unlink_path);

/* ---- request ---- */
typedef struct { const char *key, *val; } http_kv_t;

const char *http_req_method(const http_req_t *);                            /* "GET", "HEAD", ... */
const char *http_req_header(const http_req_t *, const char *name);          /* case-insensitive; NULL if absent */
const char *http_req_param(const http_req_t *, const char *name);           /* route <param>, percent-decoded */
const char *http_req_query(const http_req_t *, const char *key);            /* first match, decoded; NULL if absent */
size_t http_req_nquery(const http_req_t *);
http_kv_t http_req_query_at(const http_req_t *, size_t i);
int64_t http_req_content_length(const http_req_t *);        /* -1 if absent or chunked */

/* Pull reader: >0 bytes read, 0 end of body, -1 error (see http_req_error). Sends 100 Continue on first call. */
ssize_t http_req_read(http_req_t *, void *buf, size_t len);
int http_req_error(const http_req_t *);

/* ---- response ---- */
void http_resp_status(http_resp_t *, int status);
int http_resp_header(http_resp_t *, const char *name, const char *value); /* -1 on CR/LF or after headers sent */

/* whole response in one call */
int http_resp_send(http_resp_t *, const void *body, size_t len);
/* standard error through cfg->error_body */
int http_resp_error(http_resp_t *, int status, const char *msg);

/* streaming: len >= 0 sends Content-Length (writes must total it); len < 0 is chunked (HTTP/1.1) or close-delimited
 * (HTTP/1.0). When the response gets compressed, len is the uncompressed size and the wire framing is chunked. */
int http_resp_begin(http_resp_t *, int64_t len);
int http_resp_write(http_resp_t *, const void *buf, size_t len);
int http_resp_flush(http_resp_t *);   /* push buffered bytes to the client now */
int http_resp_end(http_resp_t *);
/* the rest of the response must be on the wire within ms milliseconds from now: a write still blocked then fails, and the
 * connection is closed (as a write stalled past write_ms is). For a response whose writer holds something while it waits. */
void http_resp_deadline(http_resp_t *, int64_t ms);

/* Long-poll support: for a handler that holds a request open before answering it. Sleeps up to `ms` milliseconds (in
 * slices, so it reacts within a few hundred) and returns why it stopped. From the first call the connection counts as
 * idle since then, so a full pool sheds it before any busy connection, and it stays so between calls (a handler that
 * checks for news between waits is still holding) until http_resp_unhold or the handler returns. Call it before the
 * response begins. HTTP_WAIT_STOP means the server asked this child to leave (pool pressure or shutdown): answer now; the
 * response then carries `Connection: close`. HTTP_WAIT_PEER_GONE: the client hung up; nothing more can be sent. */
enum { HTTP_WAIT_TIMEOUT = 0, HTTP_WAIT_PEER_GONE = 1, HTTP_WAIT_STOP = 2 };
int http_resp_wait(http_resp_t *, int ms);
/* starts the hold without sleeping, as the first http_resp_wait would: for a handler that checks for news before its first
 * wait, so the connection is sheddable from the start */
void http_resp_hold(http_resp_t *);
/* the hold is over: the connection is busy again (for the work that answers it) */
void http_resp_unhold(http_resp_t *);

/* ---- static assets ----
 * Read-only content held in memory (compiled in; no filesystem). Each asset is served at its exact path by a GET
 * route (HEAD, 405, CORS and error handling are the router's). The handler sends a weak ETag when `etag` is set and
 * answers 304 to a matching If-None-Match, Cache-Control (`cache`, default no-cache), and X-Content-Type-Options: nosniff.
 * gzip assets hold a gzip stream: it is sent as is to a client whose Accept-Encoding allows gzip (Vary: Accept-Encoding),
 * and otherwise inflated on the fly. Other assets go through the normal
 * response compression when it is on. */
typedef struct {
	const char *path;      /* exact request path, e.g. "/docs/app.js" (no <params>) */
	const void *data;
	size_t len;
	const char *type;      /* Content-Type */
	int gzip;              /* data is a gzip stream */
	const char *etag;      /* quoted entity tag, e.g. "\"1f2e\""; NULL for none */
	const char *redirect;  /* when set: answer 308 with this Location instead (data is unused) */
	const char *cache;     /* Cache-Control value; NULL means "no-cache" */
} http_asset_t;

int http_asset_serve(http_req_t *, http_resp_t *, void *ud); /* ud: const http_asset_t * */
/* fills out[0..] with one GET route per asset, up to max; returns how many were written (the assets must outlive the routes) */
size_t http_asset_routes(http_route_t *out, size_t max, const http_asset_t *assets, size_t n);

/* ---- helpers (exposed for the glue and tests) ---- */
const char *http_reason(int status);
/* percent-decodes src[0..n) into dst (n+1 bytes); plus: '+' becomes space. Returns length, or -1 on a bad escape or NUL */
ssize_t http_unescape(char *dst, const char *src, size_t n, int plus);

#endif
