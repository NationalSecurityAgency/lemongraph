#include<stdio.h>
#include<stdlib.h>
#include<stdint.h>
#include<string.h>
#include<time.h>

#include"db.h"
#include"lg_ctx_int.h"
#include"crypto.h"
#include"crypto_int.h"
#include"lg_error_int.h"
#include"osal.h"
#include"req.h"
#include"static_assert.h"

// the live-block count is atomic so a block can be freed on a thread other than the one that allocated it
#define LIVE_LOAD(p) __atomic_load_n((p), __ATOMIC_RELAXED)
#define LIVE_ADD(p, n) __atomic_add_fetch((p), (n), __ATOMIC_RELAXED)
#define LIVE_SUB(p, n) __atomic_sub_fetch((p), (n), __ATOMIC_RELAXED)

struct lg_t {
	lg_log_fn log;
	void *log_ud;
	lg_log_levels_t log_max;
	lg_clock_fn clock;
	void *clock_ud;
	lg_err_t err;
	char msg[256];
	int has_off;
	int weak; // msg is a layer's generic note (lg_err_note), which a later layer's note replaces; a specific one is kept
	uint64_t off;
	void *cache;
	void (*cache_free)(void *);
	lg_sync_fn sync;
	void *sync_ud;
	lg_allocator_t mem;
	int has_mem;
	size_t live;
	uint64_t query_budget;
	uint64_t query_deadline;
	uint64_t query_max_time;
	lg_uuid7_gen_t uuid;
	const lg_crypto_t *crypto;
	unsigned char *secret; // a copy, wiped in lg_free
	size_t secret_len;
	const char *dir; // the job directory, owned by the caller; NULL until set
};

/* The payload starts after a multiple of 16 bytes, including on 32-bit targets
 * where long double and the two-word header can be smaller than 16. */
typedef union {
	struct { lg_t *lg; size_t n; } h;
	long double ld;
	long long ll;
	void *vp;
	double d;
	unsigned char pad[16];
} memhdr_t;

STATIC_ASSERT(sizeof(memhdr_t) % 16 == 0, "block header must keep 16-byte alignment");

lg_err_t lg_set_allocator(lg_t *lg, const lg_allocator_t *a){
	if(LIVE_LOAD(&lg->live))
		return LG_E_BUSY;
	if(a && (!a->alloc || !a->free))
		return LG_E_BAD_ARG;
	lg->has_mem = a != NULL;
	if(a)
		lg->mem = *a;
	return LG_OK;
}

void *lg_mem_alloc(lg_t *lg, size_t n){
	memhdr_t *h;
	if(n > SIZE_MAX - sizeof *h)
		return NULL;
	if(lg && lg->has_mem)
		h = lg->mem.alloc(lg->mem.ud, n + sizeof *h);
	else{
#if SIZE_MAX < UINT64_MAX
		/* A 32-bit libc malloc need not return 16-byte-aligned blocks. */
		h = NULL;
		if(posix_memalign((void **)&h, 16, n + sizeof *h))
			return NULL;
#else
		h = malloc(n + sizeof *h);
#endif
	}
	if(!h)
		return NULL;
	h->h.lg = lg && lg->has_mem ? lg : NULL;
	h->h.n = n;
	if(h->h.lg)
		LIVE_ADD(&lg->live, 1);
	return h + 1;
}

void *lg_mem_calloc(lg_t *lg, size_t n){
	void *p = lg_mem_alloc(lg, n);
	if(p)
		memset(p, 0, n);
	return p;
}

void lg_mem_free(void *p){
	if(!p)
		return;
	memhdr_t *h = (memhdr_t *)p - 1;
	lg_t *lg = h->h.lg;
	if(!lg){
		free(h);
		return;
	}
	LIVE_SUB(&lg->live, 1);
	lg->mem.free(lg->mem.ud, h, h->h.n + sizeof *h);
}

void *lg_mem_realloc(lg_t *lg, void *p, size_t n){
	if(!p)
		return lg_mem_alloc(lg, n);
	memhdr_t *h = (memhdr_t *)p - 1;
	lg_t *owner = h->h.lg;
	size_t old = h->h.n;
	if(n > SIZE_MAX - sizeof *h)
		return NULL;
	if(!owner){
		memhdr_t *g;
#if SIZE_MAX < UINT64_MAX
		/* realloc does not promise to preserve posix_memalign's alignment. */
		g = NULL;
		if(posix_memalign((void **)&g, 16, n + sizeof *h))
			return NULL;
		memcpy(g + 1, h + 1, old < n ? old : n);
		g->h.lg = NULL;
		free(h);
#else
		g = realloc(h, n + sizeof *h);
		if(!g)
			return NULL;
#endif
		g->h.n = n;
		return g + 1;
	}
	if(owner->mem.realloc){
		memhdr_t *g = owner->mem.realloc(owner->mem.ud, h, old + sizeof *h, n + sizeof *h);
		if(!g)
			return NULL;
		g->h.n = n;
		return g + 1;
	}
	void *q = lg_mem_alloc(owner, n);
	if(!q)
		return NULL;
	memcpy(q, p, old < n ? old : n);
	lg_mem_free(p);
	return q;
}

void lg_set_query_budget(lg_t *lg, uint64_t n){ if(lg) lg->query_budget = n; }
uint64_t lg_query_budget(lg_t *lg){ return lg && lg->query_budget ? lg->query_budget : LG_QUERY_BUDGET; }
void lg_set_query_deadline(lg_t *lg, uint64_t ms){ if(lg) lg->query_deadline = ms; }
uint64_t lg_query_deadline(lg_t *lg){ return lg && lg->query_deadline ? lg->query_deadline : LG_QUERY_DEADLINE_MS; }
void lg_set_query_max_time(lg_t *lg, uint64_t ms){ if(lg) lg->query_max_time = ms; }
uint64_t lg_query_max_time(lg_t *lg){ return lg && lg->query_max_time ? lg->query_max_time : LG_QUERY_MAX_TIME_MS; }
size_t lg_mem_live(lg_t *lg){ return lg ? LIVE_LOAD(&lg->live) : 0; }

lg_err_t lg_set_dir(lg_t *lg, const char *dir){
	if(!dir || !*dir){
		lg_set_error(lg, LG_E_BAD_ARG, "no job directory");
		return LG_E_BAD_ARG;
	}
	lg->dir = dir;
	return LG_OK;
}

const char *lg_get_dir(lg_t *lg){ return lg ? lg->dir : NULL; }

lg_t *lg_new(void){
	return calloc(1, sizeof(lg_t));
}

void *lg_cache_get(lg_t *lg){ return lg->cache; }

void lg_cache_set(lg_t *lg, void *p, void (*fn)(void *)){
	lg->cache = p;
	lg->cache_free = fn;
}

void lg_free(lg_t *lg){
	if(lg && lg->cache && lg->cache_free)
		lg->cache_free(lg->cache);
	if(lg && lg->secret){
		lg_wipe(lg->secret, lg->secret_len);
		free(lg->secret);
	}
	if(lg && lg->live)
		lg_logf(lg, LG_SUB_DB, LG_LOG_ERROR, "lg_free: %zu allocator block(s) still live", lg->live);
	free(lg);
}

lg_err_t lg_set_crypto(lg_t *lg, const lg_crypto_t *c, const void *secret, size_t secret_len){
	unsigned char *copy = NULL;
	if(c){
		const char *bad = lg_crypto_check(c);
		if(bad)
			return lg_err_note(lg, LG_E_BAD_ARG, bad);
		if(!secret || secret_len < LG_CRYPTO_MIN_SECRET)
			return lg_err_note(lg, LG_E_BAD_ARG, "the encryption secret is too short");
		if(!(copy = malloc(secret_len)))
			return LG_E_NOMEM;
		memcpy(copy, secret, secret_len);
	}
	if(lg->secret){
		lg_wipe(lg->secret, lg->secret_len);
		free(lg->secret);
	}
	lg->crypto = c;
	lg->secret = copy;
	lg->secret_len = copy ? secret_len : 0;
	return LG_OK;
}

const lg_crypto_t *lg_crypto_get(lg_t *lg, const void **secret, size_t *secret_len){
	if(!lg || !lg->crypto)
		return NULL;
	*secret = lg->secret;
	*secret_len = lg->secret_len;
	return lg->crypto;
}

void lg_set_log(lg_t *lg, lg_log_fn fn, void *ud, lg_log_level max_level){
	lg->log = fn;
	lg->log_ud = ud;
	for(int i = 0; i < LG_SUBS; i++)
		lg->log_max.max[i] = max_level;
}

void lg_set_log_levels(lg_t *lg, const lg_log_levels_t *lv){
	lg->log_max = *lv;
}

static const char *const LEVELS[] = { "error", "warn", "info", "debug" };
static const char *const SUBS[] = { "db", "index", "http", "sync" };

const char *lg_log_level_name(lg_log_level level){
	return (unsigned)level < 4 ? LEVELS[level] : "?";
}

const char *lg_log_sub_name(lg_log_sub sub){
	return (unsigned)sub < LG_SUBS ? SUBS[sub] : "?";
}

static int find_name(const char *const *names, int n, const char *s, size_t len){
	for(int i = 0; i < n; i++)
		if(strlen(names[i]) == len && !memcmp(names[i], s, len))
			return i;
	return -1;
}

lg_err_t lg_log_parse(const char *spec, lg_log_levels_t *lv){
	lg_log_levels_t out = *lv;
	const char *p = spec;
	for(;;){
		const char *end = strchr(p, ',');
		size_t len = end ? (size_t)(end - p) : strlen(p);
		const char *eq = memchr(p, '=', len);
		int sub = -1;
		const char *lvl = p;
		size_t lvl_len = len;
		if(eq){
			sub = find_name(SUBS, LG_SUBS, p, (size_t)(eq - p));
			if(sub < 0)
				return LG_E_BAD_ARG;
			lvl = eq + 1;
			lvl_len = len - (size_t)(eq - p) - 1;
		}
		int l = find_name(LEVELS, 4, lvl, lvl_len);
		if(l < 0)
			return LG_E_BAD_ARG;
		for(int i = 0; i < LG_SUBS; i++)
			if(sub < 0 || sub == i)
				out.max[i] = (lg_log_level)l;
		if(!end)
			break;
		p = end + 1;
	}
	*lv = out;
	return LG_OK;
}

void lg_set_sync_hook(lg_t *lg, lg_sync_fn fn, void *ud){
	lg->sync = fn;
	lg->sync_ud = ud;
}

void lg_sync_note(lg_t *lg, lg_sync_event ev, const char *id){
	if(lg && lg->sync)
		lg->sync(lg->sync_ud, ev, id);
}

void lg_set_clock(lg_t *lg, lg_clock_fn fn, void *ud){
	lg->clock = fn;
	lg->clock_ud = ud;
}

void lg_logf(lg_t *lg, lg_log_sub sub, lg_log_level level, const char *fmt, ...){
	if(!lg || !lg->log || level > lg->log_max.max[sub])
		return;
	char buf[512];
	va_list ap;
	va_start(ap, fmt);
	vsnprintf(buf, sizeof buf, fmt, ap);
	va_end(ap);
	lg->log(lg->log_ud, sub, level, buf);
}

lg_uuid7_gen_t *lg_uuid7_gen(lg_t *lg){ return lg ? &lg->uuid : NULL; }

int64_t lg_now(lg_t *lg){
	if(lg && lg->clock)
		return lg->clock(lg->clock_ud);
	struct timespec ts;
	clock_gettime(CLOCK_REALTIME, &ts);
	return (int64_t)ts.tv_sec * 1000000 + ts.tv_nsec / 1000;
}

int64_t lg_mono(lg_t *lg){
	if(lg && lg->clock)
		return lg->clock(lg->clock_ud);
	return osal_mono_us();
}

void lg_set_error(lg_t *lg, lg_err_t code, const char *fmt, ...){
	if(!lg)
		return;
	lg->err = code;
	lg->has_off = 0;
	lg->weak = 0;
	va_list ap;
	va_start(ap, fmt);
	vsnprintf(lg->msg, sizeof lg->msg, fmt, ap);
	va_end(ap);
}

void lg_set_error_at(lg_t *lg, lg_err_t code, uint64_t offset, const char *fmt, ...){
	if(!lg)
		return;
	lg->err = code;
	lg->weak = 0;
	va_list ap;
	va_start(ap, fmt);
	vsnprintf(lg->msg, sizeof lg->msg, fmt, ap);
	va_end(ap);
	lg->has_off = 1;
	lg->off = offset;
}

int lg_err_has_detail(lg_t *lg, lg_err_t code){
	return lg && lg->err == code && lg->msg[0] && !lg->weak;
}

void lg_err_clear(lg_t *lg){
	if(!lg)
		return;
	lg->err = LG_OK;
	lg->msg[0] = 0;
	lg->has_off = 0;
}

lg_err_t lg_err_note(lg_t *lg, lg_err_t code, const char *what){
	if(LG_OK != code && lg && !lg_err_has_detail(lg, code)){
		lg_set_error(lg, code, "%s", what);
		lg->weak = 1;
	}
	return code;
}

lg_err_t lg_last_error(lg_t *lg, const char **msg){
	if(!lg){
		if(msg) *msg = "";
		return LG_OK;
	}
	if(msg) *msg = lg->msg;
	return lg->err;
}

int lg_last_error_offset(lg_t *lg, uint64_t *offset){
	if(!lg || !lg->has_off)
		return 0;
	if(offset)
		*offset = lg->off;
	return 1;
}

lg_err_t lg_err_logged(lg_t *lg, int raw, const char *what){
	const lg_err_t code = lg_err_from_raw(raw);
	if(LG_OK == code)
		return code;
	// the engine's own text belongs to the operator, not to the message a client may be shown; a code that is not one of
	// its own is a system errno. Misses and conflicts are ordinary outcomes: only the rest is worth a line at the default level.
	const int ordinary = LG_E_NOT_FOUND == code || LG_E_EXISTS == code || LG_E_BAD_ARG == code || LG_E_BUSY == code || LG_E_AGAIN == code;
	lg_logf(lg, LG_SUB_DB, ordinary ? LG_LOG_DEBUG : LG_LOG_ERROR, "%s: %s (%s)", what, db_strerror(raw < 0 && raw > -4096 ? -raw : raw), lg_err_name(code));
	return code;
}

lg_err_t lg_err_raise(lg_t *lg, int raw, const char *what){
	const lg_err_t code = lg_err_logged(lg, raw, what);
	return LG_OK == code ? code : lg_err_note(lg, code, what);
}
