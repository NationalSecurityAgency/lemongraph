#include <errno.h>
#include <fcntl.h>
#include <poll.h>
#include <pthread.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>

#include "arr.h"
#include "job.h"
#include "mono.h"
#include "syncd.h"

/* ---------------------------------------------------------------- ids */

#define ONES 0x0101010101010101ull

// out = in with each of its 16 bytes XORed with x
static void xor16(unsigned char out[16], const unsigned char in[16], unsigned x){
	const uint64_t m = x * ONES;
	uint64_t a, b;
	memcpy(&a, in, 8);
	memcpy(&b, in + 8, 8);
	a ^= m;
	b ^= m;
	memcpy(out, &a, 8);
	memcpy(out + 8, &b, 8);
}

void syncd_frame(unsigned char out[SYNCD_MSG], int code, const unsigned char id[16]){
	uint32_t seen = 0; /* bit v-1 is set when some id byte is v, for v in 1..17 */
	for(int i = 0; i < 16; i++){
		unsigned v = id[i] - 1u;
		seen |= (v < 17u ? 1u : 0u) << (v & 31);
	}
	unsigned x = (unsigned)__builtin_ctz(~seen) + 1; /* seen has at most 16 bits set, so a candidate is free */
	out[0] = 0;
	out[1] = (unsigned char)(x | (code == SYNCD_QUEUE ? 0x80 : 0));
	xor16(out + 2, id, x);
}

/* k: the key byte and the 16 encoded bytes */
static int decode(const unsigned char *k, int *code, unsigned char id[16]){
	unsigned x = k[0] & 0x7fu;
	if(x - 1 > 16) /* 0 wraps */
		return -1;
	*code = k[0] & 0x80 ? SYNCD_QUEUE : SYNCD_UNQUEUE;
	xor16(id, k + 1, x);
	return 1;
}

int syncd_next(syncd_scan_t *s, const unsigned char **pp, const unsigned char *end, int *code, unsigned char id[16]){
	const unsigned char *p = *pp;
	if(!s->n){
		p = memchr(p, 0, (size_t)(end - p));
		if(!p){
			*pp = end;
			return 0;
		}
		if(end - p >= SYNCD_MSG && !memchr(p + 1, 0, SYNCD_MSG - 1)){ /* the whole frame is here */
			*pp = p + SYNCD_MSG;
			return decode(p + 1, code, id);
		}
		s->n = 1;
		p++;
	}
	while(p < end){
		unsigned char c = *p++;
		if(!c){
			s->n = 1;
		}else{
			s->b[s->n++ - 1] = c;
			if(s->n == SYNCD_MSG){
				s->n = 0;
				*pp = p;
				return decode(s->b, code, id);
			}
		}
	}
	*pp = end;
	return 0;
}

lg_err_t syncd_send(int fd, int code, const char *id){
	unsigned char raw[16], msg[SYNCD_MSG];
	lg_err_t r = lg_job_id_pack(id, raw);
	if(r)
		return r;
	if(code != SYNCD_QUEUE && code != SYNCD_UNQUEUE)
		return LG_E_BAD_ARG;
	syncd_frame(msg, code, raw);
	for(int short_writes = 0;;){
		ssize_t n = write(fd, msg, sizeof msg);
		if(n == (ssize_t)sizeof msg)
			return LG_OK;
		if(n < 0 && errno == EINTR)
			continue;
		if(n < 0)
			return lg_err_from_raw(errno);
		if(++short_writes == 8) /* the reader drops the torn frames; the whole frame goes again */
			return LG_E_IO;
	}
}

/* ---------------------------------------------------------------- debounce queue */

typedef struct ent {
	struct ent *prev, *next;  /* FIFO by first-queued time */
	struct ent *chain;        /* hash bucket */
	int64_t t0, t1;           /* first and last seen */
	unsigned tries;           /* failed flushes so far */
	unsigned char id[16];
} ent;

struct syncd_q {
	int64_t quiet, max;
	ent *head, *tail;
	ent **tab;
	size_t cap, n;
};

static size_t hash16(const unsigned char *id){
	uint64_t h = 1469598103934665603ull;
	for(int i = 0; i < 16; i++)
		h = (h ^ id[i]) * 1099511628211ull;
	return (size_t)(h ^ (h >> 29));
}

syncd_q *syncd_q_new(int64_t quiet_ms, int64_t max_ms){
	syncd_q *q = calloc(1, sizeof *q);
	if(!q)
		return NULL;
	q->cap = 64;
	q->tab = calloc(q->cap, sizeof *q->tab);
	if(!q->tab){
		free(q);
		return NULL;
	}
	q->quiet = quiet_ms;
	q->max = max_ms;
	return q;
}

void syncd_q_free(syncd_q *q){
	if(!q)
		return;
	for(ent *e = q->head, *n; e; e = n){
		n = e->next;
		free(e);
	}
	free(q->tab);
	free(q);
}

static ent **find(syncd_q *q, const unsigned char *id){
	ent **p = &q->tab[hash16(id) & (q->cap - 1)];
	while(*p && memcmp((*p)->id, id, 16))
		p = &(*p)->chain;
	return p;
}

static int grow(syncd_q *q){
	size_t cap = q->cap * 2;
	ent **tab = calloc(cap, sizeof *tab);
	if(!tab)
		return -1;
	for(ent *e = q->head; e; e = e->next){
		size_t i = hash16(e->id) & (cap - 1);
		e->chain = tab[i];
		tab[i] = e;
	}
	free(q->tab);
	q->tab = tab;
	q->cap = cap;
	return 0;
}

int syncd_q_add(syncd_q *q, const unsigned char id[16], int64_t now){
	ent **p = find(q, id);
	if(*p){
		(*p)->t1 = now;
		return 0;
	}
	if(q->n >= q->cap && grow(q))
		return -1;
	ent *e = calloc(1, sizeof *e);
	if(!e)
		return -1;
	memcpy(e->id, id, 16);
	e->t0 = e->t1 = now;
	size_t i = hash16(id) & (q->cap - 1);
	e->chain = q->tab[i];
	q->tab[i] = e;
	e->prev = q->tail;
	if(q->tail) q->tail->next = e; else q->head = e;
	q->tail = e;
	q->n++;
	return 1;
}

int syncd_q_retry(syncd_q *q, const unsigned char id[16], unsigned tries, int64_t now){
	int r = syncd_q_add(q, id, now);
	if(r < 0)
		return -1;
	ent *e = *find(q, id);
	if(e->tries < tries)
		e->tries = tries;
	return r;
}

static void unlink_ent(syncd_q *q, ent **bucket_link){
	ent *e = *bucket_link;
	*bucket_link = e->chain;
	if(e->prev) e->prev->next = e->next; else q->head = e->next;
	if(e->next) e->next->prev = e->prev; else q->tail = e->prev;
	q->n--;
	free(e);
}

int syncd_q_remove(syncd_q *q, const unsigned char id[16]){
	ent **p = find(q, id);
	if(!*p)
		return 0;
	unlink_ent(q, p);
	return 1;
}

size_t syncd_q_due(syncd_q *q, int64_t now, int all, unsigned char (*out)[16], unsigned *tries, size_t max){
	size_t n = 0;
	/* the list is ordered by first-queued time, and an entry is due no sooner than t0 plus the shorter of quiet and
	 * max, so nothing past the first entry younger than that can be due */
	const int64_t soonest = q->quiet < q->max ? q->quiet : q->max;
	for(ent *e = q->head, *next; e && n < max; e = next){
		next = e->next;
		if(!all && e->t0 + soonest > now)
			break;
		if(all || e->t0 + q->max <= now || e->t1 + q->quiet <= now){
			if(tries)
				tries[n] = e->tries;
			memcpy(out[n++], e->id, 16);
			unlink_ent(q, find(q, e->id));
		}
	}
	return n;
}

size_t syncd_q_len(const syncd_q *q){ return q->n; }

/* ---------------------------------------------------------------- process */

typedef struct { unsigned char id[16]; unsigned tries; } job_t; /* tries: flushes of it that failed so far */

typedef struct {
	const syncd_cfg_t *cfg;
	pthread_mutex_t mu;
	pthread_cond_t work, idle;
	job_t *jobs;
	size_t head, count, cap;  /* ring buffer of jobs waiting for a thread */
	job_t *retry;             /* failed flushes for the main loop to queue again (a worker cannot touch the debounce queue) */
	size_t nretry, retry_cap;
	size_t busy;              /* queued + in flight */
	int stop, draining;       /* draining: the final flush is under way, so a failure is not retried */
	unsigned long synced, failed;
} pool_t;

static void logf_(const syncd_cfg_t *c, lg_log_level lv, const char *fmt, ...) __attribute__((format(printf, 3, 4)));
static void logf_(const syncd_cfg_t *c, lg_log_level lv, const char *fmt, ...){
	if(!c->log)
		return;
	char buf[256];
	va_list ap;
	va_start(ap, fmt);
	vsnprintf(buf, sizeof buf, fmt, ap);
	va_end(ap);
	c->log(c->ud, lv, buf);
}

/* p->mu held */
static int push_retry(pool_t *p, const job_t *job){
	job_t *r = lg_grow(p->retry, &p->retry_cap, p->nretry + 1, sizeof *r, 16);
	if(!r)
		return 0;
	p->retry = r;
	p->retry[p->nretry++] = *job;
	return 1;
}

static void *worker(void *arg){
	pool_t *p = arg;
	lg_t *lg = lg_new(); // one per thread
	const lg_err_t setup = lg ? lg_set_dir(lg, p->cfg->dir) : LG_E_NOMEM;
	pthread_mutex_lock(&p->mu);
	for(;;){
		while(!p->count && !p->stop)
			pthread_cond_wait(&p->work, &p->mu);
		if(!p->count)
			break;
		job_t job = p->jobs[p->head];
		p->head = (p->head + 1) % p->cap;
		p->count--;
		pthread_mutex_unlock(&p->mu);

		char id[37];
		lg_job_id_unpack(job.id, id);
		lg_err_t r = setup ? setup : lg_job_sync(lg, id);
		int failed = r && r != LG_E_NOT_FOUND;
		job.tries++;
		if(failed){
			const char *why = "will retry";
			pthread_mutex_lock(&p->mu);
			if(p->draining)
				why = "giving up: shutting down";
			else if(job.tries >= SYNCD_FLUSH_TRIES)
				why = "giving up: too many tries";
			else if(!push_retry(p, &job))
				why = "giving up: out of memory";
			pthread_mutex_unlock(&p->mu);
			logf_(p->cfg, LG_LOG_WARN, "flush of %s failed: %s (%s)", id, lg_err_name(r), why);
		}else{
			logf_(p->cfg, LG_LOG_DEBUG, "flushed %s%s", id, r ? " (gone)" : "");
		}
		if(p->cfg->synced)
			p->cfg->synced(p->cfg->ud, id, r);

		pthread_mutex_lock(&p->mu);
		if(failed) p->failed++; else p->synced++;
		if(!--p->busy)
			pthread_cond_broadcast(&p->idle);
	}
	pthread_mutex_unlock(&p->mu);
	lg_free(lg);
	return NULL;
}

static lg_err_t submit(pool_t *p, unsigned char (*ids)[16], const unsigned *tries, size_t n){
	pthread_mutex_lock(&p->mu);
	if(p->count + n > p->cap){
		size_t cap = p->cap ? p->cap : 64;
		while(cap < p->count + n)
			cap *= 2;
		job_t *j = malloc(cap * sizeof *j);
		if(!j){
			pthread_mutex_unlock(&p->mu);
			return LG_E_NOMEM;
		}
		for(size_t i = 0; i < p->count; i++)
			j[i] = p->jobs[(p->head + i) % p->cap];
		free(p->jobs);
		p->jobs = j;
		p->cap = cap;
		p->head = 0;
	}
	for(size_t i = 0; i < n; i++){
		job_t *j = &p->jobs[(p->head + p->count + i) % p->cap];
		memcpy(j->id, ids[i], 16);
		j->tries = tries[i];
	}
	p->count += n;
	p->busy += n;
	pthread_cond_broadcast(&p->work);
	pthread_mutex_unlock(&p->mu);
	return LG_OK;
}

// failed flushes go back in the debounce queue, so the next try comes a debounce interval later
static void requeue_failed(pool_t *p, syncd_q *q){
	size_t dropped = 0;
	pthread_mutex_lock(&p->mu);
	int64_t now = mono_ms();
	for(size_t i = 0; i < p->nretry; i++)
		if(syncd_q_retry(q, p->retry[i].id, p->retry[i].tries, now) < 0)
			dropped++;
	p->nretry = 0;
	pthread_mutex_unlock(&p->mu);
	if(dropped)
		logf_(p->cfg, LG_LOG_ERROR, "out of memory, dropped %zu retries", dropped);
}

// failed flushes back in the queue, then what is due (with all, everything queued) handed to the threads
static void flush_due(pool_t *p, syncd_q *q, int all){
	unsigned char due[256][16];
	unsigned due_tries[256];
	size_t n;
	requeue_failed(p, q);
	while((n = syncd_q_due(q, mono_ms(), all, due, due_tries, 256)))
		if(submit(p, due, due_tries, n))
			logf_(p->cfg, LG_LOG_ERROR, "out of memory, skipping a flush");
}

lg_err_t syncd_run(const syncd_cfg_t *cfg){
	int64_t quiet = cfg->quiet_ms > 0 ? cfg->quiet_ms : SYNCD_DEFAULT_QUIET_MS;
	int64_t max = cfg->max_ms > 0 ? cfg->max_ms : SYNCD_DEFAULT_MAX_MS;
	unsigned nthreads = cfg->threads ? cfg->threads : SYNCD_DEFAULT_THREADS;
	if(nthreads > SYNCD_MAX_THREADS)
		nthreads = SYNCD_MAX_THREADS;
	const int64_t fast = quiet < max ? quiet : max;
	int tick = (int)(fast / 4 < 10 ? 10 : fast / 4 > 500 ? 500 : fast / 4);

	syncd_q *q = syncd_q_new(quiet, max);
	if(!q)
		return LG_E_NOMEM;
	pool_t pool = { .cfg = cfg };
	pthread_mutex_init(&pool.mu, NULL);
	pthread_cond_init(&pool.work, NULL);
	pthread_cond_init(&pool.idle, NULL);
	pthread_t *th = calloc(nthreads, sizeof *th);
	unsigned started = 0;
	lg_err_t ret = LG_OK;
	if(!th){
		ret = LG_E_NOMEM;
		goto out;
	}
	for(; started < nthreads; started++)
		if(pthread_create(&th[started], NULL, worker, &pool))
			break;
	if(!started){
		ret = LG_E_NOMEM;
		goto out;
	}
	logf_(cfg, LG_LOG_INFO, "started: %u threads, quiet %lld ms, max %lld ms", started, (long long)quiet, (long long)max);

	unsigned char buf[4096];
	syncd_scan_t scan = { 0 };
	int eof = 0;
	while(!eof){
		struct pollfd pf = { cfg->fd, POLLIN, 0 };
		int pr = poll(&pf, 1, tick);
		if(pr < 0 && errno != EINTR){
			logf_(cfg, LG_LOG_ERROR, "poll: errno %d", errno);
			ret = lg_err_from_raw(errno);
			break;
		}
		if(pr > 0){
			ssize_t n = read(cfg->fd, buf, sizeof buf);
			if(n == 0){
				eof = 1;
			}else if(n < 0){
				if(errno != EINTR && errno != EAGAIN){
					logf_(cfg, LG_LOG_ERROR, "read: errno %d", errno);
					ret = lg_err_from_raw(errno);
					break;
				}
			}else{
				int64_t now = mono_ms();
				const unsigned char *p = buf, *end = buf + n;
				int code, f;
				unsigned char id[16];
				while((f = syncd_next(&scan, &p, end, &code, id))){
					if(f < 0)
						logf_(cfg, LG_LOG_WARN, "dropped a malformed message");
					else if(code == SYNCD_UNQUEUE)
						syncd_q_remove(q, id);
					else if(syncd_q_add(q, id, now) < 0)
						logf_(cfg, LG_LOG_ERROR, "out of memory, dropping a notification");
				}
			}
		}
		flush_due(&pool, q, 0);
	}

	/* drain: whatever is still queued is flushed now, then the threads are told to finish */
	pthread_mutex_lock(&pool.mu);
	pool.draining = 1;
	pthread_mutex_unlock(&pool.mu);
	flush_due(&pool, q, 1);

out:
	pthread_mutex_lock(&pool.mu);
	while(pool.busy)
		pthread_cond_wait(&pool.idle, &pool.mu);
	pool.stop = 1;
	pthread_cond_broadcast(&pool.work);
	pthread_mutex_unlock(&pool.mu);
	for(unsigned i = 0; i < started; i++)
		pthread_join(th[i], NULL);
	logf_(cfg, LG_LOG_INFO, "stopped: %lu flushed, %lu failed", pool.synced, pool.failed);
	free(th);
	free(pool.jobs);
	free(pool.retry);
	pthread_mutex_destroy(&pool.mu);
	pthread_cond_destroy(&pool.work);
	pthread_cond_destroy(&pool.idle);
	syncd_q_free(q);
	return ret;
}
