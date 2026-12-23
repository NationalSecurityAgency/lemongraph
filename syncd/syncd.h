#ifndef LG_SYNCD_H
#define LG_SYNCD_H

/*
 * Lazy durability. Worker processes write jobs without syncing and tell this process which ones are dirty; it
 * debounces and fdatasync()s each job file by path. It opens no LMDB environment (so forking it from a server that
 * holds none keeps the never-fork-with-an-env-open rule) and uses only core/job.c's path and sync helpers and lg_err_from_raw (lg_error.h).
 *
 * Protocol: self-framing 18-byte messages on a pipe, so no read or write needs to be aligned to anything:
 *   byte 0      0x00, the frame start. Nothing else in a frame is null.
 *   byte 1      bit 7 is the code (set: queue, clear: unqueue); bits 0-6 are x, in 1..17.
 *   bytes 2-17  the 16 packed bytes of the job's UUID, each XORed with x.
 * The writer picks x as the smallest value in 1..17 that equals none of the 16 UUID bytes (the 16 bytes rule out at
 * most 16 of the 17 candidates), so no encoded byte is zero. A message is one write(2) (18 <= PIPE_BUF), so concurrent
 * writers never interleave; a writer that sees a short write just sends the whole frame again. The reader takes the
 * stream: a null starts a frame, wherever it is, and drops whatever was half read; 17 non-null bytes complete it;
 * non-null bytes outside a frame are skipped. A truncated frame is therefore lost and nothing else is. This matters
 * because lgd restarts syncd on the same pipe, so a replacement reader can start in the middle of a frame (or the old
 * one die mid-read), and nothing guarantees whole-frame reads: PIPE_BUF atomicity covers writers to pipes only, and
 * other platforms differ, so the stream resynchronizes itself. Only syncd
 * reads this pipe and only its workers write it, so the reader decodes a whole frame straight out of the read buffer
 * (two 64-bit XORs) and falls back to a byte-at-a-time scan only around a split or torn frame.
 * EOF on the pipe means "drain and exit".
 *   queue    job is dirty: flush it once it has been quiet for quiet_ms, or max_ms after it was first queued
 *   unqueue  job is gone: drop it
 */

#include <stddef.h>
#include <stdint.h>

#include "lg_ctx.h"

#define SYNCD_MSG 18
#define SYNCD_QUEUE 1
#define SYNCD_UNQUEUE 0

#define SYNCD_DEFAULT_QUIET_MS 5000
#define SYNCD_DEFAULT_MAX_MS   15000
#define SYNCD_DEFAULT_THREADS  8
#define SYNCD_MAX_THREADS      256
#define SYNCD_FLUSH_TRIES      5 /* a job whose flush keeps failing is tried this many times, a debounce interval apart, then left until a write queues it again */

/* one message (code SYNCD_QUEUE or SYNCD_UNQUEUE); LG_OK or an error (LG_E_BAD_ARG for a bad id or code, LG_E_IO when the
 * reader is gone) */
lg_err_t syncd_send(int fd, int code, const char *id);

/* the frame for one message, as syncd_send writes it */
void syncd_frame(unsigned char out[SYNCD_MSG], int code, const unsigned char id[16]);

/* The reader's side: an iterator over the bytes just read. Zero-initialize the scanner once and keep it across reads (it
 * holds a frame split between two reads). Each call takes the bytes from *p up to end and advances *p past what it used:
 * 1 a frame completed (code and id are set), 0 the bytes ran out (*p == end), -1 a frame completed but its x is not in
 * 1..17, so it is dropped. Call again until it returns 0. */
typedef struct { unsigned char b[SYNCD_MSG - 1]; unsigned n; } syncd_scan_t;
int syncd_next(syncd_scan_t *s, const unsigned char **p, const unsigned char *end, int *code, unsigned char id[16]);

/* ---- the debounce queue (single-threaded, time is passed in) ---- */
typedef struct syncd_q syncd_q;

syncd_q *syncd_q_new(int64_t quiet_ms, int64_t max_ms);
void syncd_q_free(syncd_q *q);
/* 1 if newly queued, 0 if it was already queued (its last-seen time is refreshed), -1 on ENOMEM */
int syncd_q_add(syncd_q *q, const unsigned char id[16], int64_t now);
/* A flush of the job failed (tries so far, counting this one): queue it again as syncd_q_add does, keeping the larger of
 * the tries it already carries and `tries`. Returns what syncd_q_add does. */
int syncd_q_retry(syncd_q *q, const unsigned char id[16], unsigned tries, int64_t now);
/* 1 if it was queued */
int syncd_q_remove(syncd_q *q, const unsigned char id[16]);
/* removes and returns up to max due entries, oldest first. An entry is due when first-queued + max_ms <= now, or
 * last-seen + quiet_ms <= now; with all set everything is due. tries, if not NULL, gets each entry's failed-flush count. */
size_t syncd_q_due(syncd_q *q, int64_t now, int all, unsigned char (*out)[16], unsigned *tries, size_t max);
size_t syncd_q_len(const syncd_q *q);

/* ---- the process ---- */
typedef struct {
	const char *dir;            /* job directory */
	int fd;                     /* read end of the pipe */
	unsigned threads;           /* flushing threads; 0 = SYNCD_DEFAULT_THREADS */
	int64_t quiet_ms, max_ms;   /* 0 = defaults */
	void (*log)(void *ud, lg_log_level level, const char *msg); /* may be NULL; called from several threads, must be safe */
	void *ud;
	void (*synced)(void *ud, const char *id, lg_err_t err); /* after each flush (LG_OK, or the error; a job that is gone counts as flushed); worker thread. A failed flush is tried again, up to SYNCD_FLUSH_TRIES in all, and this is called after each try */
} syncd_cfg_t;

/* Runs until EOF on cfg->fd, flushes everything still queued, then returns 0. Returns an error if it could not
 * start. Does not touch signal dispositions. */
lg_err_t syncd_run(const syncd_cfg_t *cfg);

#endif
