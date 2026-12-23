#ifndef LG_CTX_H
#define LG_CTX_H

#include<stdarg.h>
#include<stddef.h>
#include<stdint.h>

#include"lg_error.h"

// Library context: owns logging and clock hooks and the last-error detail. No globals; one per thread of use (a
// service's worker or an embedder's thread). Not thread-safe; the library starts no threads of its own.
typedef struct lg_t lg_t;

typedef enum { LG_LOG_ERROR, LG_LOG_WARN, LG_LOG_INFO, LG_LOG_DEBUG } lg_log_level;
// Who is speaking: the storage layer (job files, growth), the job index, a network front end (LG_SUB_HTTP, for the one that logs through
// this context), and durability (sync).
// Each has its own level, so a noisy one can be turned up without the others.
typedef enum { LG_SUB_DB, LG_SUB_INDEX, LG_SUB_HTTP, LG_SUB_SYNC, LG_SUBS } lg_log_sub;
typedef void (*lg_log_fn)(void *ud, lg_log_sub sub, lg_log_level level, const char *msg);
typedef struct { lg_log_level max[LG_SUBS]; } lg_log_levels_t; // a message is emitted when its level <= max[its subsystem]
const char *lg_log_level_name(lg_log_level level); // "error", "warn", "info", "debug"
const char *lg_log_sub_name(lg_log_sub sub); // "db", "index", "http", "sync"
// Reads "LEVEL" (every subsystem) or a comma list of "LEVEL" and "SUB=LEVEL", applied left to right on top of *lv, so
// "warn,http=info" is warn everywhere but http. LG_OK, or LG_E_BAD_ARG for an unknown name (*lv is then untouched).
lg_err_t lg_log_parse(const char *spec, lg_log_levels_t *lv);
typedef int64_t (*lg_clock_fn)(void *ud); // microseconds since the Unix epoch, UTC

// state of a UUIDv7 generator (job.h): the last millisecond handed out and the counter within it; zero is a fresh one
typedef struct { int64_t ms; unsigned ctr; } lg_uuid7_gen_t;

lg_t *lg_new(void); // default: silent log, system clock
void lg_free(lg_t *lg);
/*
 * Allocator hook. Memory the library hands to callers (lg_graph_string results, lg_node_t / lg_edge_t / lg_prop_t
 * / lg_entry_t records, lg_value_* and lg_value_merge output, ...) is allocated through the context's allocator and MUST be
 * released with lg_mem_free(), never free(). lg_mem_free needs no context: each block remembers where it came from.
 * With the default (libc) allocator, or lg == NULL, blocks have an internal header and remain 16-byte aligned;
 * 32-bit libc allocation and reallocation use an aligned allocate-and-copy path when needed.
 *
 * Set the allocator before first use (lg_set_allocator returns LG_E_BUSY while blocks from the current one are live).
 * Every block must be freed before lg_free(lg); lg_mem_live reports how many are outstanding. Callbacks must behave
 * like malloc/free (16-byte aligned results, NULL on failure; free is never given NULL). `realloc` may be NULL, in
 * which case the library allocates, copies and frees. Sizes passed to free/realloc are the sizes asked for.
 *
 * Coverage: all boundary-crossing memory above, and the library's own per-request working memory that goes through
 * lg_mem_alloc. Not covered: the storage engine's internals, libc stdio, a front end's per-connection state, and
 * short-lived scratch inside the core that is allocated and freed in the same function with libc.
 */
typedef struct {
	void *(*alloc)(void *ud, size_t n);
	void *(*realloc)(void *ud, void *p, size_t old_n, size_t n); // optional
	void (*free)(void *ud, void *p, size_t n);
	void *ud;
} lg_allocator_t;
lg_err_t lg_set_allocator(lg_t *lg, const lg_allocator_t *a); // NULL restores libc
void *lg_mem_alloc(lg_t *lg, size_t n); // lg may be NULL (libc); NULL on failure (out of memory)
void *lg_mem_realloc(lg_t *lg, void *p, size_t n); // p NULL allocates; lg is only used then
void lg_mem_free(void *p); // NULL is fine
size_t lg_mem_live(lg_t *lg); // blocks allocated through lg and not yet freed

// The job directory: where every job, the job index and the store calls work. Set it before first use. The string is not
// copied: the caller owns it and keeps it valid and unchanged for the life of the lg_t (until lg_free, or a later lg_set_dir). It is used as given at every call,
// so a relative one follows the process's working directory; a caller that may chdir passes an absolute path. Nothing is
// checked here (a missing directory fails the first call that needs it). NULL or "" is LG_E_BAD_ARG.
// lg_get_dir is NULL until set; lg may be NULL.
lg_err_t lg_set_dir(lg_t *lg, const char *dir);
const char *lg_get_dir(lg_t *lg);

void lg_set_log(lg_t *lg, lg_log_fn fn, void *ud, lg_log_level max_level); // every subsystem at max_level; fn NULL silences
void lg_set_log_levels(lg_t *lg, const lg_log_levels_t *lv); // per subsystem; keeps the sink
void lg_set_clock(lg_t *lg, lg_clock_fn fn, void *ud); // lg_now and lg_mono both read it; fn NULL restores the system clocks
void lg_set_query_budget(lg_t *lg, uint64_t entities); // per-query matcher budget; 0 = LG_QUERY_BUDGET. Set before serving requests
uint64_t lg_query_budget(lg_t *lg);
void lg_set_query_deadline(lg_t *lg, uint64_t ms); // per-query matcher wall-clock deadline on the lg clock; 0 = LG_QUERY_DEADLINE_MS. Set before serving requests
uint64_t lg_query_deadline(lg_t *lg);
void lg_set_query_max_time(lg_t *lg, uint64_t ms); // how long one query answer may stay open, reader waits included; 0 = LG_QUERY_MAX_TIME_MS
uint64_t lg_query_max_time(lg_t *lg);

// Durability notifications: with LG_SYNC_LAZY jobs are written unsynced and the host is told which ones to flush
// (lgd forwards them to its sync process; an embedder drives lg_job_sync itself). id is the canonical job id.
typedef enum { LG_SYNC_DIRTY, LG_SYNC_FORGET } lg_sync_event; // written / deleted
typedef void (*lg_sync_fn)(void *ud, lg_sync_event ev, const char *id);
void lg_set_sync_hook(lg_t *lg, lg_sync_fn fn, void *ud); // fn NULL removes it

// all accept lg == NULL (log is dropped, clock is the system clock, error detail is not kept)
void lg_logf(lg_t *lg, lg_log_sub sub, lg_log_level level, const char *fmt, ...) __attribute__((format(printf, 4, 5)));
int64_t lg_now(lg_t *lg);
// microseconds on a monotonic clock (osal_mono_us), for durations: deadlines and waits, which a step of the wall clock must
// not move. lg_set_clock's clock drives it too, so a test can move both.
int64_t lg_mono(lg_t *lg);

// What the last failing call on this context said, to log or show: the code (LG_OK if none) and a message (truncated to fit;
// empty when the failure had nothing to add to its code). Meaningful right after a call that failed.
lg_err_t lg_last_error(lg_t *lg, const char **msg);
int lg_last_error_offset(lg_t *lg, uint64_t *offset); // 1 and the input byte offset (PARSE errors) if the last error carries one

#endif
