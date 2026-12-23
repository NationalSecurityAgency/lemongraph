#ifndef LG_JOB_H
#define LG_JOB_H

#include <stddef.h>
#include <stdint.h>

#include "lg.h"

/*
 * Job store: one LMDB file per job in a flat directory, "<dir>/<id>.db" (plus LMDB's "<id>.db-lock"). The directory
 * is the one set on the lg_t (lg_set_dir, lg_ctx.h); every call here works in it, and fails with LG_E_BAD_ARG if none is set.
 *
 *  - Create (lg_job_new) builds the job under a hidden temp name; the caller works on it, then publishes it with
 *    link(2), so a half-built job is never visible and an existing ID is never replaced (LG_E_EXISTS).
 *  - Delete renames to a hidden tombstone, then unlinks. Processes that already have the job open keep working;
 *    new opens fail with LG_E_NOT_FOUND. lg_job_sweep clears what a crash left behind.
 *  - Open enforces access (the job's roles) when creds name a user. Denied and missing look the same (LG_E_NOT_FOUND).
 *
 * Every function returns LG_OK or an lg_err_t and records detail on lg.
 * IDs are UUIDs in the canonical 8-4-4-4-12 hex form. Callers may supply either case; the store canonicalizes to
 * lowercase (so case-insensitive filesystems cannot alias two jobs). Version and variant bits are not checked.
 * Generated IDs are UUIDv7 (RFC 9562) and time-ordered, so a directory listing is creation order. Task IDs are made the
 * same way (lg_uuid7_next).
 */

#define LG_JOB_ID_MAX 36 /* length of a canonical UUID, without the NUL */

/* the 16 bytes of a UUID in either case (any UUID, the all-zero sync token included); LG_E_BAD_ARG if id is not one */
lg_err_t lg_job_id_pack(const char *id, uint8_t out[16]);
/* the canonical text of 16 bytes (LG_JOB_ID_MAX + 1 bytes written) */
void lg_job_id_unpack(const uint8_t in[16], char out[LG_JOB_ID_MAX + 1]);

/* 1 if id is already canonical (lowercase) */
int lg_job_id_valid(const char *id);

/* accepts either case, writes the canonical lowercase form (LG_JOB_ID_MAX + 1 bytes); LG_E_BAD_ARG if not a UUID */
lg_err_t lg_job_id_normalize(const char *id, char out[LG_JOB_ID_MAX + 1]);

/* LG_E_BAD_ARG ("job id must be a UUID" on lg) unless id is a UUID of either case */
lg_err_t lg_job_id_check(lg_t *lg, const char *id);

/* A UUIDv7 generator (RFC 9562): a 48-bit millisecond timestamp, a 12-bit counter in rand_a that keeps what one generator
 * hands out in order (random start each millisecond, bumping the timestamp if a millisecond runs out), and 62 random bits.
 * Each lg_t has one, which job IDs are drawn from, so they sort in the order made within a context;
 * across contexts and processes the order holds to the millisecond. Task IDs are drawn from it too. A NULL generator (the one of a NULL lg) makes a one-off ID. time_us is on lg's clock (lg_now). Every ID draws fresh
 * bytes from the OS, so independent generators and processes collide only on a full 73-bit match within a millisecond.
 * out needs LG_JOB_ID_MAX + 1 bytes. */
lg_err_t lg_uuid7_next(lg_uuid7_gen_t *g, int64_t time_us, char out[LG_JOB_ID_MAX + 1]);

/* a new job ID: lg_uuid7_next on lg's generator and clock */
lg_err_t lg_job_new_id(lg_t *lg, char out[LG_JOB_ID_MAX + 1]);

/* A job under construction. lg_job_new makes it in a temp file with the flow tables set up; the job is invisible until
 * lg_job_publish links it into place (link(2): LG_E_EXISTS if the id exists by then), and lg_job_discard throws it away. Exactly
 * one of the two ends the handle. id (any case) NULL generates one. opts->keys, if set, is the job's key schema, which cannot
 * change afterwards. LG_E_EXISTS if id already names a job. */
typedef struct lg_job_new lg_job_new_t;
lg_err_t lg_job_new(lg_t *lg, const char *id, const lg_graph_opts_t *opts, lg_job_new_t **out);

/* The open temp graph, owned by the handle (do not close it): run any number of transactions on it, none open when the
 * job is published. */
lg_graph_t lg_job_graph(lg_job_new_t *nj);

/* Publishes the job and frees the handle, also on failure (nothing is visible then). idout (optional, LG_JOB_ID_MAX + 1
 * bytes) receives the final ID. */
lg_err_t lg_job_publish(lg_job_new_t *nj, char *idout);

/* Discards the job and frees the handle; NULL is fine. */
void lg_job_discard(lg_job_new_t *nj);

#define LG_USER_MAX 1024 /* bytes of a user: text without control characters (lg_req refuses any other, and $roles holds no other) */
#define LG_ROLE_MAX 1024 /* bytes of a role, held to the same rule */

typedef struct {
	const char *user;               /* NULL: unscoped, no check */
	size_t ulen;
	const void *const *roles;       /* requested roles, any one suffices; none: user must hold some role */
	const size_t *rlens;
	size_t nroles;
} lg_creds_t;

/* flags as for lg_graph_open, but opening never creates (CREATE/EXCL are ignored); creds may be NULL */
lg_err_t lg_job_open(lg_t *lg, const char *id, unsigned int flags, const lg_graph_opts_t *opts,
                     const lg_creds_t *creds, lg_graph_t *out);

/* "<dir>/<id>.db" for a canonical or any-case id; LG_E_TOO_LARGE if it does not fit, LG_E_BAD_ARG for a bad id */
lg_err_t lg_job_path(lg_t *lg, char *out, size_t cap, const char *id);

/* The all-zero UUID is never a job: in sync notifications and lg_job_sync it names the job index file instead. */
#define LG_INDEX_FILE ".index.db"
#define LG_SYNC_INDEX_ID "00000000-0000-0000-0000-000000000000"
/* Flushes the job file to disk (fdatasync on a fresh descriptor; opens no LMDB environment, so it is safe from any
 * process and from threads). LG_E_NOT_FOUND if the job is gone. */
lg_err_t lg_job_sync(lg_t *lg, const char *id);

/* 1 if a published job has this id (a malformed id names none). */
int lg_job_exists(lg_t *lg, const char *id);

lg_err_t lg_job_delete(lg_t *lg, const char *id);

/* Every published job in ID order. The directory is read when the list opens, so nothing is held afterwards and jobs
 * may be added or deleted while it is walked. lg_job_list_next returns the next id (valid until the next call or the
 * close), NULL at the end; lg_job_list_close(NULL) is fine. */
typedef struct lg_job_list lg_job_list_t;
lg_err_t lg_job_list_open(lg_t *lg, lg_job_list_t **out);
const char *lg_job_list_next(lg_job_list_t *l);
void lg_job_list_close(lg_job_list_t *l);

/* removes tombstones and temp files older than min_age_sec; reports how many files were removed */
lg_err_t lg_job_sweep(lg_t *lg, int64_t min_age_sec, size_t *removed);

#endif
