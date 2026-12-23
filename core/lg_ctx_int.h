#ifndef LG_CTX_INT_H
#define LG_CTX_INT_H

/* Not installed: what the subsystems of core/ share through the context. */

#include "lg_ctx.h"

// the context's own UUIDv7 generator, which job and task IDs come from; NULL for lg == NULL (lg_uuid7_next then makes a one-off ID)
lg_uuid7_gen_t *lg_uuid7_gen(lg_t *lg);
void *lg_mem_calloc(lg_t *lg, size_t n);
// one opaque slot for a subsystem's per-context cache (the job index); fn releases it in lg_free
void *lg_cache_get(lg_t *lg);
void lg_cache_set(lg_t *lg, void *p, void (*fn)(void *));
// tells the sync hook (lg_set_sync_hook) that a job was written or deleted
void lg_sync_note(lg_t *lg, lg_sync_event ev, const char *id);

#endif
