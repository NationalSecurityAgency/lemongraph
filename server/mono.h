#ifndef LG_MONO_H
#define LG_MONO_H

/* the web layer's one clock: thin wrappers over osal_mono_us (core/osal.c), which every build that includes this links.
 * Monotonic, and coarse where the system has a coarse clock (a few milliseconds): for timeouts and durations. */

#include <stdint.h>
#include "osal.h"

static inline int64_t mono_us(void){ return osal_mono_us(); }
static inline int64_t mono_ms(void){ return mono_us() / 1000; }

#endif
