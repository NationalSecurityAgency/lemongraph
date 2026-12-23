#ifndef LG_ZC_H
#define LG_ZC_H

/* Deflate compression for lgd, on the vendored miniz (third_party/miniz): HTTP's gzip and deflate encodings, both ways,
 * and the raw deflate the core stores compressed values in. The framing miniz leaves out (gzip's header and trailer) is
 * done here, so nothing else needs a system zlib.
 *
 * Framing: ZC_RAW is a bare deflate stream (RFC 1951), ZC_ZLIB its zlib wrapper (RFC 1950, HTTP's "deflate"), ZC_GZIP
 * the gzip one (RFC 1952: a single member; a header's optional fields are read and skipped). An inflater may also take
 * ZC_AUTO: zlib or gzip, whichever the first bytes say. */
#include <stddef.h>

typedef enum { ZC_RAW, ZC_ZLIB, ZC_GZIP, ZC_AUTO } zc_wrap_t;
typedef enum { ZC_NONE, ZC_SYNC, ZC_FINISH } zc_flush_t;

/* Compressed bytes go to sink as they are made; a sink that returns nonzero stops the deflater with an error. */
typedef int (*zc_sink_fn)(void *ud, const void *p, size_t n);

typedef struct zc_def zc_def_t;
/* level 1-9, or -1 (or anything else out of range) for the default (6); NULL when out of memory or wrap is ZC_AUTO */
zc_def_t *zc_def_new(zc_wrap_t wrap, int level);
/* feeds n bytes (n may be 0) and then, as flush says, nothing more (ZC_NONE: the deflater may hold output back),
 * everything so far on a byte boundary (ZC_SYNC: a reader can decode all of it), or the end of the stream (ZC_FINISH:
 * nothing may be fed after it). 0, or -1 when the sink failed or the deflater is finished or broken. */
int zc_def_run(zc_def_t *z, const void *in, size_t n, zc_flush_t flush, zc_sink_fn sink, void *ud);
void zc_def_free(zc_def_t *z);

typedef struct zc_inf zc_inf_t;
zc_inf_t *zc_inf_new(zc_wrap_t wrap); // NULL when out of memory
/* Decodes from *in (*inlen bytes) into out (*outlen bytes of room), moving *in and *inlen past what it took and setting
 * *outlen to what it wrote. Returns ZC_OK (call again: with more input once *inlen is 0, else with more room), ZC_END
 * (the stream and its trailer are complete, its check values match; input after it is left in *in), or ZC_ERR (a corrupt
 * or unsupported stream; final). */
enum { ZC_OK = 0, ZC_END = 1, ZC_ERR = -1 };
int zc_inf_run(zc_inf_t *z, const void **in, size_t *inlen, void *out, size_t *outlen);
void zc_inf_free(zc_inf_t *z);

#endif
