/* Deflate compression on miniz; see zc.h. miniz does raw deflate and the zlib wrapper (adler32 included); the gzip
 * wrapper is raw deflate between a header and a trailer (crc32, length) written and checked here. */
#include <stdint.h>
#include <stdlib.h>
#include <string.h>

#include "miniz.h"
#include "zc.h"

#define GZ_FHCRC 2
#define GZ_FEXTRA 4
#define GZ_FNAME 8
#define GZ_FCOMMENT 16

/* gzip's fixed header: magic, CM deflate, no flags, no mtime, XFL 0, OS 255 (unknown) */
static const unsigned char GZ_HEAD[10] = { 0x1f, 0x8b, 8, 0, 0, 0, 0, 0, 0, 255 };

/* A caller with nothing to feed may pass NULL, but pointer arithmetic on NULL is UB even when adding 0 (UBSan flags it),
 * and miniz advances next_in unconditionally: aim it here instead. */
static const unsigned char NOTHING[1];

static void put_le32(unsigned char *p, uint32_t v){
	for(int i = 0; i < 4; i++)
		p[i] = (unsigned char)(v >> (8 * i));
}

static uint32_t get_le32(const unsigned char *p){
	return (uint32_t)p[0] | (uint32_t)p[1] << 8 | (uint32_t)p[2] << 16 | (uint32_t)p[3] << 24;
}

struct zc_def {
	mz_stream s;
	zc_wrap_t wrap;
	int started, finished, broken;
	uint32_t crc, size; // gzip: of the input so far (size mod 2^32)
};

// a deflater that failed stays failed
static int broke(zc_def_t *z){
	z->broken = 1;
	return -1;
}

zc_def_t *zc_def_new(zc_wrap_t wrap, int level){
	if(wrap != ZC_RAW && wrap != ZC_ZLIB && wrap != ZC_GZIP)
		return NULL;
	zc_def_t *z = calloc(1, sizeof *z);
	if(!z)
		return NULL;
	if(level < 1 || level > 9)
		level = MZ_DEFAULT_LEVEL;
	if(mz_deflateInit2(&z->s, level, MZ_DEFLATED, wrap == ZC_ZLIB ? MZ_DEFAULT_WINDOW_BITS : -MZ_DEFAULT_WINDOW_BITS, 8,
	                   MZ_DEFAULT_STRATEGY) != MZ_OK){
		free(z);
		return NULL;
	}
	z->wrap = wrap;
	z->crc = (uint32_t)MZ_CRC32_INIT;
	return z;
}

int zc_def_run(zc_def_t *z, const void *in, size_t n, zc_flush_t flush, zc_sink_fn sink, void *ud){
	if(z->finished || z->broken)
		return -1;
	if(!z->started){
		z->started = 1;
		if(z->wrap == ZC_GZIP && sink(ud, GZ_HEAD, sizeof GZ_HEAD))
			return broke(z);
	}
	const int mode = flush == ZC_FINISH ? MZ_FINISH : flush == ZC_SYNC ? MZ_SYNC_FLUSH : MZ_NO_FLUSH;
	const unsigned char *p = in ? in : NOTHING;
	unsigned char out[8192];
	do{
		// miniz counts in unsigned int: feed at most 1 GiB a turn
		const size_t k = n > ((size_t)1 << 30) ? ((size_t)1 << 30) : n;
		if(z->wrap == ZC_GZIP && k){
			z->crc = (uint32_t)mz_crc32(z->crc, p, k);
			z->size += (uint32_t)k;
		}
		z->s.next_in = p;
		z->s.avail_in = (unsigned int)k;
		const int last = k == n;
		for(;;){
			z->s.next_out = out;
			z->s.avail_out = sizeof out;
			const int rc = mz_deflate(&z->s, last ? mode : MZ_NO_FLUSH);
			if(rc != MZ_OK && rc != MZ_STREAM_END && rc != MZ_BUF_ERROR)
				return broke(z);
			const size_t got = sizeof out - z->s.avail_out;
			if(got && sink(ud, out, got))
				return broke(z);
			if(rc == MZ_STREAM_END){
				z->finished = 1;
				break;
			}
			if(z->s.avail_out && !z->s.avail_in)
				break; // the output was not filled and the input is taken: this turn has given all it can
		}
		p += k;
		n -= k;
	}while(n);
	if(z->finished && z->wrap == ZC_GZIP){
		unsigned char t[8];
		put_le32(t, z->crc);
		put_le32(t + 4, z->size);
		if(sink(ud, t, sizeof t))
			return broke(z);
	}
	if(flush == ZC_FINISH && !z->finished)
		return broke(z);
	return 0;
}

void zc_def_free(zc_def_t *z){
	if(!z)
		return;
	mz_deflateEnd(&z->s);
	free(z);
}

/* The inflater reads gzip's header a byte at a time (it may arrive split over calls), then the deflate data, then the
 * 8-byte trailer. */
enum { IN_DETECT, IN_HEAD, IN_BODY, IN_TRAIL, IN_DONE, IN_BAD };
enum { H_FIXED, H_XLEN, H_EXTRA, H_NAME, H_COMMENT, H_HCRC, H_END };

struct zc_inf {
	mz_stream s;
	zc_wrap_t wrap;
	int state, open;
	int hstep;              // which part of the gzip header is being read (H_*)
	unsigned char hbuf[10]; // the fixed header, then the trailer
	size_t hn, skip;        // bytes of hbuf held; bytes left to skip (the extra field, the header crc)
	int flags;
	uint32_t crc, size;
	uint64_t fed, made; // bytes given to and taken from the deflate decoder (MAX_RATIO)
	int stalls;         // calls in a row that did nothing though they had input and room
};

#define STALLS 4

/* No valid deflate stream expands more than this: the shortest symbol (a length and a distance code of one bit each)
 * writes 258 bytes for 2 bits. A stream that outgrows this bound plus one window is refused as corrupt, whatever the
 * decoder below makes of it, so no input can cost more output than the most compressible real one. */
#define MAX_RATIO 1032
#define WINDOW (32 * 1024)

zc_inf_t *zc_inf_new(zc_wrap_t wrap){
	zc_inf_t *z = calloc(1, sizeof *z);
	if(!z)
		return NULL;
	z->wrap = wrap;
	z->crc = (uint32_t)MZ_CRC32_INIT;
	z->state = wrap == ZC_AUTO ? IN_DETECT : wrap == ZC_GZIP ? IN_HEAD : IN_BODY;
	return z;
}

static int inf_open(zc_inf_t *z){
	if(mz_inflateInit2(&z->s, z->wrap == ZC_ZLIB ? MZ_DEFAULT_WINDOW_BITS : -MZ_DEFAULT_WINDOW_BITS) != MZ_OK)
		return -1;
	z->open = 1;
	return 0;
}

// reads the gzip header from *in; 1 when it is complete, 0 for more input, -1 when it is not one we take
static int gz_head(zc_inf_t *z, const unsigned char **in, size_t *inlen){
	while(*inlen && z->hstep != H_END){
		const unsigned char c = **in;
		++*in;
		--*inlen;
		switch(z->hstep){
		case H_FIXED:
			z->hbuf[z->hn++] = c;
			if(z->hn < 10)
				break;
			if(z->hbuf[0] != 0x1f || z->hbuf[1] != 0x8b || z->hbuf[2] != 8 || (z->hbuf[3] & 0xe0))
				return -1;
			z->flags = z->hbuf[3];
			z->hn = z->skip = 0;
			z->hstep = H_XLEN;
			if(!(z->flags & GZ_FEXTRA))
				z->hstep = H_NAME;
			break;
		case H_XLEN:
			z->skip |= (size_t)c << (8 * z->hn);
			if(++z->hn == 2)
				z->hstep = z->skip ? H_EXTRA : H_NAME;
			break;
		case H_EXTRA:
			if(!--z->skip)
				z->hstep = H_NAME;
			break;
		case H_NAME:
			if(!(z->flags & GZ_FNAME) || !c)
				z->hstep = H_COMMENT;
			if(!(z->flags & GZ_FNAME)){ // that byte was not part of a name: take it again
				--*in;
				++*inlen;
			}
			break;
		case H_COMMENT:
			if(!(z->flags & GZ_FCOMMENT) || !c)
				z->hstep = H_HCRC, z->skip = 2;
			if(!(z->flags & GZ_FCOMMENT)){
				--*in;
				++*inlen;
			}
			break;
		case H_HCRC: // the header crc, which zlib does not check either
			if(!(z->flags & GZ_FHCRC)){
				--*in;
				++*inlen;
				z->hstep = H_END;
			}else if(!--z->skip){
				z->hstep = H_END;
			}
			break;
		}
	}
	return z->hstep == H_END;
}

int zc_inf_run(zc_inf_t *z, const void **inp, size_t *inlen, void *out, size_t *outlen){
	const unsigned char *in = *inp ? *inp : NOTHING;
	const size_t room = *outlen;
	int rc = ZC_OK;
	*outlen = 0;
	while(rc == ZC_OK){
		if(z->state == IN_DETECT){
			// zlib: CM 8 in the low nibble and a header that is a multiple of 31; gzip: its magic
			if(!*inlen)
				break;
			if(in[0] == 0x1f){
				z->wrap = ZC_GZIP;
				z->state = IN_HEAD;
			}else{
				z->wrap = ZC_ZLIB;
				z->state = IN_BODY;
			}
		}else if(z->state == IN_HEAD){
			const int h = gz_head(z, &in, inlen);
			if(h < 0)
				z->state = IN_BAD;
			else if(!h)
				break;
			else
				z->state = IN_BODY;
		}else if(z->state == IN_BODY){
			if(!z->open && inf_open(z)){
				z->state = IN_BAD;
				break;
			}
			if(*outlen == room)
				break;
			unsigned char *o = (unsigned char *)out + *outlen;
			const size_t want = room - *outlen;
			z->s.next_in = in;
			z->s.avail_in = (unsigned int)(*inlen > UINT32_MAX / 2 ? UINT32_MAX / 2 : *inlen);
			z->s.next_out = o;
			z->s.avail_out = (unsigned int)(want > UINT32_MAX / 2 ? UINT32_MAX / 2 : want);
			const unsigned int ai = z->s.avail_in, ao = z->s.avail_out;
			const int r = mz_inflate(&z->s, MZ_SYNC_FLUSH);
			const size_t took = ai - z->s.avail_in, made = ao - z->s.avail_out;
			in += took;
			*inlen -= took;
			*outlen += made;
			z->fed += took;
			z->made += made;
			if(took || made)
				z->stalls = 0;
			if(z->made > z->fed * MAX_RATIO + WINDOW){
				z->state = IN_BAD;
				continue;
			}
			if(z->wrap == ZC_GZIP && made){
				z->crc = (uint32_t)mz_crc32(z->crc, o, made);
				z->size += (uint32_t)made;
			}
			if(r == MZ_STREAM_END){
				z->state = z->wrap == ZC_GZIP ? IN_TRAIL : IN_DONE;
				z->hn = 0;
			}else if((r == MZ_BUF_ERROR || r == MZ_OK) && !took && !made){
				// with input and room the decoder may do nothing on one call (as its window wraps) and go on at the next; a
				// stream that does nothing several times running can go no further
				if(!ai || !ao)
					break; // needs more input or more room
				if(++z->stalls > STALLS)
					z->state = IN_BAD;
			}else if(r != MZ_OK && r != MZ_BUF_ERROR){ // BUF_ERROR: it needs more input (and may have written some first)
				z->state = IN_BAD;
			}
		}else if(z->state == IN_TRAIL){
			while(*inlen && z->hn < 8){
				z->hbuf[z->hn++] = *in++;
				--*inlen;
			}
			if(z->hn < 8)
				break;
			z->state = get_le32(z->hbuf) == z->crc && get_le32(z->hbuf + 4) == z->size ? IN_DONE : IN_BAD;
		}else{
			rc = z->state == IN_DONE ? ZC_END : ZC_ERR;
		}
	}
	if(*inp) // a NULL input (with no length) stays NULL rather than becoming NOTHING
		*inp = in;
	return rc;
}

void zc_inf_free(zc_inf_t *z){
	if(!z)
		return;
	if(z->open)
		mz_inflateEnd(&z->s);
	free(z);
}
