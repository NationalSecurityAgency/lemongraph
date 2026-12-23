#define _GNU_SOURCE
#include "json.h"

#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>

#include "arr.h"
#include "jsb.h"

#define CHUNK 16384

typedef struct {
	uint8_t *mem;
	size_t n, cap;
	int fd;
	size_t spool_at, spooled;
	size_t depth, max_depth;
	int too_deep;
} store_t;

static int open_spool(void){
	const char *tmp = getenv("TMPDIR");
	if(!tmp || !*tmp)
		tmp = "/tmp";
	int fd;
#ifdef O_TMPFILE
	fd = open(tmp, O_TMPFILE | O_RDWR | O_CLOEXEC, 0600);
	if(fd >= 0)
		return fd;
#endif
	char path[4096];
	snprintf(path, sizeof path, "%s/lg-body-XXXXXX", tmp);
	fd = mkostemp(path, O_CLOEXEC);
	if(fd >= 0)
		unlink(path);
	return fd;
}

static int write_all(int fd, const uint8_t *p, size_t n){
	while(n){
		ssize_t k = write(fd, p, n);
		if(k < 0){
			if(errno == EINTR)
				continue;
			return -1;
		}
		p += k;
		n -= (size_t)k;
	}
	return 0;
}

// counts container nesting over jsb output; text never holds bytes >= 0xf5
static void scan_depth(store_t *s, const uint8_t *p, size_t n){
	for(size_t i = 0; i < n; i++){
		uint8_t c = p[i];
		if(c == JSB_OBJ || c == JSB_ARR){
			if(++s->depth > s->max_depth)
				s->too_deep = 1;
		}else if((c == JSB_OBJ_END || c == JSB_ARR_END) && s->depth){
			s->depth--;
		}
	}
}

// LG_OK, LG_E_NOMEM, or LG_E_IO when the spool file fails
static lg_err_t store_add(store_t *s, const uint8_t *p, size_t n){
	if(s->fd < 0 && s->n + n > s->spool_at){
		if((s->fd = open_spool()) < 0)
			return LG_E_IO;
		if(s->n && write_all(s->fd, s->mem, s->n))
			return LG_E_IO;
		s->spooled = s->n;
		s->n = 0;
		free(s->mem);
		s->mem = NULL;
		s->cap = 0;
	}
	if(s->fd >= 0){
		if(write_all(s->fd, p, n))
			return LG_E_IO;
		s->spooled += n;
		return LG_OK;
	}
	uint8_t *m = lg_grow(s->mem, &s->cap, s->n + n, 1, 4096);
	if(!m)
		return LG_E_NOMEM;
	s->mem = m;
	memcpy(s->mem + s->n, p, n);
	s->n += n;
	return LG_OK;
}

static int fail(json_err_t *e, lg_err_t code, uint64_t off, const char *msg){
	e->code = code;
	e->offset = off;
	e->read_failed = 0;
	snprintf(e->message, sizeof e->message, "%s", msg);
	return -1;
}

static int is_ws(uint8_t c){
	return c == ' ' || c == '\t' || c == '\n' || c == '\r';
}

static int body_read(json_body_t *out, json_read_fn rd, void *ud, size_t max_depth, size_t spool_at, json_err_t *err, int head_obj){
	memset(out, 0, sizeof *out);
	memset(err, 0, sizeof *err);
	if(max_depth < 1)
		max_depth = 1;
	if(max_depth > JSON_MAX_DEPTH_LIMIT)
		max_depth = JSON_MAX_DEPTH_LIMIT;

	store_t st = { .fd = -1, .spool_at = spool_at, .max_depth = max_depth };
	// jsb's own limit rounds up and bites only on non-empty containers; ours is exact, so give jsb headroom
	size_t jsz = sizeof(jsb_unit_t) * jsb_units(max_depth + 8);
	jsb_t *jsb = malloc(jsz);
	uint8_t *in = malloc(CHUNK), *ob = malloc(CHUNK);
	int rv = -1;
	if(!jsb || !in || !ob){
		fail(err, LG_E_NOMEM, 0, "out of memory");
		goto done;
	}
	jsb_init(jsb, 0, jsz);
	jsb->next_out = ob;
	jsb->avail_out = CHUNK;

	ssize_t k = rd(ud, in, CHUNK);
	if(k < 0){
		err->read_failed = 1;
		goto done;
	}
	if(k == 0){
		rv = 0; // no document
		goto done;
	}
	jsb->next_in = in;
	jsb->avail_in = (size_t)k;
	int eof = 0, first = -1; // first: leading byte of the encoded document, kept so the head-mode check ignores spooling
	size_t r;
	for(;;){
		r = jsb_update(jsb);
		size_t got = (size_t)(jsb->next_out - ob);
		if(got){
			if(first < 0)
				first = ob[0];
			scan_depth(&st, ob, got);
			if(st.too_deep){
				char m[64];
				snprintf(m, sizeof m, "nesting deeper than %zu levels", max_depth);
				fail(err, LG_E_LIMIT, jsb->total_in, m);
				goto done;
			}
			lg_err_t e = store_add(&st, ob, got);
			if(e){
				fail(err, e, 0, LG_E_NOMEM == e ? "out of memory" : "cannot spool request body");
				goto done;
			}
			jsb->next_out = ob;
			jsb->avail_out = CHUNK;
		}
		if(r == JSB_ERROR){
			if(jsb->depth >= jsb->maxdepth)
				fail(err, LG_E_LIMIT, jsb->total_in, "document nests too deeply");
			else
				fail(err, LG_E_PARSE, jsb->total_in, "malformed JSON");
			goto done;
		}
		if(r == JSB_DONE)
			break;
		if(!jsb->avail_in && !eof){
			k = rd(ud, in, CHUNK);
			if(k < 0){
				err->read_failed = 1;
				goto done;
			}
			if(k == 0){
				jsb_eof(jsb);
				eof = 1;
			}else{
				jsb->next_in = in;
				jsb->avail_in = (size_t)k;
			}
		}
	}
	// only whitespace may follow the document
	uint64_t off = jsb->total_in;
	for(;;){
		while(jsb->avail_in){
			if(!is_ws(*jsb->next_in)){
				if(head_obj && first == JSB_OBJ){
					out->trailing = 1;
					goto taken;
				}
				fail(err, LG_E_PARSE, off, "unexpected data after the JSON document");
				goto done;
			}
			jsb->next_in++;
			jsb->avail_in--;
			off++;
		}
		if(eof)
			break;
		k = rd(ud, in, CHUNK);
		if(k < 0){
			err->read_failed = 1;
			goto done;
		}
		if(k == 0)
			break;
		jsb->next_in = in;
		jsb->avail_in = (size_t)k;
	}

taken:
	if(st.fd >= 0){
		size_t len = st.spooled;
		void *m = mmap(NULL, len, PROT_READ, MAP_PRIVATE, st.fd, 0);
		if(m == MAP_FAILED){
			fail(err, LG_E_IO, 0, "cannot map spooled request body");
			goto done;
		}
		out->map = m;
		out->maplen = len;
		out->data = m;
		out->len = len;
	}else{
		out->mem = st.mem;
		out->data = st.mem;
		out->len = st.n;
		st.mem = NULL;
	}
	rv = 0;
done:
	if(st.fd >= 0)
		close(st.fd);
	free(st.mem);
	free(jsb);
	free(in);
	free(ob);
	return rv;
}

int json_body_read(json_body_t *out, json_read_fn rd, void *ud, size_t max_depth, size_t spool_at, json_err_t *err){
	return body_read(out, rd, ud, max_depth, spool_at, err, 0);
}

int json_body_read_head(json_body_t *out, json_read_fn rd, void *ud, size_t max_depth, size_t spool_at, json_err_t *err){
	return body_read(out, rd, ud, max_depth, spool_at, err, 1);
}

void json_body_free(json_body_t *b){
	if(b->map)
		munmap(b->map, b->maplen);
	free(b->mem);
	memset(b, 0, sizeof *b);
}

static int stream(json_read_fn pull, void *pud, json_sink_fn sink, void *sud, uint32_t flags){
	size_t jsz = sizeof(jsb_unit_t) * jsb_units(JSON_MAX_DEPTH_LIMIT + 16);
	jsb_t *jsb = malloc(jsz);
	uint8_t *in = malloc(CHUNK), *ob = malloc(CHUNK);
	int rv = -1;
	if(!jsb || !in || !ob)
		goto done;
	jsb_init(jsb, JSB_REVERSE | flags, jsz);
	jsb->next_in = NULL;
	jsb->avail_in = 0;
	jsb->next_out = ob;
	jsb->avail_out = CHUNK;
	int eof = 0;
	for(;;){
		if(!jsb->avail_in && !eof){
			ssize_t k = pull(pud, in, CHUNK);
			if(k < 0)
				goto done;
			if(k == 0){
				jsb_eof(jsb);
				eof = 1;
			}else{
				jsb->next_in = in;
				jsb->avail_in = (size_t)k;
			}
		}
		size_t r = jsb_update(jsb);
		size_t got = (size_t)(jsb->next_out - ob);
		if(got && (!jsb->avail_out || r != JSB_OK)){
			if(sink(sud, ob, got))
				goto done;
			jsb->next_out = ob;
			jsb->avail_out = CHUNK;
		}
		if(r == JSB_ERROR)
			goto done;
		if(r == JSB_DONE)
			break;
	}
	rv = 0;
done:
	free(jsb);
	free(in);
	free(ob);
	return rv;
}

int json_stream(json_read_fn pull, void *pud, json_sink_fn sink, void *sud){
	return stream(pull, pud, sink, sud, 0);
}

typedef struct { json_sink_fn sink; void *sud; int pending; } array_t;

// Records arrive as lines. A newline is held back until more output follows: then it becomes ",\n", so the last record
// keeps a bare newline (JSON text never holds a raw newline, so only record ends are held).
static int array_sink(void *ud, const void *buf, size_t len){
	array_t *a = ud;
	const char *p = buf, *end = p + len;
	while(p < end){
		if(a->pending && a->sink(a->sud, ",\n", 2))
			return -1;
		a->pending = 0;
		const char *nl = memchr(p, '\n', (size_t)(end - p));
		size_t n = nl ? (size_t)(nl - p) : (size_t)(end - p);
		if(n && a->sink(a->sud, p, n))
			return -1;
		a->pending = nl != NULL;
		p = nl ? nl + 1 : end;
	}
	return 0;
}

int json_stream_array(json_read_fn pull, void *pud, json_sink_fn sink, void *sud){
	array_t a = { sink, sud, 0 };
	if(sink(sud, "[\n", 2) || stream(pull, pud, array_sink, &a, JSB_LINES))
		return -1;
	return sink(sud, a.pending ? "\n]\n" : "]\n", a.pending ? 3 : 2) ? -1 : 0;
}
