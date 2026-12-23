#include<errno.h>
#include<string.h>

#include"db_be.h"
#include"lg_error.h"
#include"lg_error_int.h"

lg_err_t lg_err_from_grow(int raw){
	return DB_MAP_FULL == raw ? LG_E_FULL : lg_err_from_raw(raw);
}

lg_err_t lg_err_grow(struct db_t *db, int *tries){
	return ++*tries >= LG_GROW_TRIES ? LG_E_FULL : lg_err_from_grow(db_grow(db));
}

lg_err_t lg_err_from_raw(int raw){
	if(0 == raw)
		return LG_OK;
	if(raw < 0 && raw > -4096)
		raw = -raw;
	int e = db_be_err(raw);
	if(e >= 0)
		return (lg_err_t)e;
	switch(raw){
		case ENOENT:
			return LG_E_NOT_FOUND;
		case ENOMEM:
			return LG_E_NOMEM;
		case ENOSPC: case EFBIG: case EDQUOT:
			return LG_E_FULL;
		case EILSEQ:
			return LG_E_CORRUPT;
		case EEXIST:
			return LG_E_EXISTS;
		case EINVAL:
			return LG_E_BAD_ARG;
		case EAGAIN: case EBUSY: case ETIMEDOUT:
			return LG_E_BUSY;
		case EACCES: case EPERM: case EROFS:
			return LG_E_FORBIDDEN;
		default:
			return LG_E_IO;
	}
}

static const char *const NAMES[LG_E__COUNT] = {
	[LG_OK] = "OK", [LG_E_PARSE] = "PARSE", [LG_E_BAD_ARG] = "BAD_ARG", [LG_E_RESERVED_KEY] = "RESERVED_KEY",
	[LG_E_NOT_FOUND] = "NOT_FOUND", [LG_E_FORBIDDEN] = "FORBIDDEN", [LG_E_EXISTS] = "EXISTS",
	[LG_E_TOO_LARGE] = "TOO_LARGE", [LG_E_LIMIT] = "LIMIT", [LG_E_DIVERGED] = "DIVERGED", [LG_E_SCHEMA] = "SCHEMA", [LG_E_CONFLICT] = "CONFLICT", [LG_E_BUSY] = "BUSY", [LG_E_TIMEOUT] = "TIMEOUT", [LG_E_AGAIN] = "AGAIN",
	[LG_E_FULL] = "FULL", [LG_E_NOMEM] = "NOMEM", [LG_E_READERS_FULL] = "READERS_FULL",
	[LG_E_CRYPTO] = "CRYPTO", [LG_E_CORRUPT] = "CORRUPT", [LG_E_VERSION] = "VERSION", [LG_E_INTERNAL] = "INTERNAL", [LG_E_IO] = "IO",
};

const char *lg_err_name(lg_err_t e){
	return (unsigned)e < LG_E__COUNT && NAMES[e] ? NAMES[e] : "UNKNOWN";
}
