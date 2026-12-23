#ifndef GLUE_STATUS_H
#define GLUE_STATUS_H

#include "lg_error.h"

/* The HTTP status a library error is reported as. */
static inline int glue_http_status(lg_err_t e){
	switch(e){
		case LG_OK: return 200;
		case LG_E_PARSE: case LG_E_BAD_ARG: case LG_E_RESERVED_KEY: return 400;
		case LG_E_NOT_FOUND: case LG_E_FORBIDDEN: return 404;
		case LG_E_EXISTS: case LG_E_CONFLICT: return 409;
		case LG_E_TOO_LARGE: return 413;
		case LG_E_LIMIT: case LG_E_DIVERGED: case LG_E_SCHEMA: case LG_E_VERSION: return 422;
		case LG_E_BUSY: case LG_E_NOMEM: case LG_E_READERS_FULL: case LG_E_AGAIN: return 503;
		case LG_E_TIMEOUT: return 504;
		case LG_E_FULL: return 507;
		default: return 500;
	}
}

#endif
