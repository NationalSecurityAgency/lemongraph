/* glue_http_status: every library error maps to a real HTTP status, and the ones clients rely on are pinned. */
#include <stdio.h>
#include <stdlib.h>

#include "status.h"
#include "../core/check.h"


int main(void){
	for(int e = 0; e < LG_E__COUNT; e++){
		int h = glue_http_status((lg_err_t)e);
		CHECK(h >= 200 && h <= 599);
	}
	CHECK(glue_http_status(LG_OK) == 200);
	CHECK(glue_http_status(LG_E_BAD_ARG) == 400);
	CHECK(glue_http_status(LG_E_FORBIDDEN) == 404);
	CHECK(glue_http_status(LG_E_SCHEMA) == 422);
	CHECK(glue_http_status(LG_E_FULL) == 507);
	CHECK(glue_http_status(LG_E_AGAIN) == 503);  /* the server redoes a request after growing; one that surfaces is retryable */
	CHECK(glue_http_status(LG_E_CORRUPT) >= 500);
	CHECK(glue_http_status(LG_E_CRYPTO) == 500);
	puts("ok");
	return 0;
}
