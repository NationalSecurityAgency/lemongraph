#include <stdlib.h>

#include "jsb.h"
#include "valcmp.h"
#include "value.h"

static lg_err_t convert(lg_t *lg, const void *src, size_t len, size_t cap, uint32_t flags, uint8_t **out, size_t *outlen){
	if(len > (SIZE_MAX - 16) / 8)
		return LG_E_TOO_LARGE;
	uint8_t *buf = lg_mem_alloc(lg, cap);
	if(!buf)
		return LG_E_NOMEM;
	size_t n = jsb(buf, cap, src, len, flags | JSB_EOF, (size_t)-1);
	if(JSB_ERROR == n || !n){
		lg_mem_free(buf);
		return LG_E_BAD_ARG;
	}
	*out = buf;
	*outlen = n;
	return LG_OK;
}

lg_err_t lg_value_encode(lg_t *lg, const void *json, size_t len, uint8_t **out, size_t *outlen){
	return convert(lg, json, len, len * 2 + 16, 0, out, outlen);
}

lg_err_t lg_value_decode(lg_t *lg, const void *bin, size_t len, char **out, size_t *outlen){
	uint8_t *p = NULL;
	// jsb trusts binary input to be complete; a missing document terminator would run it off the end
	if(!len || ((const uint8_t *)bin)[len - 1] != JSB_DOC_END){
		*out = NULL;
		return LG_E_BAD_ARG;
	}
	lg_err_t r = convert(lg, bin, len, len * 6 + 16, JSB_REVERSE, &p, outlen);
	*out = (char *)p;
	if(r)
		return r;
	// jsb copies number and string text through unchecked, so a corrupt value would come out as invalid JSON:
	// numbers get the cheap grammar check, everything else is proven by encoding the output again
	int ok;
	if(JSB_NUM == ((const uint8_t *)bin)[0] && lg_value_is_number(bin, len)){
		ok = 1;
	}else if(JSB_NULL == ((const uint8_t *)bin)[0] || JSB_FALSE == ((const uint8_t *)bin)[0] || JSB_TRUE == ((const uint8_t *)bin)[0]){
		ok = 1;
	}else{
		uint8_t *again;
		size_t n;
		ok = LG_OK == lg_value_encode(lg, p, *outlen, &again, &n);
		if(ok)
			lg_mem_free(again);
	}
	if(!ok){
		lg_mem_free(p);
		*out = NULL;
		return LG_E_BAD_ARG;
	}
	return LG_OK;
}
