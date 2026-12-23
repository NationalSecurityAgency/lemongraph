#include "crypto.h"

void lg_wipe(void *p, size_t n){
	volatile unsigned char *v = p;
	while(n--)
		*v++ = 0;
}

const char *lg_crypto_check(const lg_crypto_t *c){
	if(c->abi != LG_CRYPTO_ABI)
		return "the encryption plugin was built for another interface version";
	if(!c->name || !c->derive || !c->crypt)
		return "the encryption plugin is incomplete";
	if(!c->key_size || c->key_size > LG_CRYPTO_MAX_KEY)
		return "the encryption plugin's key size is not usable";
	return NULL;
}
