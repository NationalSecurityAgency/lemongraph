/* lg cipher plugin on Monocypher: XChaCha20-Poly1305, keys from keyed BLAKE2b (extract, then expand, like HKDF). No system library is needed: Monocypher is
 * vendored (third_party/monocypher) and compiled into the plugin.
 *
 * Options (--crypto-options, comma separated):
 *   label=TEXT   mixed into every key, so two deployments sharing a secret get unrelated keys
 *
 * Keys, nonces and tags are made exactly as in crypto/sodium.c, so the two plugins read each other's files. Built as a
 * shared object (make build/cipher/monocypher.so, which the tests use) or linked into lgd, as it is by default (make
 * ENCRYPT=monocypher), where the entry point is renamed. */
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "monocypher.h"

#include "crypto.h"

#define KEY_SIZE 32
#define NONCE_SIZE 24
#define PREFIX "lg/crypto/v1"

typedef struct {
	lg_crypto_t base;
	char label[128];
} mono_t;

static int mono_derive(const lg_crypto_t *self, const void *secret, size_t secret_len, const unsigned char salt[LG_CRYPTO_SALT], void *key){
	const mono_t *o = (const mono_t *)self;
	uint8_t prk[64];
	char info[sizeof PREFIX + sizeof o->label + 1];
	int n = snprintf(info, sizeof info, PREFIX "/%s", o->label);
	if(n < 0 || (size_t)n >= sizeof info)
		return -1;
	crypto_blake2b_keyed(prk, sizeof prk, salt, LG_CRYPTO_SALT, secret, secret_len);
	crypto_blake2b_keyed(key, KEY_SIZE, prk, sizeof prk, (const uint8_t *)info, (size_t)n);
	crypto_wipe(prk, sizeof prk);
	return 0;
}

static int mono_crypt(const lg_crypto_t *self, const void *key, const unsigned char nonce[LG_CRYPTO_NONCE], const void *in,
                      void *out, size_t n, void *tag, int encrypt){
	(void)self;
	uint8_t npub[NONCE_SIZE] = { 0 };
	memcpy(npub, nonce, LG_CRYPTO_NONCE);
	if(encrypt){
		crypto_aead_lock(out, tag, key, npub, NULL, 0, in, n);
		return 0;
	}
	return crypto_aead_unlock(out, tag, key, npub, NULL, 0, in, n) ? -1 : 0;
}

const lg_crypto_t *lg_crypto_open(const char *options, char *err, size_t errn){
	char buf[512], *save = NULL;
	const char *label = "";
	if(snprintf(buf, sizeof buf, "%s", options) >= (int)sizeof buf){
		snprintf(err, errn, "monocypher: options too long");
		return NULL;
	}
	for(char *tok = strtok_r(buf, ",", &save); tok; tok = strtok_r(NULL, ",", &save)){
		if(!strncmp(tok, "label=", 6))
			label = tok + 6;
		else{
			snprintf(err, errn, "monocypher: unknown option '%s' (label=TEXT)", tok);
			return NULL;
		}
	}
	mono_t *o = calloc(1, sizeof *o);
	if(!o || strlen(label) >= sizeof o->label){
		snprintf(err, errn, o ? "monocypher: label too long" : "monocypher: out of memory");
		free(o);
		return NULL;
	}
	snprintf(o->label, sizeof o->label, "%s", label);
	o->base = (lg_crypto_t){ LG_CRYPTO_ABI, "monocypher:xchacha20-poly1305", KEY_SIZE, mono_derive, mono_crypt };
	return &o->base;
}
