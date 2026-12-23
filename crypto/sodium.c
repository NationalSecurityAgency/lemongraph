/* lg cipher plugin on libsodium: XChaCha20-Poly1305, keys from keyed BLAKE2b (extract, then expand, like HKDF).
 *
 * Options (--crypto-options, comma separated):
 *   label=TEXT   mixed into every key, so two deployments sharing a secret get unrelated keys
 *
 * The 24-byte nonce is the page number and transaction id (16 bytes) padded with zeros. The secret is key material, not a
 * password: use random bytes (for example 32 from /dev/urandom). Built as a shared object (make crypto-plugins) or linked
 * into lgd (make ENCRYPT=sodium), where the entry point is renamed. */
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include <sodium.h>

#include "crypto.h"

#define KEY_SIZE crypto_aead_xchacha20poly1305_ietf_KEYBYTES
#define PREFIX "lg/crypto/v1"

typedef struct {
	lg_crypto_t base;
	char label[128];
} sod_t;

static int sod_derive(const lg_crypto_t *self, const void *secret, size_t secret_len, const unsigned char salt[LG_CRYPTO_SALT], void *key){
	const sod_t *o = (const sod_t *)self;
	unsigned char prk[crypto_generichash_BYTES_MAX];
	char info[sizeof PREFIX + sizeof o->label + 1];
	int n = snprintf(info, sizeof info, PREFIX "/%s", o->label);
	if(n < 0 || (size_t)n >= sizeof info)
		return -1;
	// extract then expand, as HKDF does with HMAC: the salt keys a hash of the secret, that keys a hash of the info
	int rc = crypto_generichash(prk, sizeof prk, secret, secret_len, salt, LG_CRYPTO_SALT);
	if(!rc)
		rc = crypto_generichash(key, KEY_SIZE, (unsigned char *)info, (size_t)n, prk, sizeof prk);
	sodium_memzero(prk, sizeof prk);
	return rc ? -1 : 0;
}

static int sod_crypt(const lg_crypto_t *self, const void *key, const unsigned char nonce[LG_CRYPTO_NONCE], const void *in,
                     void *out, size_t n, void *tag, int encrypt){
	(void)self;
	unsigned char npub[crypto_aead_xchacha20poly1305_ietf_NPUBBYTES] = { 0 };
	memcpy(npub, nonce, LG_CRYPTO_NONCE);
	if(encrypt)
		return crypto_aead_xchacha20poly1305_ietf_encrypt_detached(out, tag, NULL, in, n, NULL, 0, NULL, npub, key);
	return crypto_aead_xchacha20poly1305_ietf_decrypt_detached(out, NULL, in, n, tag, NULL, 0, npub, key);
}

const lg_crypto_t *lg_crypto_open(const char *options, char *err, size_t errn){
	char buf[512], *save = NULL;
	const char *label = "";
	if(snprintf(buf, sizeof buf, "%s", options) >= (int)sizeof buf){
		snprintf(err, errn, "sodium: options too long");
		return NULL;
	}
	for(char *tok = strtok_r(buf, ",", &save); tok; tok = strtok_r(NULL, ",", &save)){
		if(!strncmp(tok, "label=", 6))
			label = tok + 6;
		else{
			snprintf(err, errn, "sodium: unknown option '%s' (label=TEXT)", tok);
			return NULL;
		}
	}
	if(sodium_init() < 0){
		snprintf(err, errn, "sodium: libsodium did not start");
		return NULL;
	}
	sod_t *o = calloc(1, sizeof *o);
	if(!o || strlen(label) >= sizeof o->label){
		snprintf(err, errn, o ? "sodium: label too long" : "sodium: out of memory");
		free(o);
		return NULL;
	}
	snprintf(o->label, sizeof o->label, "%s", label);
	o->base = (lg_crypto_t){ LG_CRYPTO_ABI, "sodium:xchacha20-poly1305", KEY_SIZE, sod_derive, sod_crypt };
	return &o->base;
}
