/* lg cipher plugin on OpenSSL (libcrypto, 3.0 or later): AES-256-GCM or ChaCha20-Poly1305, keys from HKDF-SHA256.
 *
 * Options (--crypto-options, comma separated):
 *   cipher=aes-256-gcm | chacha20-poly1305   the page cipher (default aes-256-gcm; AES uses the CPU's AES instructions)
 *   label=TEXT                               mixed into every key, so two deployments sharing a secret get unrelated keys
 *
 * The 12-byte IV is the page number (it must fit 32 bits: files up to 16 TB) and the 8-byte transaction id; the host
 * guarantees a key never sees the same pair twice except in the one case docs/OPERATIONS.md describes. Built as a shared
 * object (make crypto-plugins) or linked into lgd (make ENCRYPT=openssl), where the entry point is renamed. */
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include <openssl/core_names.h>
#include <openssl/evp.h>
#include <openssl/kdf.h>
#include <openssl/params.h>

#include "crypto.h"

#define KEY_SIZE 32
#define IV_SIZE 12
#define PREFIX "lg/crypto/v1"

typedef struct {
	lg_crypto_t base;
	const EVP_CIPHER *cipher;
	char name[48];
	char label[128];
} ossl_t;

static int ossl_derive(const lg_crypto_t *self, const void *secret, size_t secret_len, const unsigned char salt[LG_CRYPTO_SALT], void *key){
	const ossl_t *o = (const ossl_t *)self;
	char info[sizeof PREFIX + sizeof o->label + 1];
	int n = snprintf(info, sizeof info, PREFIX "/%s", o->label);
	if(n < 0 || (size_t)n >= sizeof info)
		return -1;
	int rc = -1;
	EVP_KDF *kdf = EVP_KDF_fetch(NULL, "HKDF", NULL);
	EVP_KDF_CTX *kc = kdf ? EVP_KDF_CTX_new(kdf) : NULL;
	if(kc){
		OSSL_PARAM p[] = {
			OSSL_PARAM_construct_utf8_string(OSSL_KDF_PARAM_DIGEST, "SHA256", 0),
			OSSL_PARAM_construct_octet_string(OSSL_KDF_PARAM_SALT, (void *)salt, LG_CRYPTO_SALT),
			OSSL_PARAM_construct_octet_string(OSSL_KDF_PARAM_KEY, (void *)secret, secret_len),
			OSSL_PARAM_construct_octet_string(OSSL_KDF_PARAM_INFO, info, (size_t)n),
			OSSL_PARAM_construct_end(),
		};
		rc = EVP_KDF_derive(kc, key, KEY_SIZE, p) == 1 ? 0 : -1;
	}
	EVP_KDF_CTX_free(kc);
	EVP_KDF_free(kdf);
	return rc;
}

static int ossl_crypt(const lg_crypto_t *self, const void *key, const unsigned char nonce[LG_CRYPTO_NONCE], const void *in,
                      void *out, size_t n, void *tag, int encrypt){
	const ossl_t *o = (const ossl_t *)self;
	unsigned char iv[IV_SIZE];
	for(int i = 4; i < 8; i++)
		if(nonce[i])
			return -1; // page number past 32 bits
	memcpy(iv, nonce, 4);
	memcpy(iv + 4, nonce + 8, 8);
	EVP_CIPHER_CTX *c = EVP_CIPHER_CTX_new();
	int rc = -1, len = 0;
	if(!c || !EVP_CipherInit_ex(c, o->cipher, NULL, key, iv, encrypt ? 1 : 0))
		goto done;
	if(!encrypt && !EVP_CIPHER_CTX_ctrl(c, EVP_CTRL_AEAD_SET_TAG, LG_CRYPTO_TAG, tag))
		goto done;
	if(n && !EVP_CipherUpdate(c, out, &len, in, (int)n))
		goto done;
	if(!EVP_CipherFinal_ex(c, (unsigned char *)out + len, &len))
		goto done; // when decrypting, this is where a wrong tag shows
	if(encrypt && !EVP_CIPHER_CTX_ctrl(c, EVP_CTRL_AEAD_GET_TAG, LG_CRYPTO_TAG, tag))
		goto done;
	rc = 0;
done:
	EVP_CIPHER_CTX_free(c);
	return rc;
}

const lg_crypto_t *lg_crypto_open(const char *options, char *err, size_t errn){
	char buf[512], *save = NULL;
	const char *cipher = "aes-256-gcm", *label = "";
	if(snprintf(buf, sizeof buf, "%s", options) >= (int)sizeof buf){
		snprintf(err, errn, "openssl: options too long");
		return NULL;
	}
	for(char *tok = strtok_r(buf, ",", &save); tok; tok = strtok_r(NULL, ",", &save)){
		if(!strncmp(tok, "cipher=", 7))
			cipher = tok + 7;
		else if(!strncmp(tok, "label=", 6))
			label = tok + 6;
		else{
			snprintf(err, errn, "openssl: unknown option '%s' (cipher=aes-256-gcm|chacha20-poly1305, label=TEXT)", tok);
			return NULL;
		}
	}
	ossl_t *o = calloc(1, sizeof *o);
	if(!o){
		snprintf(err, errn, "openssl: out of memory");
		return NULL;
	}
	if(!strcmp(cipher, "aes-256-gcm"))
		o->cipher = EVP_aes_256_gcm();
	else if(!strcmp(cipher, "chacha20-poly1305"))
		o->cipher = EVP_chacha20_poly1305();
	else{
		snprintf(err, errn, "openssl: unknown cipher '%s' (aes-256-gcm or chacha20-poly1305)", cipher);
		free(o);
		return NULL;
	}
	if(strlen(label) >= sizeof o->label){
		snprintf(err, errn, "openssl: label too long");
		free(o);
		return NULL;
	}
	snprintf(o->label, sizeof o->label, "%s", label);
	snprintf(o->name, sizeof o->name, "openssl:%s", cipher);
	o->base = (lg_crypto_t){ LG_CRYPTO_ABI, o->name, KEY_SIZE, ossl_derive, ossl_crypt };
	return &o->base;
}
