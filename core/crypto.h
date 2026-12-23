#ifndef LG_CRYPTO_H
#define LG_CRYPTO_H
/*
 * Encryption of job files at rest. LMDB encrypts every page it writes through a callback; the cipher itself is a plugin
 * (the crypto/ directory: OpenSSL, libsodium, monocypher), loaded by lgd from a shared object (--crypto-module) or linked into it.
 * lg_set_crypto turns it on for a context; every file that context opens or creates is then encrypted.
 *
 * The host derives a separate key for every file from one secret and the file's salt (32 random bytes kept in the file, see
 * db_lmdb.c), so no two files share a key: LMDB builds a page's nonce from its number and transaction id, and those repeat from file to file.
 * What is not encrypted: the two meta pages and each page's header (page number, transaction id, flags), which LMDB needs
 * to find its way, and the file's length. What is checked: every page carries a tag over its contents and its nonce.
 */
#include <stddef.h>

#include "lg.h"
#include "lg_ctx.h"

#define LG_CRYPTO_ABI 1
#define LG_CRYPTO_MAX_KEY 64   // the largest key_size
#define LG_CRYPTO_NONCE 16     // a page's number then its transaction id: the plugin makes its own nonce from them
#define LG_CRYPTO_TAG 16       // bytes of authentication tag stored with every page; fixed, as it moves the longest key
#define LG_CRYPTO_MIN_SECRET 16
#define LG_CRYPTO_SALT 32      // bytes of random salt kept in every file

typedef struct lg_crypto lg_crypto_t;
struct lg_crypto {
	unsigned abi;      // LG_CRYPTO_ABI
	const char *name;  // for logs, e.g. "openssl:aes-256-gcm"
	unsigned key_size; // bytes, at most LG_CRYPTO_MAX_KEY
	// The key for one file (key_size bytes) from the secret and the file's random salt, as a standard extract-then-expand
	// KDF does (HKDF: salt, secret, then the plugin's own fixed info string): the same inputs always give the same key,
	// and different salts unrelated keys. 0, or non-zero on failure.
	int (*derive)(const lg_crypto_t *self, const void *secret, size_t secret_len, const unsigned char salt[LG_CRYPTO_SALT],
	              void *key);
	// Encrypts n bytes of in into out (distinct buffers) and writes LG_CRYPTO_TAG bytes at tag, or checks the tag and
	// decrypts. The nonce is authenticated too, so a page cannot be moved to another place in the file. 0, or non-zero on
	// failure (when decrypting: the data, the nonce or the key is wrong).
	int (*crypt)(const lg_crypto_t *self, const void *key, const unsigned char nonce[LG_CRYPTO_NONCE], const void *in,
	             void *out, size_t n, void *tag, int encrypt);
};

// What a plugin exports as LG_CRYPTO_SYMBOL: parses options (the --crypto-options text, "" when none) and returns the
// cipher, or NULL with a message in err. The result lives as long as the process.
#define LG_CRYPTO_SYMBOL "lg_crypto_open"
typedef const lg_crypto_t *(*lg_crypto_open_fn)(const char *options, char *err, size_t errn);

// NULL if c is usable, else a message for the first problem
const char *lg_crypto_check(const lg_crypto_t *c);

// Encrypt every file this context opens or creates, from now on: set it before first use. The secret is copied (and wiped
// again by lg_free) and must be at least LG_CRYPTO_MIN_SECRET bytes; LG_E_BAD_ARG for a shorter one or an unusable cipher.
// c NULL turns encryption off.
lg_err_t lg_set_crypto(lg_t *lg, const lg_crypto_t *c, const void *secret, size_t secret_len);

/* Whether the directory's files match this context's encryption setting (lg_set_crypto), found out before anything is
 * created or served: the index file if there is one, else the first job. LG_E_CRYPTO when they do not (plain files and a
 * cipher set, encrypted files and none, or the wrong key); any other error is a problem for later, not a mismatch. An
 * empty directory is LG_OK. */
lg_err_t lg_crypto_probe(lg_t *lg, const lg_graph_opts_t *opts);

// Overwrite memory in a way the compiler may not drop; for secrets
void lg_wipe(void *p, size_t n);

#endif
