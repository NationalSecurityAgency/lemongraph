#ifndef LGD_CIPHER_H
#define LGD_CIPHER_H
/* The two inputs of job file encryption that lgd takes from outside: the cipher (a plugin, or one linked in) and the secret. */
#include <stddef.h>

#include "crypto.h"

/* Whether a cipher is linked in (make ENCRYPT=, monocypher unless changed), which --key-file then uses without --crypto-module */
int lgd_crypto_has_builtin(void);

/* "builtin" (the cipher linked in by `make ENCRYPT=...`) or the path of a plugin shared object; options is the text
 * handed to the plugin ("" for none). 0 with the validated cipher in *out, or -1 with a message in err. */
int lgd_crypto_load(const char *module, const char *options, const lg_crypto_t **out, char *err, size_t errn);

/* The secret from a file (path) or a descriptor (fd, when path is NULL; closed after reading): the bytes as they are, less
 * one trailing newline, at least LG_CRYPTO_MIN_SECRET and at most LGD_SECRET_MAX of them. 0 with a malloc'd copy in
 * *out, or -1 with a message in err. */
#define LGD_SECRET_MAX 4096
int lgd_secret_read(const char *path, int fd, unsigned char **out, size_t *len, char *err, size_t errn);

#endif
