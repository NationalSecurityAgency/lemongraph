#include <dlfcn.h>
#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

#include "crypto.h"
#include "cipher.h"

#ifdef LGD_CRYPTO_BUILTIN
const lg_crypto_t *lg_crypto_builtin_open(const char *options, char *err, size_t errn);
#endif

int lgd_crypto_has_builtin(void){
#ifdef LGD_CRYPTO_BUILTIN
	return 1;
#else
	return 0;
#endif
}

int lgd_crypto_load(const char *module, const char *options, const lg_crypto_t **out, char *err, size_t errn){
	lg_crypto_open_fn open_fn = NULL;
	if(!strcmp(module, "builtin")){
#ifdef LGD_CRYPTO_BUILTIN
		open_fn = lg_crypto_builtin_open;
#else
		snprintf(err, errn, "this build has no linked-in cipher (it was made with ENCRYPT=none); give the path of a plugin instead");
		return -1;
#endif
	}else{
		char path[4096];
		snprintf(path, sizeof path, "%s%s", strchr(module, '/') ? "" : "./", module); // a bare name is a file here, not a library search
		void *h = dlopen(path, RTLD_NOW | RTLD_LOCAL);
		if(!h){
			snprintf(err, errn, "cannot load %s: %s", module, dlerror());
			return -1;
		}
		*(void **)&open_fn = dlsym(h, LG_CRYPTO_SYMBOL);
		if(!open_fn){
			snprintf(err, errn, "%s is not a lg cipher plugin (no %s)", module, LG_CRYPTO_SYMBOL);
			return -1;
		}
	}
	err[0] = 0;
	const lg_crypto_t *c = open_fn(options ? options : "", err, errn);
	if(!c){
		if(!err[0])
			snprintf(err, errn, "%s: the cipher did not start", module);
		return -1;
	}
	const char *bad = lg_crypto_check(c);
	if(bad){
		snprintf(err, errn, "%s: %s", module, bad);
		return -1;
	}
	*out = c;
	return 0;
}

int lgd_secret_read(const char *path, int fd, unsigned char **out, size_t *len, char *err, size_t errn){
	const char *what = path ? path : "the key descriptor";
	int own = 0;
	if(path){
		struct stat st;
		if((fd = open(path, O_RDONLY | O_CLOEXEC)) < 0){
			snprintf(err, errn, "cannot open %s: %s", path, strerror(errno));
			return -1;
		}
		own = 1;
		if(!fstat(fd, &st) && S_ISREG(st.st_mode) && (st.st_mode & 077))
			fprintf(stderr, "lgd: warning: %s can be read by others (mode %04o); the key should be private to the lgd user\n", path, (unsigned)(st.st_mode & 07777));
	}
	unsigned char *buf = malloc(LGD_SECRET_MAX + 1);
	size_t n = 0;
	int rc = -1;
	if(!buf){
		snprintf(err, errn, "out of memory");
		goto done;
	}
	for(;;){
		ssize_t r = read(fd, buf + n, LGD_SECRET_MAX + 1 - n);
		if(r < 0 && errno == EINTR)
			continue;
		if(r < 0){
			snprintf(err, errn, "cannot read %s: %s", what, strerror(errno));
			goto done;
		}
		if(r == 0)
			break;
		n += (size_t)r;
		if(n > LGD_SECRET_MAX){
			snprintf(err, errn, "%s holds more than %d bytes", what, LGD_SECRET_MAX);
			goto done;
		}
	}
	if(n && buf[n - 1] == '\n')
		n--;
	if(n < LG_CRYPTO_MIN_SECRET){
		snprintf(err, errn, "%s holds %zu bytes; the secret must be at least %d (for example 32 random bytes)", what, n, LG_CRYPTO_MIN_SECRET);
		goto done;
	}
	*out = buf;
	*len = n;
	buf = NULL;
	rc = 0;
done:
	if(buf){
		lg_wipe(buf, LGD_SECRET_MAX + 1);
		free(buf);
	}
	if(own || rc == 0)
		close(fd);
	return rc;
}
