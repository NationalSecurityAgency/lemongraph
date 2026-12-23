#define _GNU_SOURCE
#include<errno.h>
#include<fcntl.h>
#include<unistd.h>
#if defined(__linux__)
#include<sys/random.h>
#endif

#define XXH_INLINE_ALL
#include"xxhash.h"

#include"hash.h"
#include"lg_error_int.h"

uint64_t lg_hash64(const void *data, size_t len, uint64_t seed){
	return XXH3_64bits_withSeed(data, len, seed);
}

lg_err_t lg_random(void *buf, size_t len){
	unsigned char *p = buf;
#if defined(__linux__)
	while(len){
		ssize_t r = getrandom(p, len, 0);
		if(r < 0){
			if(EINTR == errno)
				continue;
			break; // ENOSYS on old kernels: fall back to /dev/urandom
		}
		p += r;
		len -= (size_t)r;
	}
	if(!len)
		return LG_OK;
#endif
	int fd = open("/dev/urandom", O_RDONLY | O_CLOEXEC);
	if(fd < 0)
		return lg_err_from_raw(errno);
	while(len){
		ssize_t r = read(fd, p, len);
		if(r < 0 && EINTR == errno)
			continue;
		if(r <= 0){
			lg_err_t e = r < 0 ? lg_err_from_raw(errno) : LG_E_IO;
			close(fd);
			return e;
		}
		p += r;
		len -= (size_t)r;
	}
	close(fd);
	return LG_OK;
}
