#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <string.h>
#include <sys/file.h>
#include <sys/stat.h>
#include <unistd.h>

#include "db_ns.h"
#include "lg_error_int.h"
#include "osal.h"

#define LOCK_SUFFIX "-lock"
#define PATH_CAP DB_NS_PATH_MAX

lg_err_t db_ns_path(lg_t *lg, const char *name, char *out, size_t cap){
	const char *dir = lg_get_dir(lg);
	if(!dir)
		return LG_E_BAD_ARG;
	const int n = snprintf(out, cap, "%s/%s", dir, name);
	return n < 0 || (size_t)n >= cap ? LG_E_TOO_LARGE : LG_OK;
}

// the path of name's companion
static lg_err_t lock_path(lg_t *lg, const char *name, char *out, size_t cap){
	char file[PATH_CAP];
	lg_err_t r = db_ns_path(lg, name, file, sizeof file);
	if(r)
		return r;
	return snprintf(out, cap, "%s%s", file, LOCK_SUFFIX) >= (int)cap ? LG_E_TOO_LARGE : LG_OK;
}

int db_ns_exists(lg_t *lg, const char *name){
	char path[PATH_CAP];
	struct stat st;
	return !db_ns_path(lg, name, path, sizeof path) && !lstat(path, &st);
}

lg_err_t db_ns_ident(lg_t *lg, const char *name, uint64_t *a, uint64_t *b){
	char path[PATH_CAP];
	struct stat st;
	lg_err_t r = db_ns_path(lg, name, path, sizeof path);
	if(r)
		return r;
	if(stat(path, &st))
		return lg_err_logged(lg, errno, "stat database");
	*a = (uint64_t)st.st_dev;
	*b = (uint64_t)st.st_ino;
	return LG_OK;
}

lg_err_t db_ns_link(lg_t *lg, const char *from, const char *to){
	char a[PATH_CAP], b[PATH_CAP];
	lg_err_t r = db_ns_path(lg, from, a, sizeof a);
	if(!r)
		r = db_ns_path(lg, to, b, sizeof b);
	if(r)
		return r;
	return link(a, b) ? lg_err_logged(lg, errno, "link database") : LG_OK;
}

// Taking a name away from a database (a rename or an unlink) waits for the opens in progress on it: db_be_open holds a shared
// flock on the file it opened from the name until LMDB, which opens by name again, has opened the same file and its
// companion, and this takes an exclusive one first. The name is checked once the lock is held, because a file that lost
// its name while we waited is not the one to act on; the file now under the name is taken instead, a few times at most
// (each retry means another process deleted and published in between), then EBUSY. Returns the descriptor that holds
// the lock (closing it lets go), or -1 with errno, ENOENT when nothing has the name.
#define HOLD_TRIES 8
static int hold_name(const char *path){
	for(int i = 0; i < HOLD_TRIES; i++){
		int fd = open(path, O_RDONLY | O_CLOEXEC);
		if(fd < 0)
			return -1;
		int r;
		while((r = flock(fd, LOCK_EX)) && EINTR == errno)
			;
		struct stat held, named;
		if(!r && !(r = fstat(fd, &held)) && !(r = stat(path, &named)) && held.st_ino == named.st_ino && held.st_dev == named.st_dev)
			return fd;
		const int e = errno;
		close(fd);
		if(r){
			errno = e;
			return -1;
		}
	}
	errno = EBUSY;
	return -1;
}

lg_err_t db_ns_rename(lg_t *lg, const char *from, const char *to){
	char a[PATH_CAP], b[PATH_CAP];
	lg_err_t r = db_ns_path(lg, from, a, sizeof a);
	if(!r)
		r = db_ns_path(lg, to, b, sizeof b);
	if(r)
		return r;
	int held = hold_name(a);
	if(held < 0)
		return lg_err_logged(lg, errno, "rename database");
	if(rename(a, b)){
		const int e = errno;
		close(held);
		return lg_err_logged(lg, e, "rename database");
	}
	if(!lock_path(lg, from, a, sizeof a) && !lock_path(lg, to, b, sizeof b))
		rename(a, b);
	close(held);
	return LG_OK;
}

lg_err_t db_ns_unlink(lg_t *lg, const char *name){
	char path[PATH_CAP];
	lg_err_t r = db_ns_path(lg, name, path, sizeof path);
	return r ? r : unlink(path) ? lg_err_from_raw(errno) : LG_OK;
}

void db_ns_remove(lg_t *lg, const char *name){
	char path[PATH_CAP], lock[PATH_CAP];
	if(db_ns_path(lg, name, path, sizeof path))
		return;
	int held = hold_name(path);
	if(held < 0)
		return; // and the companion stays: with no database it may already be a new one's (a sweep takes leftovers)
	unlink(path);
	if(!lock_path(lg, name, lock, sizeof lock))
		unlink(lock);
	close(held);
}

lg_err_t db_ns_sync(lg_t *lg, const char *name){
	char path[PATH_CAP];
	lg_err_t r = db_ns_path(lg, name, path, sizeof path);
	if(r)
		return r;
	int fd = open(path, O_RDONLY);
	if(fd < 0)
		return lg_err_logged(lg, errno, "open database for sync");
	int bad = OSAL_FDATASYNC(fd);
	r = bad ? lg_err_logged(lg, errno, "sync database") : LG_OK;
	close(fd);
	return r;
}

lg_err_t db_ns_mtime(lg_t *lg, const char *name, int64_t *sec){
	char path[PATH_CAP];
	struct stat st;
	if(db_ns_path(lg, name, path, sizeof path) || lstat(path, &st) || !S_ISREG(st.st_mode))
		return LG_E_NOT_FOUND;
	*sec = (int64_t)st.st_mtime;
	return LG_OK;
}

lg_err_t db_ns_list(lg_t *lg, db_ns_fn fn, void *ud){
	const char *dir = lg_get_dir(lg);
	if(!dir)
		return LG_E_BAD_ARG;
	DIR *d = opendir(dir);
	if(!d)
		return lg_err_logged(lg, errno, "open job directory");
	lg_err_t r = LG_OK;
	struct dirent *e;
	while(!r && (e = readdir(d)))
		r = fn(e->d_name, ud);
	closedir(d);
	return r;
}

lg_err_t db_ns_lock(lg_t *lg, const char *name, int *handle){
	char path[PATH_CAP];
	lg_err_t r = db_ns_path(lg, name, path, sizeof path);
	if(r)
		return r;
	int fd = open(path, O_RDWR | O_CREAT | O_CLOEXEC, 0660);
	if(fd < 0)
		return lg_err_logged(lg, errno, "open lock file");
	if(flock(fd, LOCK_EX | LOCK_NB)){
		const int e = errno;
		close(fd);
		return EWOULDBLOCK == e ? LG_E_BUSY : lg_err_logged(lg, e, "lock file");
	}
	*handle = fd;
	return LG_OK;
}

void db_ns_unlock(int handle){
	if(handle >= 0)
		close(handle);
}
