/* Scratch directories for tests: t_tmpdir makes one from a mkdtemp template, t_rmtree removes it without a shell, t_count_files
 * counts what is in one. */
#ifndef LG_TEST_TMPHELP_H
#define LG_TEST_TMPHELP_H

#include <dirent.h>
#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

/* a fresh directory from a mkdtemp template (the "XXXXXX" suffix is filled in); a failure ends the test */
static inline void t_tmpdir(char *tmpl){
	if(!mkdtemp(tmpl)){
		fprintf(stderr, "mkdtemp(%s): %s\n", tmpl, strerror(errno));
		exit(1);
	}
}

static inline int t_rm_all(const char *path){
	struct stat sb;
	if(lstat(path, &sb))
		return errno == ENOENT ? 0 : -1;
	if(!S_ISDIR(sb.st_mode))
		return unlink(path);
	DIR *d = opendir(path);
	if(!d)
		return -1;
	int r = 0;
	struct dirent *e;
	while(!r && (e = readdir(d))){
		if(!strcmp(e->d_name, ".") || !strcmp(e->d_name, ".."))
			continue;
		char sub[4096];
		if(snprintf(sub, sizeof sub, "%s/%s", path, e->d_name) >= (int)sizeof sub)
			r = -1;
		else
			r = t_rm_all(sub);
	}
	closedir(d);
	return r ? r : rmdir(path);
}

/* removes the directory and everything under it (no shell); a missing directory is fine */
static inline void t_rmtree(const char *dir){
	if(t_rm_all(dir)){
		fprintf(stderr, "rmtree(%s): %s\n", dir, strerror(errno));
		exit(1);
	}
}

/* the entries of a directory, hidden ones too, apart from "." and ".."; a directory that cannot be opened ends the test */
static inline int t_count_files(const char *dir){
	int n = 0;
	DIR *d = opendir(dir);
	struct dirent *e;
	if(!d){
		fprintf(stderr, "opendir(%s): %s\n", dir, strerror(errno));
		exit(1);
	}
	while((e = readdir(d)))
		if(strcmp(e->d_name, ".") && strcmp(e->d_name, ".."))
			n++;
	closedir(d);
	return n;
}

#endif
