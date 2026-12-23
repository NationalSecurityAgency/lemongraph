/* Runs a fuzz target's entry point over saved inputs, without libFuzzer: every file named, and every file in every directory
 * named. make check-fuzz builds each target with this driver and any C compiler, under ASan and UBSan, and replays its
 * corpus (tests/fuzz/corpus/<target>), so an input that once crashed a target keeps being run. Exits nonzero when a file
 * cannot be read; a target that finds a fault aborts. */
#include <dirent.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>

int LLVMFuzzerTestOneInput(const uint8_t *data, size_t n);

static int run_file(const char *path){
	FILE *f = fopen(path, "rb");
	if(!f){
		perror(path);
		return -1;
	}
	size_t cap = 4096, n = 0;
	uint8_t *buf = malloc(cap);
	size_t got;
	while(buf && (got = fread(buf + n, 1, cap - n, f)) > 0){
		n += got;
		if(n == cap){
			uint8_t *p = realloc(buf, cap *= 2);
			if(!p){
				free(buf);
				buf = NULL;
			}else
				buf = p;
		}
	}
	int bad = !buf || ferror(f);
	fclose(f);
	if(bad){
		fprintf(stderr, "%s: cannot read\n", path);
		free(buf);
		return -1;
	}
	LLVMFuzzerTestOneInput(buf, n);
	free(buf);
	return 0;
}

static int run_path(const char *path, size_t *count){
	struct stat st;
	if(stat(path, &st)){
		perror(path);
		return -1;
	}
	if(!S_ISDIR(st.st_mode)){
		(*count)++;
		return run_file(path);
	}
	DIR *d = opendir(path);
	if(!d){
		perror(path);
		return -1;
	}
	int r = 0;
	struct dirent *e;
	while(!r && (e = readdir(d))){
		if(e->d_name[0] == '.')
			continue;
		char sub[4096];
		if((size_t)snprintf(sub, sizeof sub, "%s/%s", path, e->d_name) >= sizeof sub){
			fprintf(stderr, "%s/%s: path too long\n", path, e->d_name);
			r = -1;
			break;
		}
		r = run_path(sub, count);
	}
	closedir(d);
	return r;
}

int main(int argc, char **argv){
	size_t count = 0;
	for(int i = 1; i < argc; i++)
		if(run_path(argv[i], &count))
			return 1;
	printf("%s: %zu inputs\n", argc > 0 ? argv[0] : "replay", count);
	return 0;
}
