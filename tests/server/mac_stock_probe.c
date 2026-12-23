/* A stock macOS LMDB opener must reject an active OFD lock-file signature. */
#include <stdio.h>
#include "lmdb.h"

int main(int argc, char **argv){
	if(argc != 2) return 2;
	MDB_env *env = NULL;
	int r = mdb_env_create(&env);
	if(!r) r = mdb_env_open(env, argv[1], MDB_NOSUBDIR | MDB_RDONLY, 0600);
	if(env) mdb_env_close(env);
	if(r == MDB_VERSION_MISMATCH) return 0;
	fprintf(stderr, "stock LMDB accepted an active OFD lockfile (rc=%d: %s)\n", r, mdb_strerror(r));
	return 1;
}
