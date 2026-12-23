#ifndef LG_ERROR_H
#define LG_ERROR_H

// Library-wide error codes: the one currency every call above the storage engine speaks. A function returns LG_OK or one
// of these; a pointer-returning call returns NULL and says why through lg_graph_txn_error / lg_last_error. The message
// an lg_t keeps (lg_last_error) says more; the operating system's or the storage engine's own code is never exposed.
typedef enum {
	LG_OK = 0,
	// client errors
	LG_E_PARSE,
	LG_E_BAD_ARG,
	LG_E_RESERVED_KEY,
	LG_E_NOT_FOUND,
	LG_E_FORBIDDEN,
	LG_E_EXISTS,
	LG_E_TOO_LARGE,
	LG_E_LIMIT,
	LG_E_DIVERGED, // a job restore whose log does not replay to the ids and counts it claims
	LG_E_SCHEMA,   // an import whose key schema differs from the target job's
	LG_E_CONFLICT, // a precondition failed: a $updateID that no longer matches, or a job that has moved past the expected position
	// contention and resources
	LG_E_BUSY,
	LG_E_TIMEOUT,
	LG_E_AGAIN,    // the job's map is full: abort the txn, lg_graph_grow, and redo the whole request (lg_graph_grow itself reports LG_E_FULL at the per-job cap)
	LG_E_FULL,
	LG_E_NOMEM,
	LG_E_READERS_FULL,
	// integrity
	LG_E_CRYPTO,   // a file's pages do not decrypt (wrong key, or damaged), or the file is encrypted and this context is not set up for it, or the other way round
	LG_E_CORRUPT,
	LG_E_VERSION,
	LG_E_INTERNAL,
	LG_E_IO,
	LG_E__COUNT
} lg_err_t;

// A raw code as an lg_err_t: 0 is LG_OK; errno values (or their negation) and the storage engine's codes are mapped, anything else is LG_E_IO.
lg_err_t lg_err_from_raw(int raw);
const char *lg_err_name(lg_err_t e); // stable upper-case name, e.g. "NOT_FOUND"; "UNKNOWN" if out of range

#endif
