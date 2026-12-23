#ifndef LG_ERROR_INT_H
#define LG_ERROR_INT_H

#include<stdint.h>

#include"lg_ctx.h"
#include"lg_error.h"

// Not installed. Above the storage engine everything speaks lg_err_t; the engine (db.h) and libc speak raw codes (LMDB's,
// errno). The one place a raw code becomes an lg_err_t is the call that produced it, through lg_err_from_raw or lg_err_raise.
struct db_t;
#define LG_GROW_TRIES 8
// The redo step after a txn hit a full map (LG_E_AGAIN): grows db for the next try. *tries counts the grows made so far (start at 0).
// LG_OK means redo; LG_E_FULL at the per-job cap or after LG_GROW_TRIES grows; any other error is what the grow itself failed with.
lg_err_t lg_err_grow(struct db_t *db, int *tries);
lg_err_t lg_err_from_grow(int raw); // the result of db_grow: a map still full is the cap, LG_E_FULL, not a redo

// Record the detail of an error on lg (lg may be NULL: nothing is kept). A later layer that only has a generic description
// uses lg_err_note / lg_err_raise: they leave a specific detail for the same code in place, and replace an earlier
// generic note, so the outermost layer's description is the one a caller sees.
void lg_set_error(lg_t *lg, lg_err_t code, const char *fmt, ...) __attribute__((format(printf, 3, 4)));
void lg_set_error_at(lg_t *lg, lg_err_t code, uint64_t offset, const char *fmt, ...) __attribute__((format(printf, 4, 5)));
int lg_err_has_detail(lg_t *lg, lg_err_t code); // 1 if the last error recorded on lg is code, with a specific message (not just a lg_err_note)
void lg_err_clear(lg_t *lg);                    // forget the last error and its detail
lg_err_t lg_err_note(lg_t *lg, lg_err_t code, const char *what); // record what unless lg has a specific detail for code; returns code
lg_err_t lg_err_logged(lg_t *lg, int raw, const char *what);     // translate a raw code and log the engine's text for the operator; records no detail
lg_err_t lg_err_raise(lg_t *lg, int raw, const char *what);      // lg_err_logged, then lg_err_note(what); returns the translation

#endif
