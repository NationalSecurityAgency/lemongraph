#ifndef LG_REGEX_H
#define LG_REGEX_H

#include <stddef.h>
#include <stdint.h>

#include "lg_error.h"

/*
 * Small linear-time (Pike VM) regular expression matcher. It answers one question: does the pattern match anywhere in
 * the subject ("search", like Python's re.search used as a boolean). No captures, no backtracking, so work is bounded by
 * (subject length + 1) * (program size) steps; the caller's step budget bounds it further.
 *
 * Dialect (a subset of Python re, str patterns), over UTF-8 text decoded to code points:
 *   literals, escapes \n \t \r \f \v \a \0[oo] \xHH \uHHHH \UHHHHHHHH, \<punctuation>
 *   .   any code point except \n (any code point with flag s)
 *   [..] [^..] ranges, and \d \w \s \D \W \S inside; \b is backspace inside a class
 *   \d \D \w \W \s \S   ASCII only: [0-9], [A-Za-z0-9_], [ \t\n\r\f\v]
 *   ^ $ \A \Z \b \B     as Python: $ also matches before a final \n; with flag m ^ and $ match at every line
 *   | ( ) (?: )         groups never capture
 *   * + ? {n} {n,} {,m} {n,m}   and lazy forms (the trailing ? is accepted and ignored: laziness cannot change a boolean)
 *   flags i m s x       i folds ASCII letters only; x ignores whitespace and # comments outside classes
 * Rejected at compile time: backreferences (\1), lookaround and every other (?...) group, named groups, inline flags,
 * possessive quantifiers, \N{..}, unknown escapes of ASCII letters, a repeat applied to an assertion or to a repeat.
 * Divergences from Python: classes and \b are ASCII-only, case folding is ASCII-only, and the Unicode forms above are
 * not supported. Patterns and subjects must be valid UTF-8; an invalid subject is an error (LG_E_BAD_ARG), never replaced.
 */
/* length of the UTF-8 sequence at s[i] (n bytes in all) and its code point in *cp, or 0 if it is invalid (overlong, surrogate,
 * beyond U+10FFFF, truncated) */
size_t lg_utf8_dec(const uint8_t *s, size_t n, size_t i, uint32_t *cp);

/* 1 when s (n bytes) is a short name lg keeps (a user, role, actor, reason, adapter instance): 1 to max bytes of UTF-8
 * without control characters */
int lg_text_valid(const char *s, size_t n, size_t max);

typedef struct lg_re lg_re_t;

enum { LG_RE_I = 1, LG_RE_M = 2, LG_RE_S = 4, LG_RE_X = 8 };

typedef struct {
	size_t max_pattern; // pattern bytes
	size_t max_prog;    // instructions after {n,m} expansion
	size_t max_depth;   // group nesting
	size_t max_repeat;  // largest n or m in {n,m}
} lg_re_limits_t;

#define LG_RE_MAX_PATTERN 1024
#define LG_RE_MAX_PROG    2048
#define LG_RE_MAX_DEPTH   32
#define LG_RE_MAX_REPEAT  1000

/* why a compile failed (the *kind out-parameter of lg_re_compile; 0 for out of memory) */
enum {
	LG_RE_SYNTAX = -1,
	LG_RE_UNSUPPORTED = -2,
	LG_RE_TOO_LONG = -3,
	LG_RE_TOO_BIG = -4,
	LG_RE_TOO_DEEP = -5,
	LG_RE_TOO_MANY = -6
};

/* Returns LG_OK, LG_E_PARSE (LG_RE_SYNTAX, LG_RE_UNSUPPORTED), LG_E_LIMIT (LG_RE_TOO_*) or LG_E_NOMEM. *errpos is the byte offset
 * in the pattern the error refers to and *kind the LG_RE_* reason; both are optional (NULL) and only set on failure. */
lg_err_t lg_re_compile(const void *pat, size_t n, unsigned flags, const lg_re_limits_t *lim, lg_re_t **out, size_t *errpos, int *kind);
void lg_re_free(lg_re_t *re);
size_t lg_re_size(const lg_re_t *re); /* compiled program length in instructions */

/* Searches buf[0..n). Every step adds one to *used; if max != 0 and *used would exceed max the search stops with
 * LG_E_LIMIT. Returns LG_OK (*found set), LG_E_NOMEM, LG_E_BAD_ARG (invalid UTF-8 subject), or LG_E_LIMIT. used may be NULL. */
lg_err_t lg_re_search(const lg_re_t *re, const void *buf, size_t n, uint64_t *used, uint64_t max, int *found);

#endif
