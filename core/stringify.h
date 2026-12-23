#ifndef LG_STRINGIFY_H
#define LG_STRINGIFY_H

/* LG_STR(X): the expansion of macro X as a string literal, for splicing a number into a string constant. It copies the
 * tokens as written, so X must be a bare integer literal (no u or L suffix, no expression). */
#define LG_STR_(x) #x
#define LG_STR(x) LG_STR_(x)

#endif
