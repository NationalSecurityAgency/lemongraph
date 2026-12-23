#ifndef LG_ASCII_H
#define LG_ASCII_H

// C-locale byte classes the parsers share; the <ctype.h> ones follow the locale
static inline int is_ws(int c){ return c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\f' || c == '\v'; }

// the value of a hex digit, or -1
static inline int hexval(int c){
	if(c >= '0' && c <= '9') return c - '0';
	if(c >= 'a' && c <= 'f') return c - 'a' + 10;
	if(c >= 'A' && c <= 'F') return c - 'A' + 10;
	return -1;
}

#endif
