#include <stdio.h>
#include <string.h>

#include "jsb.h"
#include "valcmp.h"

static int bytes_cmp(const uint8_t *a, size_t alen, const uint8_t *b, size_t blen){
	size_t n = alen < blen ? alen : blen;
	int r = n ? memcmp(a, b, n) : 0;
	if(r)
		return r < 0 ? -1 : 1;
	return alen < blen ? -1 : alen > blen;
}

// jsb scalars end in a terminator byte >= 0xf5 that must not take part in text ordering ("a" sorts before "ab")
static size_t unterminated(const uint8_t *v, size_t n){
	return n > 1 && v[n - 1] >= JSB_OBJ ? n - 1 : n;
}

static int text_cmp(const uint8_t *a, size_t alen, const uint8_t *b, size_t blen){
	int r = bytes_cmp(a, unterminated(a, alen), b, unterminated(b, blen));
	return r ? r : bytes_cmp(a, alen, b, blen);
}

static size_t digits(const uint8_t *s, size_t i, size_t n){
	while(i < n && s[i] >= '0' && s[i] <= '9')
		i++;
	return i;
}

// JSON number grammar between the type byte and the terminator
int lg_value_is_number(const uint8_t *v, size_t n){
	if(n < 3 || v[0] != JSB_NUM || v[n - 1] < JSB_OBJ)
		return 0;
	size_t i = 1, end = n - 1, j;
	if(v[i] == '-')
		i++;
	if(i < end && v[i] == '0'){
		i++;
	}else{
		j = digits(v, i, end);
		if(j == i)
			return 0;
		i = j;
	}
	if(i < end && v[i] == '.'){
		j = digits(v, i + 1, end);
		if(j == i + 1)
			return 0;
		i = j;
	}
	if(i < end && (v[i] == 'e' || v[i] == 'E')){
		i++;
		if(i < end && (v[i] == '+' || v[i] == '-'))
			i++;
		j = digits(v, i, end);
		if(j == i)
			return 0;
		i = j;
	}
	return i == end;
}

int lg_value_ncmp(const uint8_t *a, size_t alen, const uint8_t *b, size_t blen){
	if(!alen || !blen || a[0] != b[0] || a[0] != JSB_NUM)
		return text_cmp(a, alen, b, blen);
	int na = lg_value_is_number(a, alen), nb = lg_value_is_number(b, blen);
	if(na != nb)
		return na ? -1 : 1;
	if(na){
		int r = jsb_cmp(a, 0, b, 0);
		if(r && (r >> 1))
			return r >> 1;
		if(r)
			return 0;
	}
	return text_cmp(a, alen, b, blen);
}

int lg_value_cmp(const uint8_t *a, size_t alen, const uint8_t *b, size_t blen){
	int r = lg_value_ncmp(a, alen, b, blen);
	return r ? r : text_cmp(a, alen, b, blen);
}

int lg_value_equiv(const uint8_t *a, size_t alen, const uint8_t *b, size_t blen){
	return !lg_value_ncmp(a, alen, b, blen);
}

/* Writes the canonical doc of a well-formed number: sign only if negative and nonzero, the significant digits with no
 * leading or trailing zeros, plain notation while the decimal point stays within 6 places below or 21 above the digits,
 * else d[.ddd]e<exp>. Equal values give equal bytes whatever the spelling; precision is unbounded (an exponent of more
 * than 18 digits is refused). out needs n + 40 bytes. Returns the length, or 0 if v is not a well-formed number. */
#define CANON_PLAIN_LO (-6)
#define CANON_PLAIN_HI 21
#define CANON_EXP_DIGITS 18

static uint8_t dit_next(const uint8_t *v, size_t *k){
	while(v[*k] == '.')
		(*k)++;
	return v[(*k)++];
}

size_t lg_value_canon_number(const uint8_t *v, size_t n, uint8_t *out){
	if(!lg_value_is_number(v, n))
		return 0;
	size_t i = 1, end = n - 1, first = 0, last = 0, o = 0;
	int neg = 0, frac = 0, any = 0;
	int64_t E = 0; /* value = 0.D * 10^E */
	if(v[i] == '-'){
		neg = 1;
		i++;
	}
	for(; i < end; i++){
		uint8_t c = v[i];
		if(c == '.'){
			frac = 1;
			continue;
		}
		if(c < '0' || c > '9')
			break;
		if(!any && c == '0'){
			if(frac)
				E--;
			continue;
		}
		if(!any){
			any = 1;
			first = i;
		}
		if(c != '0')
			last = i;
		if(!frac)
			E++;
	}
	if(i < end && (v[i] == 'e' || v[i] == 'E')){
		int eneg = 0;
		size_t sig = 0;
		int64_t x = 0;
		i++;
		if(v[i] == '+' || v[i] == '-')
			eneg = v[i++] == '-';
		while(i < end && v[i] == '0')
			i++;
		for(; i < end; i++){
			if(++sig > CANON_EXP_DIGITS)
				return 0;
			x = x * 10 + (v[i] - '0');
		}
		E += eneg ? -x : x;
	}
	out[o++] = JSB_NUM;
	if(!any){
		out[o++] = '0';
		out[o++] = JSB_DOC_END;
		return o;
	}
	size_t nd = 0;
	for(size_t k = first; k <= last; k++)
		nd += v[k] != '.';
	size_t k = first;
	if(neg)
		out[o++] = '-';
	if(E > 0 && E <= CANON_PLAIN_HI){
		for(int64_t j = 0; j < E; j++)
			out[o++] = (size_t)j < nd ? dit_next(v, &k) : '0';
		if((size_t)E < nd){
			out[o++] = '.';
			for(size_t j = (size_t)E; j < nd; j++)
				out[o++] = dit_next(v, &k);
		}
	}else if(E <= 0 && E > CANON_PLAIN_LO){
		out[o++] = '0';
		out[o++] = '.';
		for(int64_t j = 0; j < -E; j++)
			out[o++] = '0';
		for(size_t j = 0; j < nd; j++)
			out[o++] = dit_next(v, &k);
	}else{
		out[o++] = dit_next(v, &k);
		if(nd > 1){
			out[o++] = '.';
			for(size_t j = 1; j < nd; j++)
				out[o++] = dit_next(v, &k);
		}
		o += (size_t)snprintf((char *)out + o, 24, "e%lld", (long long)(E - 1)); // "e", a sign and at most 19 digits
	}
	out[o++] = JSB_DOC_END;
	return o;
}
