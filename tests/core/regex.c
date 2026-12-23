/* regex engine: match table, compile-error table, limits, adversarial patterns, fuzz. */
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

#include "lg_error.h"
#include "regex.h"
#include "check.h"


/* compile; 0, or the LG_RE_* reason (LG_E_NOMEM if there is none), after checking the lg_err_t class agrees with it */
static int cre(const void *pat, size_t n, unsigned fl, const lg_re_limits_t *lim, lg_re_t **out, size_t *ep){
	int kind = 0;
	lg_err_t e = lg_re_compile(pat, n, fl, lim, out, ep, &kind);
	if(!e)
		return 0;
	if(kind == LG_RE_SYNTAX || kind == LG_RE_UNSUPPORTED)
		CHECK(e == LG_E_PARSE);
	else if(kind)
		CHECK(e == LG_E_LIMIT);
	else
		CHECK(e == LG_E_NOMEM);
	return kind ? kind : (int)e;
}

static int search(const char *pat, unsigned fl, const char *subj, size_t sn){
	lg_re_t *re;
	size_t ep;
	int r = cre(pat, strlen(pat), fl, NULL, &re, &ep);
	if(r){
		fprintf(stderr, "[%s] compile failed: %d at %zu\n", pat, r, ep);
		exit(1);
	}
	int found = -1;
	r = lg_re_search(re, subj, sn, NULL, 0, &found);
	lg_re_free(re);
	if(r){
		fprintf(stderr, "[%s] search error %d\n", pat, r);
		exit(1);
	}
	return found;
}

static const struct { const char *pat; unsigned fl; const char *subj; int want; } M[] = {
	{ "", 0, "", 1 }, { "", 0, "abc", 1 }, { "a", 0, "", 0 }, { "a", 0, "xax", 1 }, { "abc", 0, "xxabcxx", 1 },
	{ "abc", 0, "xxabxcx", 0 }, { "^abc", 0, "abcd", 1 }, { "^abc", 0, "xabc", 0 }, { "abc$", 0, "xabc", 1 },
	{ "abc$", 0, "abc\n", 1 }, { "abc$", 0, "abc\n\n", 0 }, { "abc\\Z", 0, "abc\n", 0 }, { "\\Aabc", 0, "abc", 1 },
	{ "^b", 0, "a\nb", 0 }, { "^b", LG_RE_M, "a\nb", 1 }, { "a$", LG_RE_M, "a\nb", 1 }, { "a$", 0, "a\nb", 0 },
	{ "a.c", 0, "abc", 1 }, { "a.c", 0, "a\nc", 0 }, { "a.c", LG_RE_S, "a\nc", 1 }, { "a.c", 0, "a\xc3\xa9" "c", 1 },
	{ "^.$", 0, "\xc3\xa9", 1 }, { "^..$", 0, "\xc3\xa9", 0 }, { "^.$", 0, "\xf0\x9f\x98\x80", 1 },
	{ "a*", 0, "", 1 }, { "^a*$", 0, "aaaa", 1 }, { "^a+$", 0, "", 0 }, { "^a+$", 0, "aaa", 1 }, { "^ab?c$", 0, "ac", 1 },
	{ "^ab?c$", 0, "abbc", 0 }, { "^a{3}$", 0, "aaa", 1 }, { "^a{3}$", 0, "aa", 0 }, { "^a{2,}$", 0, "aaaaa", 1 },
	{ "^a{2,}$", 0, "a", 0 }, { "^a{,2}$", 0, "", 1 }, { "^a{,2}$", 0, "aaa", 0 }, { "^a{2,3}$", 0, "aaaa", 0 },
	{ "^a{2,3}$", 0, "aaa", 1 }, { "^a{0}b$", 0, "b", 1 }, { "^a{1}$", 0, "a", 1 }, { "a{,}", 0, "", 1 },
	{ "a{", 0, "a{", 1 }, { "a{1", 0, "a{1", 1 }, { "a{}", 0, "a{}", 1 }, { "{", 0, "{", 1 }, { "{a", 0, "{a", 1 },
	{ "^a*?b$", 0, "aab", 1 }, { "^a+?b$", 0, "aab", 1 }, { "^a??b$", 0, "ab", 1 }, { "^a{2}?b$", 0, "aab", 1 },
	{ "^(a|b)+$", 0, "abba", 1 }, { "^(a|b)+$", 0, "abca", 0 }, { "^(?:ab|cd)*$", 0, "abcdab", 1 },
	{ "^(?:ab|cd)*$", 0, "abcda", 0 }, { "a|b|c", 0, "xcx", 1 }, { "a|b|c", 0, "xyz", 0 }, { "^(a|)$", 0, "", 1 },
	{ "^(|a)$", 0, "a", 1 }, { "^(a||b)$", 0, "b", 1 }, { "x(a|b)y", 0, "xby", 1 }, { "x(a|b)y", 0, "xcy", 0 },
	{ "^()$", 0, "", 1 }, { "^(a*)*$", 0, "aaa", 1 }, { "^(a*)+$", 0, "", 1 }, { "^(?:)*a$", 0, "a", 1 },
	{ "[abc]", 0, "xbx", 1 }, { "[abc]", 0, "xyz", 0 }, { "[^abc]", 0, "abc", 0 }, { "[^abc]", 0, "abcd", 1 },
	{ "[a-c]+", 0, "xxbx", 1 }, { "^[a-c]+$", 0, "abd", 0 }, { "[]a]", 0, "]", 1 }, { "[^]a]", 0, "]", 0 },
	{ "[a-]", 0, "-", 1 }, { "[-a]", 0, "-", 1 }, { "[a\\-z]", 0, "-", 1 }, { "[a\\-z]", 0, "m", 0 },
	{ "[\\d]", 0, "5", 1 }, { "[\\D]", 0, "5", 0 }, { "[\\D]", 0, "x", 1 }, { "[\\w-]", 0, "-", 1 }, { "[\\s]", 0, "\t", 1 },
	{ "[\\b]", 0, "\b", 1 }, { "[\xc3\xa0-\xc3\xbf]", 0, "\xc3\xa9", 1 }, { "[\xc3\xa0-\xc3\xbf]", 0, "e", 0 },
	{ "[^a]", 0, "\xc3\xa9", 1 }, { "[\\x41-\\x43]", 0, "B", 1 }, { "[a-c\\d]", 0, "7", 1 }, { "[.]", 0, "x", 0 },
	{ "[.]", 0, ".", 1 }, { "[$^]", 0, "^", 1 }, { "[[]", 0, "[", 1 },
	{ "\\d+", 0, "ab12", 1 }, { "^\\d+$", 0, "12a", 0 }, { "\\D", 0, "12", 0 }, { "\\w+", 0, "--a--", 1 },
	{ "\\W", 0, "ab", 0 }, { "\\W", 0, "a b", 1 }, { "\\s", 0, "a b", 1 }, { "\\S", 0, "  ", 0 },
	{ "\\bfoo\\b", 0, "a foo b", 1 }, { "\\bfoo\\b", 0, "afoo", 0 }, { "\\bfoo\\b", 0, "foo", 1 }, { "foo\\b", 0, "foo_", 0 },
	{ "\\Boo", 0, "foo", 1 }, { "\\Bfoo", 0, "foo", 0 }, { "\\b", 0, "", 0 }, { "\\b", 0, "a", 1 },
	{ "\\.", 0, "a.b", 1 }, { "\\.", 0, "ab", 0 }, { "\\\\", 0, "\\", 1 }, { "\\/", 0, "/", 1 }, { "\\n", 0, "\n", 1 },
	{ "\\t", 0, "\t", 1 }, { "\\x41", 0, "A", 1 }, { "\\u00e9", 0, "\xc3\xa9", 1 }, { "\\U0001f600", 0, "\xf0\x9f\x98\x80", 1 },
	{ "\\0", 0, "\0", 1 }, { "\\012", 0, "\n", 1 }, { "\\*", 0, "*", 1 }, { "\\(", 0, "(", 1 }, { "\xc3\xa9", 0, "caf\xc3\xa9", 1 },
	{ "\\\xc3\xa9", 0, "\xc3\xa9", 1 }, { "caf\xc3\xa9", 0, "cafe", 0 }, { "^\xc3\xa9*$", 0, "\xc3\xa9\xc3\xa9", 1 },
	{ "abc", LG_RE_I, "xABCx", 1 }, { "[a-c]", LG_RE_I, "B", 1 }, { "[^a-c]", LG_RE_I, "B", 0 }, { "[A-C]", LG_RE_I, "b", 1 },
	{ "\xc3\xa9", LG_RE_I, "\xc3\x89", 0 }, { "a b", LG_RE_X, "ab", 1 }, { "a b", LG_RE_X, "a b", 0 }, { "a #c\n b", LG_RE_X, "ab", 1 },
	{ "a +", LG_RE_X, "aaa", 1 }, { "[ ]", LG_RE_X, " ", 1 }, { "\\ ", LG_RE_X, " ", 1 }, { "a|", 0, "zzz", 1 },
	{ "^(a|ab)(c|bcd)(d*)$", 0, "abcd", 1 }, { "(a+)+b", 0, "aaaaaaaaaaaaaaaaaaaaaaaa", 0 },
	{ "x*", 0, "\xc3\xa9", 1 },
	{ "^[a-c][x-z][0-3]$", 0, "bz2", 1 }, { "^[a-c][x-z][0-3]$", 0, "bz4", 0 }, { "^[a-c][x-z][0-3]$", 0, "az2", 1 },
	{ "^[a-c][x-z][0-3]$", 0, "ab2", 0 }, { "^[ab][cd][^ef][gh]$", 0, "bdxh", 1 }, { "^[ab][cd][^ef][gh]$", 0, "bdeh", 0 },
	{ "^[a][b][c]$", 0, "abc", 1 }, { "^[a][b][c]$", 0, "aaa", 0 },
};

static const struct { const char *pat; unsigned fl; int err; size_t at; } BAD[] = {
	{ "(", 0, LG_RE_SYNTAX, 0 }, { ")", 0, LG_RE_SYNTAX, 0 }, { "a)", 0, LG_RE_SYNTAX, 1 }, { "(a", 0, LG_RE_SYNTAX, 0 },
	{ "[a", 0, LG_RE_SYNTAX, 0 }, { "[]", 0, LG_RE_SYNTAX, 0 }, { "[z-a]", 0, LG_RE_SYNTAX, 1 }, { "[a-\\d]", 0, LG_RE_SYNTAX, 1 },
	{ "[\\d-z]", 0, LG_RE_SYNTAX, 1 }, { "*", 0, LG_RE_SYNTAX, 0 }, { "+a", 0, LG_RE_SYNTAX, 0 }, { "?", 0, LG_RE_SYNTAX, 0 },
	{ "a|*", 0, LG_RE_SYNTAX, 2 }, { "(*)", 0, LG_RE_SYNTAX, 1 }, { "{1}", 0, LG_RE_SYNTAX, 0 }, { "a**", 0, LG_RE_SYNTAX, 2 },
	{ "a*+", 0, LG_RE_SYNTAX, 2 }, { "a{2}{3}", 0, LG_RE_SYNTAX, 4 }, { "a+?*", 0, LG_RE_SYNTAX, 3 }, { "^*", 0, LG_RE_SYNTAX, 1 },
	{ "\\b+", 0, LG_RE_SYNTAX, 2 }, { "$+", 0, LG_RE_SYNTAX, 1 }, { "a{3,1}", 0, LG_RE_SYNTAX, 1 }, { "\\", 0, LG_RE_SYNTAX, 0 },
	{ "\\q", 0, LG_RE_SYNTAX, 0 }, { "\\x4", 0, LG_RE_SYNTAX, 0 }, { "\\xZZ", 0, LG_RE_SYNTAX, 0 }, { "\\ud800", 0, LG_RE_SYNTAX, 0 },
	{ "\\U00110000", 0, LG_RE_SYNTAX, 0 }, { "[\\B]", 0, LG_RE_SYNTAX, 1 }, { "[\\A]", 0, LG_RE_SYNTAX, 1 }, { "\xff", 0, LG_RE_SYNTAX, 0 },
	{ "a\xc3", 0, LG_RE_SYNTAX, 1 }, { "\xc0\x80", 0, LG_RE_SYNTAX, 0 }, { "\xed\xa0\x80", 0, LG_RE_SYNTAX, 0 },
	{ "(a)\\1", 0, LG_RE_UNSUPPORTED, 3 }, { "[\\1]", 0, LG_RE_UNSUPPORTED, 1 }, { "(?=a)", 0, LG_RE_UNSUPPORTED, 0 },
	{ "(?!a)", 0, LG_RE_UNSUPPORTED, 0 }, { "(?<=a)", 0, LG_RE_UNSUPPORTED, 0 }, { "(?<n>a)", 0, LG_RE_UNSUPPORTED, 0 },
	{ "(?P<n>a)", 0, LG_RE_UNSUPPORTED, 0 }, { "(?i)a", 0, LG_RE_UNSUPPORTED, 0 }, { "(?#c)", 0, LG_RE_UNSUPPORTED, 0 },
	{ "a(?", 0, LG_RE_UNSUPPORTED, 1 },
	{ "a{1001}", 0, LG_RE_TOO_MANY, 1 }, { "a{1,1001}", 0, LG_RE_TOO_MANY, 1 }, { "a{999999999999}", 0, LG_RE_TOO_MANY, 1 },
	{ "(a{1000}){1000}", 0, LG_RE_TOO_BIG, 9 }, { "(a{100}){100}", 0, LG_RE_TOO_BIG, 8 }, { "((a{40}){40}){40}", 0, LG_RE_TOO_BIG, 0 },
};

static void test_table(void){
	for(size_t i = 0; i < sizeof M / sizeof *M; i++){
		size_t sn = strlen(M[i].subj);
		if(!strcmp(M[i].pat, "\\0"))
			sn = 1;
		int got = search(M[i].pat, M[i].fl, M[i].subj, sn);
		if(got != M[i].want){
			fprintf(stderr, "/%s/ flags %u on [%s]: got %d want %d\n", M[i].pat, M[i].fl, M[i].subj, got, M[i].want);
			exit(1);
		}
	}
}

static void test_errors(void){
	for(size_t i = 0; i < sizeof BAD / sizeof *BAD; i++){
		lg_re_t *re = NULL;
		size_t ep = 12345;
		int r = cre(BAD[i].pat, strlen(BAD[i].pat), BAD[i].fl, NULL, &re, &ep);
		if(r != BAD[i].err){
			fprintf(stderr, "/%s/ error %d want %d\n", BAD[i].pat, r, BAD[i].err);
			exit(1);
		}
		CHECK(!re);
		if(BAD[i].at != (size_t)-1 && BAD[i].err != LG_RE_TOO_BIG && ep != BAD[i].at){
			fprintf(stderr, "/%s/ error offset %zu want %zu\n", BAD[i].pat, ep, BAD[i].at);
			exit(1);
		}
	}
}

static void test_limits(void){
	lg_re_limits_t l = { 8, 0, 0, 0 };
	lg_re_t *re;
	size_t ep;
	CHECK(0 == cre("12345678", 8, 0, &l, &re, &ep));
	lg_re_free(re);
	CHECK(LG_RE_TOO_LONG == cre("123456789", 9, 0, &l, &re, &ep) && ep == 8);

	l = (lg_re_limits_t){ 0, 0, 3, 0 };
	CHECK(0 == cre("(((a)))", 7, 0, &l, &re, &ep));
	lg_re_free(re);
	CHECK(LG_RE_TOO_DEEP == cre("((((a))))", 9, 0, &l, &re, &ep));

	l = (lg_re_limits_t){ 0, 12, 0, 0 };
	CHECK(0 == cre("a{10}", 5, 0, &l, &re, &ep));
	lg_re_free(re);
	CHECK(LG_RE_TOO_BIG == cre("a{12}", 5, 0, &l, &re, &ep));

	l = (lg_re_limits_t){ 0, 0, 0, 5 };
	CHECK(0 == cre("a{5}", 4, 0, &l, &re, &ep));
	lg_re_free(re);
	CHECK(LG_RE_TOO_MANY == cre("a{6}", 4, 0, &l, &re, &ep));

	/* nested depth is bounded even for absurd settings */
	char deep[3008];
	memset(deep, '(', 1500);
	deep[1500] = 'a';
	memset(deep + 1501, ')', 1500);
	l = (lg_re_limits_t){ 4000, 0, 100000, 0 };
	CHECK(LG_RE_TOO_DEEP == cre(deep, 3001, 0, &l, &re, &ep));
}

static void test_budget(void){
	lg_re_t *re;
	size_t ep;
	char subj[4096];
	memset(subj, 'a', sizeof subj);

	/* catastrophic for backtrackers; linear here */
	CHECK(0 == cre("(a*)*b", 6, 0, NULL, &re, &ep));
	int found = -1;
	uint64_t used = 0;
	clock_t t0 = clock();
	CHECK(0 == lg_re_search(re, subj, sizeof subj, &used, 0, &found) && found == 0);
	CHECK((double)(clock() - t0) / CLOCKS_PER_SEC < 2.0);
	CHECK(used > sizeof subj && used < 20 * sizeof subj);

	uint64_t u2 = 0;
	CHECK(LG_E_LIMIT == lg_re_search(re, subj, sizeof subj, &u2, 1000, &found));
	CHECK(u2 <= 1000 + 1 && u2 >= 1000);

	/* the budget is cumulative across calls */
	u2 = 990;
	CHECK(LG_E_LIMIT == lg_re_search(re, "aaaaaaaaaa", 10, &u2, 1000, &found));
	u2 = 0;
	CHECK(0 == lg_re_search(re, "aaaaaaaaaa", 10, &u2, 100000, &found) && found == 0 && u2 > 0 && u2 < 100000);
	/* a budget already spent allows nothing */
	u2 = 1000;
	CHECK(LG_E_LIMIT == lg_re_search(re, "a", 1, &u2, 1000, &found));
	lg_re_free(re);

	/* (a?){n}a{n} against a^n: exponential for a backtracker */
	char pat[64];
	snprintf(pat, sizeof pat, "^(a?){%d}a{%d}$", 30, 30);
	CHECK(0 == cre(pat, strlen(pat), 0, NULL, &re, &ep));
	CHECK(0 == lg_re_search(re, subj, 30, NULL, 0, &found) && found == 1);
	CHECK(0 == lg_re_search(re, subj, 29, NULL, 0, &found) && found == 0);
	lg_re_free(re);

	/* alternation blow-up and many threads */
	CHECK(0 == cre("(a|aa|aaa|aaaa)+$", 17, 0, NULL, &re, &ep));
	CHECK(0 == lg_re_search(re, subj, sizeof subj, NULL, 0, &found) && found == 1);
	lg_re_free(re);
	CHECK(0 == cre("(x+x+)+y", 8, 0, NULL, &re, &ep));
	memset(subj, 'x', sizeof subj);
	t0 = clock();
	CHECK(0 == lg_re_search(re, subj, sizeof subj, NULL, 0, &found) && found == 0);
	CHECK((double)(clock() - t0) / CLOCKS_PER_SEC < 5.0);
	lg_re_free(re);

	/* invalid subject */
	CHECK(0 == cre("a", 1, 0, NULL, &re, &ep));
	CHECK(LG_E_BAD_ARG == lg_re_search(re, "b\xff", 2, NULL, 0, &found));
	CHECK(LG_E_BAD_ARG == lg_re_search(re, "\xc3", 1, NULL, 0, &found));
	lg_re_free(re);
}

static void test_fuzz(void){
	static const char *const toks[] = {
		"a", "b", "c", "x", ".", "*", "+", "?", "|", "(", ")", "(?:", "[", "]", "[^", "-", "{", "}", "{2}", "{1,3}", "{,2}",
		"{2,}", "^", "$", "\\", "\\d", "\\w", "\\s", "\\b", "\\B", "\\A", "\\Z", "\\1", "\\x4", "\\u00e9", "\\n", "\xc3\xa9",
		"\xff", "\xc3", "(?", "(?=", "{99999}", "0", "9", ",", " ", "#", "\n", "\\D", "\\W", "\\S",
	};
	size_t nt = sizeof toks / sizeof *toks;
	static const char *const subj[] = { "", "a", "ab", "abc", "aaaa", "a b\nc", "\xc3\xa9x", "xx\n", "12_ab", "\xf0\x9f\x98\x80" };
	unsigned seed = 4242;
	char buf[256];
	size_t compiled = 0;
	for(int i = 0; i < 300000; i++){
		size_t n = 0;
		int k = 1 + rand_r(&seed) % 12;
		while(k--){
			const char *t = toks[rand_r(&seed) % nt];
			size_t l = strlen(t);
			if(n + l < sizeof buf)
				memcpy(buf + n, t, l), n += l;
		}
		lg_re_t *re = NULL;
		size_t ep = 0;
		lg_re_limits_t lim = { 0, 300, 8, 20 };
		int r = cre(buf, n, rand_r(&seed) & 15, &lim, &re, &ep);
		if(r){
			CHECK(r == (int)LG_E_NOMEM || (r >= LG_RE_TOO_MANY && r <= LG_RE_SYNTAX));
			CHECK(!re && ep <= n + 1);
			continue;
		}
		compiled++;
		for(size_t j = 0; j < sizeof subj / sizeof *subj; j++){
			int found = -1;
			uint64_t used = 0;
			int s = lg_re_search(re, subj[j], strlen(subj[j]), &used, 100000, &found);
			CHECK(s == 0 || s == LG_E_LIMIT);
			CHECK(s != 0 || found == 0 || found == 1);
		}
		lg_re_free(re);
	}
	CHECK(compiled > 1000);
}

int main(void){
	test_table();
	test_errors();
	test_limits();
	test_budget();
	test_fuzz();
	puts("ok");
	return 0;
}
