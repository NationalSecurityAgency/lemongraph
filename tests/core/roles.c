/* Job flags fixed at creation, roles validation and access checks. */
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "lg.h"
#include "db.h"
#include "graph_int.h"
#include "graph_sys.h"
#include "job.h"
#include "lg_error.h"

#include "opnhelp.h"
#include "check.h"
#include "tmphelp.h"

static lg_err_t access_as(lg_graph_txn_t txn, const char *user, const char *r0, const char *r1){
	const void *roles[2] = { r0, r1 };
	size_t lens[2] = { r0 ? strlen(r0) : 0, r1 ? strlen(r1) : 0 };
	size_t n = r1 ? 2 : r0 ? 1 : 0;
	return lg_graph_access(txn, user, user ? strlen(user) : 0, roles, lens, n, NULL);
}

int main(void){
	char dir[] = "/tmp/lg-roles-XXXXXX", path[256];
	t_tmpdir(dir);
	snprintf(path, sizeof path, "%s/g.db", dir);

	lg_graph_opts_t opts = { .job_flags = LG_JOB_NO_DEPTH };
	lg_graph_t g = t_open(NULL, path, LG_OPEN_CREATE, &opts);
	CHECK(g);
	lg_graph_txn_t txn = t_begin(g, NULL, 0);
	CHECK(txn);
	unsigned f = 99;
	CHECK(0 == lg_graph_job_flags(txn, &f) && f == LG_JOB_NO_DEPTH);

	/* no roles property yet: scoped callers are denied, unscoped allowed */
	CHECK(LG_E_FORBIDDEN == access_as(txn, "alice", NULL, NULL));
	CHECK(0 == access_as(txn, NULL, "x", NULL));

	const char *bad[] = { "", "[]", "1", "{\"a\":\"r\"}", "{\"a\":[1]}", "{\"a\":[[\"r\"]]}", "{\"a\":{}}", "{\"a\":[\"r\"],}", "{\"a\":[\"r\"]", "{\"a:b\":[\"r\"]}", "{\"a\":[\"r:x\"]}",
	                      /* users and roles a request could not name: empty, control characters, too long */
	                      "{\"\":[\"anon\"]}", "{\"a\":[\"\"]}", "{\"a\\tb\":[\"r\"]}", "{\"a\":[\"r\\u0001\"]}" };
	for(size_t i = 0; i < sizeof bad / sizeof *bad; i++)
		CHECK(LG_E_BAD_ARG == lg_graph_roles_set(txn, bad[i], strlen(bad[i])));
	{
		static char json[2 * LG_USER_MAX + 64];
		char name[LG_USER_MAX + 2];
		memset(name, 'n', sizeof name - 1);
		name[sizeof name - 1] = 0; /* one byte over */
		snprintf(json, sizeof json, "{\"%s\":[\"r\"]}", name);
		CHECK(LG_E_BAD_ARG == lg_graph_roles_set(txn, json, strlen(json)));
		snprintf(json, sizeof json, "{\"u\":[\"%s\"]}", name);
		CHECK(LG_E_BAD_ARG == lg_graph_roles_set(txn, json, strlen(json)));
		name[LG_USER_MAX] = 0; /* at the limit */
		snprintf(json, sizeof json, "{\"%s\":[\"%s\"]}", name, name);
		CHECK(0 == lg_graph_roles_set(txn, json, strlen(json)));
	}
	CHECK(0 == lg_graph_txn_error(txn));

	const char *good = "{\"alice\":[\"read\",\"write\"],\"bob\":[],\"carol\":[\"read\"]}";
	CHECK(0 == lg_graph_roles_set(txn, good, strlen(good)));
	CHECK(0 == access_as(txn, "alice", NULL, NULL));
	CHECK(0 == access_as(txn, "alice", "write", NULL));
	CHECK(0 == access_as(txn, "alice", "admin", "read"));
	CHECK(LG_E_FORBIDDEN == access_as(txn, "alice", "admin", NULL));
	CHECK(LG_E_FORBIDDEN == access_as(txn, "bob", NULL, NULL)); /* listed but holds nothing */
	CHECK(LG_E_FORBIDDEN == access_as(txn, "bob", "read", NULL));
	CHECK(0 == access_as(txn, "carol", "read", NULL));
	CHECK(LG_E_FORBIDDEN == access_as(txn, "carol", "write", NULL));
	CHECK(LG_E_FORBIDDEN == access_as(txn, "caro", "read", NULL)); /* prefixes do not match */
	CHECK(LG_E_FORBIDDEN == access_as(txn, "carols", "read", NULL));
	CHECK(LG_E_FORBIDDEN == access_as(txn, "dave", NULL, NULL));
	CHECK(0 == access_as(txn, NULL, NULL, NULL));
	CHECK(0 == lg_graph_txn_error(txn));

	/* replacing roles takes effect; survives reopen */
	const char *v2 = "{\"dave\":[\"x\"]}";
	CHECK(0 == lg_graph_txn_split(txn)); /* the old roles become a txn of their own, which "as of" can name */
	lg_txnid_t before_v2 = lg_graph_txn_next_id(txn);
	CHECK(0 == lg_graph_roles_set(txn, v2, strlen(v2)));
	CHECK(LG_E_FORBIDDEN == access_as(txn, "alice", NULL, NULL));
	CHECK(0 == access_as(txn, "dave", "x", NULL));

	/* what is stored is canonical: role arrays sorted, no duplicates, the last of a repeated user kept */
	{
		const char *messy = "{\"u\":[\"w\",\"r\",\"w\",\"a\"],\"u\":[\"z\",\"b\",\"z\"]}";
		CHECK(0 == lg_graph_roles_set(txn, messy, strlen(messy)));
		lg_prop_t *p = lg_graph_get(txn, "$roles", 6, 0);
		CHECK(p);
		size_t n;
		const char *cur = lg_graph_string_json(txn, p->val, &n);
		CHECK(cur && n == strlen("{\"u\":[\"b\",\"z\"]}") && !memcmp(cur, "{\"u\":[\"b\",\"z\"]}", n));
		lg_mem_free((void *)cur);
		lg_mem_free(p);
		const char *many = "{\"u\":[\"w\",\"r\",\"w\",\"a\"]}";
		CHECK(0 == lg_graph_roles_set(txn, many, strlen(many)));
		p = lg_graph_get(txn, "$roles", 6, 0);
		CHECK(p);
		cur = lg_graph_string_json(txn, p->val, &n);
		CHECK(cur && n == strlen("{\"u\":[\"a\",\"r\",\"w\"]}") && !memcmp(cur, "{\"u\":[\"a\",\"r\",\"w\"]}", n));
		lg_mem_free((void *)cur);
		lg_mem_free(p);
		CHECK(0 == lg_graph_roles_set(txn, v2, strlen(v2)));
	}

	/* roles live in the reserved graph property "$roles": its history is in the log, the old name is not used */
	{
		lg_prop_t *p = lg_graph_get(txn, "$roles", 6, 0);
		CHECK(p);
		size_t n;
		const char *cur = lg_graph_string_json(txn, p->val, &n);
		CHECK(cur && strstr(cur, "dave") && !strstr(cur, "alice"));
		lg_mem_free((void *)cur);
		lg_mem_free(p);
		CHECK(NULL == lg_graph_get(txn, "roles", 5, 0));
		p = lg_graph_get(txn, "$roles", 6, before_v2);
		CHECK(p);
		cur = lg_graph_string_json(txn, p->val, &n);
		CHECK(cur && strstr(cur, "alice") && !strstr(cur, "dave"));
		lg_mem_free((void *)cur);
		lg_mem_free(p);
	}

	/* clients cannot write '$' keys; the internal setter accepts exactly the four middleware keys */
	{
		const char *keys[] = { "$roles", "$enabled", "$priority", "$config", "$x", "$", "$Roles", "$roles ", "$rolesx" };
		for(size_t i = 0; i < sizeof keys / sizeof *keys; i++){
			CHECK(NULL == lg_graph_set(txn, (void *)keys[i], strlen(keys[i]), (void *)"\xf7\xff", 2));
			CHECK(LG_E_RESERVED_KEY == lg_graph_txn_last_error(txn));
			CHECK(0 == lg_graph_txn_error(txn)); /* an argument failure, not sticky */
			int want = i < 4;
			CHECK(lg_graph_sys_key(keys[i], strlen(keys[i])) == want);
			if(!want){
				CHECK(NULL == lg_graph_sys_set(txn, (void *)keys[i], strlen(keys[i]), (void *)"\xf7\xff", 2));
				CHECK(LG_E_RESERVED_KEY == lg_graph_txn_last_error(txn));
				CHECK(0 == lg_graph_txn_error(txn));
			}
		}
		/* the public unset calls refuse '$' keys the way writes do; the internal unset removes exactly the middleware keys */
		{
			static const char pk[] = LG_GRAPH_SYS_PRIORITY;
			lg_prop_t *pp = lg_graph_sys_set(txn, pk, sizeof pk - 1, (void *)"\xf7\xff", 2);
			CHECK(pp);
			lg_mem_free(pp);
			lg_graph_unset(txn, pk, sizeof pk - 1);
			CHECK(LG_E_RESERVED_KEY == lg_graph_txn_last_error(txn) && 0 == lg_graph_txn_error(txn));
			pp = lg_graph_get(txn, pk, sizeof pk - 1, 0);
			CHECK(pp);
			lg_mem_free(pp);
			lg_graph_sys_unset(txn, pk, sizeof pk - 1);
			CHECK(0 == lg_graph_txn_error(txn));
			CHECK(NULL == lg_graph_get(txn, pk, sizeof pk - 1, 0));
			lg_prop_t *keep = lg_graph_set(txn, "$x", 2, (void *)"\xf7\xff", 2);
			CHECK(!keep && LG_E_RESERVED_KEY == lg_graph_txn_last_error(txn));
			lg_graph_sys_unset(txn, "$x", 2);
			CHECK(LG_E_RESERVED_KEY == lg_graph_txn_last_error(txn) && 0 == lg_graph_txn_error(txn));
			lg_graph_unset(txn, "unset-me", 8); /* an absent ordinary name is left alone */
			CHECK(0 == lg_graph_txn_error(txn));
		}
		/* un-prefixed names are ordinary user properties now and cannot change anyone's access */
		lg_prop_t *p = lg_graph_set(txn, "roles", 5, (void *)"\xf7\xff", 2);
		CHECK(p);
		lg_mem_free(p);
		CHECK(0 == access_as(txn, "dave", "x", NULL));
		CHECK(LG_E_FORBIDDEN == access_as(txn, "alice", NULL, NULL));
	}
	CHECK(0 == lg_graph_txn_commit(txn));
	lg_graph_close(g);

	/* flags are fixed at creation: a later open with different options does not change them */
	opts.job_flags = 0;
	g = t_open(NULL, path, LG_RDONLY, &opts);
	CHECK(g);
	txn = t_begin(g, NULL, DB_RDONLY);
	CHECK(txn);
	CHECK(0 == lg_graph_job_flags(txn, &f) && f == LG_JOB_NO_DEPTH);
	CHECK(0 == access_as(txn, "dave", "x", NULL));
	CHECK(LG_E_FORBIDDEN == access_as(txn, "alice", NULL, NULL));
	lg_graph_txn_abort(txn);
	lg_graph_close(g);

	/* revoke: takes roles away, never adds; repeatable; a user left with nothing is dropped */
	snprintf(path, sizeof path, "%s/r.db", dir);
	g = t_open(NULL, path, LG_OPEN_CREATE, &opts);
	CHECK(g);
	txn = t_begin(g, NULL, 0);
	CHECK(txn);
	#define REVOKE(s) lg_graph_roles_revoke(txn, s, strlen(s))
	CHECK(0 == REVOKE("{\"alice\":[\"read\"]}")); /* no roles property: nothing to do, nothing created */
	CHECK(NULL == lg_graph_get(txn, "$roles", 6, 0));
	{
		const char *init = "{\"alice\":[\"read\",\"write\"],\"bob\":[\"read\"],\"carol\":[\"read\"]}";
		CHECK(0 == lg_graph_roles_set(txn, init, strlen(init)));
	}
	const char *rbad[] = { "", "[]", "1", "{\"a\":\"r\"}", "{\"a\":[1]}", "{\"a\":{}}", "{\"a\":true}", "{\"a\":[\"r\"],}" };
	for(size_t i = 0; i < sizeof rbad / sizeof *rbad; i++)
		CHECK(LG_E_BAD_ARG == REVOKE(rbad[i]));
	{
		size_t big = 65537;
		char *doc = malloc(big + 1);
		CHECK(doc);
		memset(doc, ' ', big);
		doc[big] = 0;
		CHECK(LG_E_TOO_LARGE == lg_graph_roles_revoke(txn, doc, big) && LG_E_TOO_LARGE == lg_graph_roles_set(txn, doc, big));
		free(doc);
	}
	CHECK(0 == lg_graph_txn_error(txn));
	CHECK(0 == access_as(txn, "alice", "write", NULL));

	CHECK(0 == REVOKE("{\"alice\":[\"write\"]}"));
	CHECK(LG_E_FORBIDDEN == access_as(txn, "alice", "write", NULL));
	CHECK(0 == access_as(txn, "alice", "read", NULL));
	lg_logid_t rnext = lg_graph_log_next_id(txn);
	CHECK(0 == REVOKE("{\"alice\":[\"write\"]}")); /* repeat is a no-op: no new log entry */
	CHECK(0 == REVOKE("{\"zed\":[\"read\"],\"zed2\":null,\"alice\":[\"nope\"],\"ghost\":[]}")); /* absent users and roles are skipped */
	CHECK(rnext == lg_graph_log_next_id(txn));
	CHECK(0 == access_as(txn, "alice", "read", NULL));

	CHECK(0 == REVOKE("{\"alice\":[\"read\"]}")); /* last role: alice is dropped */
	CHECK(LG_E_FORBIDDEN == access_as(txn, "alice", NULL, NULL));
	{
		lg_prop_t *p = lg_graph_get(txn, "$roles", 6, 0);
		CHECK(p);
		size_t n;
		const char *cur = lg_graph_string_json(txn, p->val, &n);
		CHECK(cur && !strstr(cur, "alice") && strstr(cur, "bob") && strstr(cur, "carol"));
		lg_mem_free((void *)cur);
		lg_mem_free(p);
	}
	CHECK(0 == REVOKE("{\"carol\":[]}")); /* [] takes nothing away */
	CHECK(0 == access_as(txn, "carol", "read", NULL));
	CHECK(0 == REVOKE("{\"bob\":null,\"carol\":null}")); /* null drops every role of the user */
	CHECK(LG_E_FORBIDDEN == access_as(txn, "bob", "read", NULL));
	CHECK(LG_E_FORBIDDEN == access_as(txn, "carol", "read", NULL));
	CHECK(0 == access_as(txn, NULL, "read", NULL)); /* unscoped callers are not affected */
	CHECK(LG_E_FORBIDDEN == access_as(txn, "bob", NULL, NULL));
	{
		lg_prop_t *p = lg_graph_get(txn, "$roles", 6, 0);
		CHECK(p);
		size_t n;
		const char *cur = lg_graph_string_json(txn, p->val, &n);
		CHECK(cur && 0 == strcmp(cur, "{}"));
		lg_mem_free((void *)cur);
		lg_mem_free(p);
	}
	CHECK(0 == lg_graph_txn_error(txn));
	CHECK(0 == lg_graph_txn_commit(txn));
	lg_graph_close(g);

	/* defaults, and unknown flag bits are masked off */
	snprintf(path, sizeof path, "%s/h.db", dir);
	opts.job_flags = 0xf0;
	g = t_open(NULL, path, LG_OPEN_CREATE, &opts);
	CHECK(g);
	txn = t_begin(g, NULL, 0);
	CHECK(txn && 0 == lg_graph_job_flags(txn, &f) && f == 0);
	lg_graph_txn_abort(txn);
	lg_graph_close(g);

	t_rmtree(dir);
	puts("ok");
	return 0;
}
