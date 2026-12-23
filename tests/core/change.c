/* settings changes (core/change.c): one row per txn that changed a job setting, written as its log segment closes, with
 * the actor and reason the write gave; a listing shows what changed, read from the log */
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "change.h"
#include "jsb.h"
#include "regex.h"
#include "graph_int.h"
#include "graph_sys.h"
#include "job.h"
#include "req.h"
#include "tbl.h"
#include "vint.h"

#include "check.h"
#include "jobhelp.h"
#include "jsonhelp.h"
#include "opnhelp.h"
#include "tmphelp.h"

static lg_t *lg;
static char out[1 << 16];

// the job's change rows (lg_change_list with sel, from after) as JSON text in out; returns how many
static size_t rows(const char *id, uint64_t after, size_t limit, const lg_change_sel_t *sel, int *more){
	lg_graph_t g;
	CHECK(LG_OK == lg_job_open(lg, id, LG_RDONLY, NULL, NULL, &g));
	lg_graph_txn_t t = t_begin(g, NULL, LG_RDONLY);
	lg_jbuf_t b = { 0 };
	lg_jbuf_byte(&b, JSB_ARR);
	size_t n;
	int m;
	uint64_t last;
	CHECK(LG_OK == lg_change_list(t, after, limit, sel, &b, &n, &m, &last));
	lg_jbuf_byte(&b, JSB_ARR_END);
	lg_jbuf_byte(&b, JSB_DOC_END);
	CHECK(!b.err);
	lg_graph_txn_abort(t);
	lg_graph_close(g);
	char *j;
	size_t jn;
	CHECK(0 == lg_value_decode(NULL, b.p, b.n, &j, &jn) && jn < sizeof out);
	memcpy(out, j, jn + 1);
	lg_mem_free(j);
	free(b.p);
	if(more)
		*more = m;
	return n;
}

static size_t count_of(const char *needle){
	size_t n = 0;
	for(const char *p = out; (p = strstr(p, needle)); p += strlen(needle))
		n++;
	return n;
}

// a write txn on the job: fn runs in it, then it commits
static void write_job(const char *id, void (*fn)(lg_graph_txn_t)){
	lg_graph_t g;
	CHECK(LG_OK == lg_job_open(lg, id, 0, NULL, NULL, &g));
	lg_graph_txn_t t = t_begin(g, NULL, 0);
	fn(t);
	CHECK(LG_OK == lg_graph_txn_commit(t));
	lg_graph_close(g);
}

static void set_priority(lg_graph_txn_t t, int p){
	char json[64];
	snprintf(json, sizeof json, "{\"config\":{\"priority\":%d}}", p);
	CHECK(LG_OK == t_ingest(t, json, 0));
}

static void w_same(lg_graph_txn_t t){ CHECK(LG_OK == t_ingest(t, "{\"config\":{\"enabled\":true}}", 0)); } /* as created: an equal value writes nothing */
static void w_data(lg_graph_txn_t t){ CHECK(LG_OK == t_ingest(t, "{\"nodes\":[{\"type\":\"a\",\"value\":\"1\"}]}", 0)); }
static void w_meta(lg_graph_txn_t t){ CHECK(LG_OK == t_ingest(t, "{\"meta\":{\"m\":1}}", 0)); }
static void w_split(lg_graph_txn_t t){
	static const lg_change_who_t who = { .actor = "ops", .an = 3, .reason = "two steps", .rn = 9 };
	lg_graph_txn_set_who(t, &who);
	set_priority(t, 5);
	CHECK(LG_OK == lg_graph_txn_split(t));
	CHECK(LG_OK == t_ingest(t, "{\"nodes\":[{\"type\":\"a\",\"value\":\"2\"}]}", 0)); /* the second segment changes no setting: no row */
	CHECK(LG_OK == lg_graph_txn_split(t));
	CHECK(LG_OK == t_ingest(t, "{\"config\":{\"enabled\":false}}", 0));
}
static void w_child(lg_graph_txn_t t){
	lg_graph_t g = lg_graph_txn_graph(t);
	lg_graph_txn_t c = t_begin(g, t, 0); /* a child that aborts leaves no mark */
	set_priority(c, 6);
	lg_graph_txn_abort(c);
	c = t_begin(g, t, 0);                /* one that commits marks its parent */
	CHECK(LG_OK == t_ingest(c, "{\"config\":{\"roles\":{\"u\":[\"r\"]}}}", 0));
	CHECK(LG_OK == lg_graph_txn_commit(c));
}
static void w_unset(lg_graph_txn_t t){
	lg_graph_sys_unset(t, LG_GRAPH_SYS_ROLES, sizeof(LG_GRAPH_SYS_ROLES) - 1);
	lg_graph_sys_unset(t, LG_GRAPH_SYS_PAUSED, sizeof(LG_GRAPH_SYS_PAUSED) - 1); /* never set: nothing to unset */
}
static void w_back(lg_graph_txn_t t){ /* changed and changed back in one txn: the log has both versions, so it is a change */
	set_priority(t, 9);
	set_priority(t, 5);
}

// dumps job id, restores it as another job and checks the copy lists the same change rows
static void round_trip(const char *id){
	static const char copy[] = "22222222-2222-4222-8222-222222222222";
	static char was[sizeof out];
	buf_t d;
	CHECK(LG_OK == t_run(lg, LG_OP_JOB_DUMP, &(lg_args_t){ .id = id }, NULL, 0, &d, 4096, NULL));
	CHECK(LG_OK == t_run(lg, LG_OP_JOB_RESTORE, &(lg_args_t){ .id = copy }, d.p, d.n, NULL, 64, NULL));
	free(d.p);
	CHECK(LG_OK == t_call(lg, LG_OP_CHANGES, &(lg_args_t){ .id = id }, NULL, out, sizeof out));
	memcpy(was, out, sizeof out);
	CHECK(LG_OK == t_call(lg, LG_OP_CHANGES, &(lg_args_t){ .id = copy }, NULL, out, sizeof out));
	CHECK(!strcmp(was, out));
	CHECK(LG_OK == t_call(lg, LG_OP_JOB_DELETE, &(lg_args_t){ .id = copy }, NULL, out, sizeof out));
}

int main(void){
	char dir[256];
	snprintf(dir, sizeof dir, "%s/lg-change-XXXXXX", getenv("LG_TEST_TMP") ? getenv("LG_TEST_TMP") : "/tmp");
	t_tmpdir(dir);
	lg = lg_new();
	CHECK(!lg_set_dir(lg, dir));

	/* the names of the settings, and the text an actor or reason may be */
	CHECK(lg_change_key_flag("roles", 5) == LG_GRAPH_SYS_F_ROLES && lg_change_key_flag("adapters", 8) == LG_GRAPH_SYS_F_ADAPTERS);
	CHECK(!lg_change_key_flag("$roles", 6) && !lg_change_key_flag("role", 4) && !lg_change_key_flag("", 0));
	CHECK(lg_text_valid("a b", 3, 3) && !lg_text_valid("", 0, 3) && !lg_text_valid("abcd", 4, 3));
	CHECK(!lg_text_valid("a\nb", 3, 9) && !lg_text_valid("a\x7f", 2, 9) && !lg_text_valid("\xff", 1, 9));
	CHECK(lg_text_valid("\xc3\xa9t\xc3\xa9", 5, 5));

	/* ---- the graph layer: which txns get a row */
	{
		char id[LG_JOB_ID_MAX + 1];
		CHECK(LG_OK == t_call(lg, LG_OP_JOB_CREATE, &(lg_args_t){ 0 }, "{}", out, sizeof out));
		t_id_of(out, id);
		/* creating sets enabled (the default): txn 1, no actor */
		CHECK(rows(id, 0, 0, NULL, NULL) == 1);
		CHECK(!strncmp(out, "[{\"txn\":1,\"timestamp\":", 22));
		CHECK(strstr(out, ",\"changes\":{\"enabled\":{\"new\":true}}}]"));
		write_job(id, w_same);  /* no txn at all */
		write_job(id, w_data);  /* txn 2: data only */
		write_job(id, w_meta);  /* txn 3: the meta is no setting */
		CHECK(t_next_txn(lg, id) == 4 && rows(id, 0, 0, NULL, NULL) == 1);
		write_job(id, w_split); /* txns 4, 5, 6: rows for 4 and 6, each with the actor and reason */
		CHECK(t_next_txn(lg, id) == 7 && rows(id, 3, 0, NULL, NULL) == 2);
		CHECK(strstr(out, "{\"txn\":4,") && strstr(out, "{\"txn\":6,") && !strstr(out, "\"txn\":5,"));
		CHECK(count_of("\"actor\":\"ops\",\"reason\":\"two steps\"") == 2);
		CHECK(strstr(out, "\"changes\":{\"priority\":{\"new\":5}}")); /* unset before: it read as 100, but nothing was stored */
		CHECK(strstr(out, "\"changes\":{\"enabled\":{\"old\":true,\"new\":false}}"));
		write_job(id, w_child); /* txn 7: only the committed child's roles */
		CHECK(rows(id, 6, 0, NULL, NULL) == 1 && strstr(out, "{\"txn\":7,") && strstr(out, "\"changes\":{\"roles\":{\"u\":{\"new\":[\"r\"]}}}") && !strstr(out, "\"actor\""));
		write_job(id, w_unset); /* txn 8: roles unset, all users gone; paused was never there */
		CHECK(rows(id, 7, 0, NULL, NULL) == 1 && strstr(out, "\"changes\":{\"roles\":{\"u\":{\"old\":[\"r\"]}}}"));
		write_job(id, w_back);  /* txn 9 */
		CHECK(rows(id, 8, 0, NULL, NULL) == 1 && strstr(out, "\"changes\":{\"priority\":{\"old\":5,\"new\":5}}"));

		/* selections and paging */
		CHECK(rows(id, 0, 0, &(lg_change_sel_t){ .keys = LG_GRAPH_SYS_F_PRIORITY }, NULL) == 2);
		CHECK(rows(id, 0, 0, &(lg_change_sel_t){ .keys = LG_GRAPH_SYS_F_PRIORITY | LG_GRAPH_SYS_F_ROLES }, NULL) == 4);
		CHECK(rows(id, 0, 0, &(lg_change_sel_t){ .actors = (const char *const[]){ "ops", NULL } }, NULL) == 2);
		CHECK(rows(id, 0, 0, &(lg_change_sel_t){ .actors = (const char *const[]){ "nobody", NULL } }, NULL) == 0);
		CHECK(rows(id, 0, 0, &(lg_change_sel_t){ .actors = (const char *const[]){ NULL } }, NULL) == 0);
		CHECK(rows(id, 0, 0, &(lg_change_sel_t){ .since_us = 1 }, NULL) == 6);
		CHECK(rows(id, 0, 0, &(lg_change_sel_t){ .until_us = 1 }, NULL) == 0);
		int more;
		CHECK(rows(id, 0, 2, NULL, &more) == 2 && more);
		CHECK(rows(id, 4, 0, NULL, &more) == 4 && !more);
		CHECK(rows(id, 9, 0, NULL, &more) == 0 && !more);
		CHECK(LG_OK == t_call(lg, LG_OP_JOB_DELETE, &(lg_args_t){ .id = id }, NULL, out, sizeof out));
	}

	/* ---- the request layer: actor and reason on each route that writes settings */
	{
		char id[LG_JOB_ID_MAX + 1], cl[LG_JOB_ID_MAX + 1];
		CHECK(LG_OK == t_call(lg, LG_OP_JOB_CREATE, &(lg_args_t){ .actor = "ops", .reason = "set up" },
		                      "{\"config\":{\"roles\":{\"ann\":[\"owner\"]},\"priority\":10,\"team\":\"x\"},\"adapters\":{\"A\":{\"query\":\"n()\"}}}", out, sizeof out));
		t_id_of(out, id);
		lg_creds_t ann = { .user = "ann", .ulen = 3 };
		/* a user's pause: the user is the actor */
		CHECK(LG_OK == t_call(lg, LG_OP_JOB_PAUSED_POST, &(lg_args_t){ .id = id, .creds = &ann }, "{\"paused\":true}", out, sizeof out));
		/* the user wins over an actor given: actor is for an unscoped caller to name who it writes for */
		CHECK(LG_OK == t_call(lg, LG_OP_JOB_SETTINGS_POST, &(lg_args_t){ .id = id, .creds = &ann, .actor = "bob", .reason = "carl too" },
		                      "{\"roles\":{\"carl\":[\"viewer\"]},\"priority\":11,\"$delete\":[\"team\"]}", out, sizeof out));
		CHECK(LG_OK == t_call(lg, LG_OP_ADAPTER_POST, &(lg_args_t){ .id = id, .adapter = "A" }, "{\"query\":\"n(type='t')\",\"limit\":5}", out, sizeof out));
		/* an equal write: no row; a bad actor or reason: refused, nothing written */
		CHECK(LG_OK == t_call(lg, LG_OP_JOB_SETTINGS_POST, &(lg_args_t){ .id = id, .actor = "eve" }, "{\"priority\":11}", out, sizeof out));
		for(const char *const *bad = (const char *const[]){ "", "a\tb", "a\x01", NULL }; *bad; bad++){
			CHECK(LG_E_BAD_ARG == t_call(lg, LG_OP_JOB_SETTINGS_POST, &(lg_args_t){ .id = id, .actor = *bad }, "{\"team\":\"z\"}", out, sizeof out));
			CHECK(LG_E_BAD_ARG == t_call(lg, LG_OP_JOB_SETTINGS_POST, &(lg_args_t){ .id = id, .reason = *bad }, "{\"team\":\"z\"}", out, sizeof out));
		}
		char longer[LG_USER_MAX + 2], reason[LG_CHANGE_REASON_MAX + 2];
		memset(longer, 'a', sizeof longer - 1);
		longer[sizeof longer - 1] = 0;
		memset(reason, 'r', sizeof reason - 1);
		reason[sizeof reason - 1] = 0;
		CHECK(LG_E_BAD_ARG == t_call(lg, LG_OP_JOB_SETTINGS_POST, &(lg_args_t){ .id = id, .reason = reason }, "{\"team\":\"z\"}", out, sizeof out));
		CHECK(LG_E_BAD_ARG == t_call(lg, LG_OP_JOB_SETTINGS_POST, &(lg_args_t){ .id = id, .actor = longer }, "{\"team\":\"z\"}", out, sizeof out));
		/* a user is held to what an actor may be, on any route, so a user's write never goes unnamed */
		lg_creds_t big = { .user = longer, .ulen = LG_USER_MAX + 1 }, ctl = { .user = "a\tb", .ulen = 3 };
		const void *roles[] = { "ok", longer };
		size_t rlens[] = { 2, LG_ROLE_MAX + 1 };
		lg_creds_t role = { .user = "ann", .ulen = 3, .roles = roles, .rlens = rlens, .nroles = 2 };
		CHECK(LG_E_BAD_ARG == t_call(lg, LG_OP_CHANGES, &(lg_args_t){ .id = id, .creds = &role }, NULL, out, sizeof out));
		rlens[1] = 0;
		CHECK(LG_E_BAD_ARG == t_call(lg, LG_OP_CHANGES, &(lg_args_t){ .id = id, .creds = &role }, NULL, out, sizeof out));
		CHECK(LG_E_BAD_ARG == t_call(lg, LG_OP_JOB_SETTINGS_POST, &(lg_args_t){ .id = id, .creds = &big }, "{\"team\":\"z\"}", out, sizeof out));
		CHECK(LG_E_BAD_ARG == t_call(lg, LG_OP_CHANGES, &(lg_args_t){ .id = id, .creds = &ctl }, NULL, out, sizeof out));
		longer[LG_USER_MAX] = 0;
		reason[LG_CHANGE_REASON_MAX] = 0;
		CHECK(LG_OK == t_call(lg, LG_OP_JOB_SETTINGS_POST, &(lg_args_t){ .id = id, .actor = longer, .reason = reason }, "{\"team\":\"z\"}", out, sizeof out));

		CHECK(LG_OK == t_call(lg, LG_OP_CHANGES, &(lg_args_t){ .id = id }, NULL, out, sizeof out));
		CHECK(count_of("{\"txn\":") == 5);
		CHECK(strstr(out, "{\"txn\":1,") && strstr(out, "\"actor\":\"ops\",\"reason\":\"set up\",\"changes\":{\"roles\":{\"ann\":{\"new\":[\"owner\"]}},"
		                  "\"enabled\":{\"new\":true},\"priority\":{\"new\":10},\"config\":{\"team\":{\"new\":\"x\"}},\"adapters\":{\"A\":{\"query\":{\"new\":\"n()\"},"
		                  "\"flows\":{\"n()\":{\"filter\":{\"new\":\"\"},\"limit\":{\"new\":200},")); /* an object added whole: member by member */
		CHECK(strstr(out, "{\"txn\":2,") && strstr(out, "\"actor\":\"ann\",\"changes\":{\"paused\":{\"new\":true}}}"));
		CHECK(strstr(out, "\"actor\":\"ann\",\"reason\":\"carl too\",\"changes\":{\"roles\":{\"carl\":{\"new\":[\"viewer\"]}},\"priority\":{\"old\":10,\"new\":11},"
		                  "\"config\":{\"team\":{\"old\":\"x\"}}}}"));
		CHECK(strstr(out, "\"changes\":{\"adapters\":{\"A\":{\"query\":{\"old\":\"n()\",\"new\":\"n(type='t')\"},\"flows\":{\"n()\":{\"autotask\":{\"old\":true,\"new\":false}},"
		                  "\"n(type='t')\":{\"filter\":{\"new\":\"\"},\"limit\":{\"new\":5},"));
		CHECK(!strstr(out, "\"actor\":\"eve\"") && !strstr(out, "\"actor\":\"bob\"") && strstr(out, "\"actor\":\"aaaa"));

		/* the route's own filters */
		CHECK(LG_OK == t_call(lg, LG_OP_CHANGES, &(lg_args_t){ .id = id, .change_keys = (const char *const[]){ "paused", "adapters", NULL } }, NULL, out, sizeof out));
		CHECK(count_of("{\"txn\":") == 3);
		CHECK(LG_OK == t_call(lg, LG_OP_CHANGES, &(lg_args_t){ .id = id, .change_actors = (const char *const[]){ "bob", "ann", NULL } }, NULL, out, sizeof out));
		CHECK(count_of("{\"txn\":") == 2);
		CHECK(LG_OK == t_call(lg, LG_OP_CHANGES, &(lg_args_t){ .id = id, .limit = 2 }, NULL, out, sizeof out));
		CHECK(count_of("{\"txn\":") == 2 && strstr(out, "\"more\":true") && strstr(out, "\"cursor\":\"2\""));
		CHECK(LG_OK == t_call(lg, LG_OP_CHANGES, &(lg_args_t){ .id = id, .cursor = "2" }, NULL, out, sizeof out));
		CHECK(count_of("{\"txn\":") == 3 && !strstr(out, "{\"txn\":2,"));
		CHECK(LG_E_BAD_ARG == t_call(lg, LG_OP_CHANGES, &(lg_args_t){ .id = id, .change_keys = (const char *const[]){ "$roles", NULL } }, NULL, out, sizeof out));
		CHECK(LG_E_BAD_ARG == t_call(lg, LG_OP_CHANGES, &(lg_args_t){ .id = id, .cursor = "x" }, NULL, out, sizeof out));
		/* scoped like any job read: a user without a role on the job does not find it */
		lg_creds_t dan = { .user = "dan", .ulen = 3 };
		CHECK(LG_E_NOT_FOUND == t_call(lg, LG_OP_CHANGES, &(lg_args_t){ .id = id, .creds = &dan }, NULL, out, sizeof out));

		/* an initial clone carries the rows of what it copies (txn 1, up to the boundary) and adds its own for the settings it takes */
		CHECK(LG_OK == t_call(lg, LG_OP_JOB_CLONE, &(lg_args_t){ .id = id, .actor = "cloner", .reason = "a copy" }, NULL, out, sizeof out));
		t_id_of(out, cl);
		CHECK(LG_OK == t_call(lg, LG_OP_CHANGES, &(lg_args_t){ .id = cl }, NULL, out, sizeof out));
		CHECK(count_of("{\"txn\":") == 2 && strstr(out, "{\"txn\":1,") && strstr(out, "\"actor\":\"ops\",\"reason\":\"set up\""));
		CHECK(strstr(out, "{\"txn\":2,") && strstr(out, "\"actor\":\"cloner\",\"reason\":\"a copy\""));
		CHECK(LG_OK == t_call(lg, LG_OP_JOB_DELETE, &(lg_args_t){ .id = cl }, NULL, out, sizeof out));
		/* a query clone: its settings go in with the overlay, one row */
		CHECK(LG_OK == t_call(lg, LG_OP_JOB_CLONE, &(lg_args_t){ .id = id, .clone_query = 1, .query = "n()", .actor = "q" }, NULL, out, sizeof out));
		t_id_of(out, cl);
		CHECK(LG_OK == t_call(lg, LG_OP_CHANGES, &(lg_args_t){ .id = cl }, NULL, out, sizeof out));
		CHECK(count_of("{\"txn\":") == 1 && strstr(out, "\"actor\":\"q\""));
		CHECK(LG_OK == t_call(lg, LG_OP_JOB_DELETE, &(lg_args_t){ .id = cl }, NULL, out, sizeof out));
		CHECK(LG_OK == t_call(lg, LG_OP_JOB_DELETE, &(lg_args_t){ .id = id }, NULL, out, sizeof out));
	}

	/* ---- the roles a scoped write was made under: those the request named that the user held when it began */
	{
		char id[LG_JOB_ID_MAX + 1], cl[LG_JOB_ID_MAX + 1];
		CHECK(LG_OK == t_call(lg, LG_OP_JOB_CREATE, &(lg_args_t){ 0 }, "{\"config\":{\"roles\":{\"ann\":[\"editor\",\"owner\"],\"bob\":[\"viewer\"]}}}", out, sizeof out));
		t_id_of(out, id);
		/* named: owner (held), admin (not), editor (held), owner again: the row has owner and editor, in the order named */
		const void *named[] = { "owner", "admin", "editor", "owner" };
		const size_t nlens[] = { 5, 5, 6, 5 };
		lg_creds_t ann = { .user = "ann", .ulen = 3, .roles = named, .rlens = nlens, .nroles = 4 };
		CHECK(LG_OK == t_call(lg, LG_OP_JOB_SETTINGS_POST, &(lg_args_t){ .id = id, .creds = &ann, .reason = "as owner" }, "{\"priority\":7}", out, sizeof out));
		/* no role named: the check asked only for some role, so the row names none ($roles has what the user held) */
		lg_creds_t bob = { .user = "bob", .ulen = 3 };
		CHECK(LG_OK == t_call(lg, LG_OP_JOB_SETTINGS_POST, &(lg_args_t){ .id = id, .creds = &bob }, "{\"priority\":8}", out, sizeof out));
		/* a write that takes ann's owner role away still records it: the roles are read as the write begins */
		CHECK(LG_OK == t_call(lg, LG_OP_JOB_SETTINGS_POST, &(lg_args_t){ .id = id, .creds = &ann }, "{\"$delete\":[[\"roles\",\"ann\",\"owner\"]]}", out, sizeof out));
		CHECK(LG_OK == t_call(lg, LG_OP_CHANGES, &(lg_args_t){ .id = id }, NULL, out, sizeof out));
		CHECK(count_of("{\"txn\":") == 4 && count_of("\"roles\":[\"owner\",\"editor\"]") == 2);
		CHECK(strstr(out, "\"actor\":\"ann\",\"roles\":[\"owner\",\"editor\"],\"reason\":\"as owner\",\"changes\":{\"priority\":"));
		CHECK(strstr(out, "\"actor\":\"bob\",\"changes\":"));
		CHECK(LG_OK == t_call(lg, LG_OP_CHANGES, &(lg_args_t){ .id = id, .change_roles = (const char *const[]){ "editor", NULL } }, NULL, out, sizeof out));
		CHECK(count_of("{\"txn\":") == 2);
		CHECK(LG_OK == t_call(lg, LG_OP_CHANGES, &(lg_args_t){ .id = id, .change_roles = (const char *const[]){ "admin", "viewer", NULL } }, NULL, out, sizeof out));
		CHECK(count_of("{\"txn\":") == 0);
		/* more roles than a row holds: refused */
		const void *many[LG_CHANGE_ROLES_MAX + 1];
		size_t mlens[LG_CHANGE_ROLES_MAX + 1];
		for(size_t i = 0; i <= LG_CHANGE_ROLES_MAX; i++)
			many[i] = "editor", mlens[i] = 6;
		lg_creds_t lots = { .user = "ann", .ulen = 3, .roles = many, .rlens = mlens, .nroles = LG_CHANGE_ROLES_MAX + 1 };
		CHECK(LG_E_BAD_ARG == t_call(lg, LG_OP_JOB_SETTINGS_POST, &(lg_args_t){ .id = id, .creds = &lots }, "{\"priority\":9}", out, sizeof out));
		/* dump and restore carry the roles */
		round_trip(id);
		/* a clone's row names the roles held on the source */
		const void *ed[] = { "editor" };
		const size_t edl[] = { 6 };
		lg_creds_t ann_ed = { .user = "ann", .ulen = 3, .roles = ed, .rlens = edl, .nroles = 1 };
		CHECK(LG_OK == t_call(lg, LG_OP_JOB_CLONE, &(lg_args_t){ .id = id, .creds = &ann_ed }, NULL, out, sizeof out));
		t_id_of(out, cl);
		CHECK(LG_OK == t_call(lg, LG_OP_CHANGES, &(lg_args_t){ .id = cl }, NULL, out, sizeof out));
		CHECK(strstr(out, "\"actor\":\"ann\",\"roles\":[\"editor\"],"));
		CHECK(LG_OK == t_call(lg, LG_OP_JOB_DELETE, &(lg_args_t){ .id = cl }, NULL, out, sizeof out));
		/* a row naming a role id never given out is corrupt, to a listing filtered by role as to any other */
		{
			lg_graph_t g;
			CHECK(LG_OK == lg_job_open(lg, id, 0, NULL, NULL, &g));
			lg_graph_txn_t t = t_begin(g, NULL, 0);
			uint8_t k[VINT_MAX];
			const uint8_t row[4] = { LG_GRAPH_SYS_F_PRIORITY, 0, 1, 99 }; /* flags, no actor, one role: id 99 */
			CHECK(tput(t, LG_GRAPH_TBL_CHANGE, k, vint_put(k, 2), row, sizeof row));
			const lg_change_sel_t by_role = { .roles = (const char *const[]){ "editor", NULL } };
			for(int f = 0; f < 2; f++){
				lg_jbuf_t b = { 0 };
				size_t n;
				int m;
				uint64_t last;
				CHECK(LG_E_CORRUPT == lg_change_list(t, 0, 0, f ? &by_role : NULL, &b, &n, &m, &last));
				free(b.p);
			}
			lg_graph_txn_abort(t);
			lg_graph_close(g);
		}
		CHECK(LG_OK == t_call(lg, LG_OP_JOB_DELETE, &(lg_args_t){ .id = id }, NULL, out, sizeof out));
	}

	/* ---- a restore rebuilds every row, however the log wrote the setting: a deletion or a splice as well as a whole value */
	{
		char id[LG_JOB_ID_MAX + 1], cl[LG_JOB_ID_MAX + 1], body[1024];
		snprintf(body, sizeof body, "{\"config\":{\"roles\":{\"ann\":[\"owner\"]},\"big\":{\"n\":1,\"pad\":\"%0600d\"}}}", 0);
		CHECK(LG_OK == t_call(lg, LG_OP_JOB_CREATE, &(lg_args_t){ 0 }, body, out, sizeof out));
		t_id_of(out, id);
		/* a small change to a big value is stored as a splice of $config */
		CHECK(LG_OK == t_call(lg, LG_OP_JOB_SETTINGS_POST, &(lg_args_t){ .id = id, .actor = "ops" }, "{\"big\":{\"n\":2}}", out, sizeof out));
		CHECK(LG_OK == t_call(lg, LG_OP_CHANGES, &(lg_args_t){ .id = id, .cursor = "1" }, NULL, out, sizeof out));
		CHECK(count_of("{\"txn\":") == 1 && strstr(out, "\"changes\":{\"config\":{\"big\":{\"old\":{\"n\":1,") && strstr(out, "\"new\":{\"n\":2,"));
		round_trip(id);
		/* an initial clone without roles drops the copied settings with deletions, then writes its own */
		CHECK(LG_OK == t_call(lg, LG_OP_JOB_CLONE, &(lg_args_t){ .id = id, .no_roles = 1 }, NULL, out, sizeof out));
		t_id_of(out, cl);
		round_trip(cl);
		CHECK(LG_OK == t_call(lg, LG_OP_JOB_DELETE, &(lg_args_t){ .id = cl }, NULL, out, sizeof out));
		CHECK(LG_OK == t_call(lg, LG_OP_JOB_DELETE, &(lg_args_t){ .id = id }, NULL, out, sizeof out));
	}

	/* a cursor at the last id there can be lists nothing, rather than wrapping to the start */
	{
		char id[LG_JOB_ID_MAX + 1];
		CHECK(LG_OK == t_call(lg, LG_OP_JOB_CREATE, &(lg_args_t){ 0 }, "{}", out, sizeof out));
		t_id_of(out, id);
		CHECK(rows(id, UINT64_MAX, 0, NULL, NULL) == 0);
		CHECK(LG_OK == t_call(lg, LG_OP_CHANGES, &(lg_args_t){ .id = id, .cursor = "18446744073709551615" }, NULL, out, sizeof out));
		CHECK(!strstr(out, "{\"txn\":"));
		for(const char *const *bad = (const char *const[]){ " 1", " -1", "-1", "+1", "1 ", "18446744073709551616", NULL }; *bad; bad++){
			CHECK(LG_E_BAD_ARG == t_call(lg, LG_OP_CHANGES, &(lg_args_t){ .id = id, .cursor = *bad }, NULL, out, sizeof out));
			CHECK(LG_E_BAD_ARG == t_call(lg, LG_OP_AUDIT, &(lg_args_t){ .id = id, .cursor = *bad }, NULL, out, sizeof out));
			CHECK(LG_E_BAD_ARG == t_call(lg, LG_OP_CLAIMS, &(lg_args_t){ .id = id, .cursor = *bad }, NULL, out, sizeof out));
		}
		CHECK(LG_OK == t_call(lg, LG_OP_AUDIT, &(lg_args_t){ .id = id, .cursor = "18446744073709551615" }, NULL, out, sizeof out));
		CHECK(LG_OK == t_call(lg, LG_OP_CLAIMS, &(lg_args_t){ .id = id, .cursor = "18446744073709551615" }, NULL, out, sizeof out));
		CHECK(LG_OK == t_call(lg, LG_OP_JOB_DELETE, &(lg_args_t){ .id = id }, NULL, out, sizeof out));
	}

	lg_free(lg);
	t_rmtree(dir);
	puts("change ok");
	return 0;
}
