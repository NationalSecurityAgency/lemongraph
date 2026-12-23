/* The macOS HTTP master needs no registry: a killed writer releases its OFD lock without retiring any holder. */
#ifdef __APPLE__
#include <errno.h>
#include <poll.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

#include "http.h"
#include "job.h"
#include "check.h"
#include "tmphelp.h"

typedef struct { const char *dir; int notify; } ctx_t;
typedef struct { pid_t pid; char op; } ready_t;

static int request(http_req_t *req, http_resp_t *resp, void *ud, char op){
	ctx_t *c = ud;
	lg_t *lg = lg_new();
	if(!lg || lg_set_dir(lg, c->dir)) return 500;
	lg_graph_t g = NULL;
	int writer = op == 'w' || op == 't';
	if(lg_job_open(lg, http_req_param(req, "job"), writer ? 0 : LG_RDONLY, NULL, NULL, &g)) return 500;
	lg_graph_txn_t txn = NULL;
	if(writer && lg_graph_txn_begin(g, NULL, 0, &txn)) return 500;
	ready_t event = { getpid(), op };
	if(write(c->notify, &event, sizeof event) != sizeof event) return 500;
	if(op != 't') for(;;) pause(); /* the master must eventually reap or kill us */
	lg_graph_txn_abort(txn);
	lg_graph_close(g);
	lg_free(lg);
	return http_resp_send(resp, "ok", 2);
}
static int hold(http_req_t *r, http_resp_t *p, void *ud){ return request(r, p, ud, 'h'); }
static int die(http_req_t *r, http_resp_t *p, void *ud){ return request(r, p, ud, 'w'); }
static int try_write(http_req_t *r, http_resp_t *p, void *ud){ return request(r, p, ud, 't'); }

static void make_job(const char *dir, const char *id){
	lg_t *lg = lg_new(); CHECK(lg && !lg_set_dir(lg, dir));
	lg_job_new_t *nj; CHECK(!lg_job_new(lg, id, NULL, &nj));
	CHECK(!lg_job_publish(nj, NULL));
	lg_free(lg);
}

static int connect_to(const char *sock){
	for(int i = 0; i < 100; i++){
		int fd = socket(AF_UNIX, SOCK_STREAM, 0); CHECK(fd >= 0);
		struct sockaddr_un sa = { .sun_family = AF_UNIX };
		snprintf(sa.sun_path, sizeof sa.sun_path, "%s", sock);
		if(!connect(fd, (struct sockaddr *)&sa, sizeof sa)) return fd;
		close(fd);
		struct timespec pause = { 0, 20000000 }; nanosleep(&pause, NULL);
	}
	return -1;
}

static int send_request(const char *sock, const char *op, const char *id){
	int fd = connect_to(sock); CHECK(fd >= 0);
	char req[256];
	int n = snprintf(req, sizeof req, "GET /%s/%s HTTP/1.1\r\nHost: localhost\r\n\r\n", op, id);
	CHECK(write(fd, req, (size_t)n) == n);
	return fd;
}

static ready_t next_ready(int fd){
	struct pollfd p = { fd, POLLIN, 0 };
	CHECK(poll(&p, 1, 12000) == 1);
	ready_t e;
	CHECK(read(fd, &e, sizeof e) == sizeof e);
	return e;
}

int main(void){
	char dir[256], sock[384];
	snprintf(dir, sizeof dir, "%s/lg-mac-pool-XXXXXX", getenv("LG_TEST_TMP") ? getenv("LG_TEST_TMP") : "/tmp");
	t_tmpdir(dir);
	snprintf(sock, sizeof sock, "%s/sock", dir);
	const char *a = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa";
	const char *b = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb";
	make_job(dir, a); make_job(dir, b);
	int ev[2]; CHECK(!pipe(ev));
	pid_t master = fork(); CHECK(master >= 0);
	if(!master){
		close(ev[0]);
		ctx_t c = { dir, ev[1] };
		http_route_t routes[] = {
			{ .method = "GET", .pattern = "/hold/<job>", .fn = hold, .ud = &c },
			{ .method = "GET", .pattern = "/die/<job>", .fn = die, .ud = &c },
			{ .method = "GET", .pattern = "/try/<job>", .fn = try_write, .ud = &c },
		};
		char addr[400]; snprintf(addr, sizeof addr, "unix:%s", sock);
		http_cfg_t cfg;
		http_cfg_defaults(&cfg);
		cfg.listen = addr; cfg.routes = routes; cfg.nroutes = sizeof routes / sizeof routes[0];
		cfg.max_conns = 5; cfg.grace_ms = 300; cfg.ud = &c;
		int rc = http_serve(&cfg);
		_exit(rc ? 3 : 0);
	}
	close(ev[1]);
	int a_fd = send_request(sock, "hold", a);
	ready_t same = next_ready(ev[0]); CHECK(same.op == 'h');
	int b_fd = send_request(sock, "hold", b);
	ready_t other = next_ready(ev[0]); CHECK(other.op == 'h' && other.pid != same.pid);
	int die_fd = send_request(sock, "die", a);
	ready_t writer = next_ready(ev[0]); CHECK(writer.op == 'w' && writer.pid != same.pid);
	CHECK(!kill(writer.pid, SIGKILL));
	/* The next writer must finish while the surviving same-job holder stays open. */
	int try_fd = send_request(sock, "try", a);
	ready_t next = next_ready(ev[0]); CHECK(next.op == 't' && next.pid != writer.pid);
	struct pollfd p = { try_fd, POLLIN, 0 }; CHECK(poll(&p, 1, 12000) == 1);
	char buf[256]; ssize_t n = read(try_fd, buf, sizeof buf - 1); CHECK(n > 0);
	buf[n] = 0; CHECK(strstr(buf, "HTTP/1.1 200"));
	CHECK(!kill(same.pid, 0) && !kill(other.pid, 0));
	struct pollfd held[] = { { a_fd, POLLIN | POLLHUP, 0 }, { b_fd, POLLIN | POLLHUP, 0 } };
	CHECK(poll(held, 2, 0) == 0); /* neither holder's HTTP request was interrupted */
	close(a_fd); close(b_fd); close(die_fd); close(try_fd); close(ev[0]);
	CHECK(!kill(master, SIGTERM));
	int st; CHECK(waitpid(master, &st, 0) == master && WIFEXITED(st) && WEXITSTATUS(st) == 0);
	t_rmtree(dir);
	puts("mac_pool ok");
	return 0;
}
#else
#include <stdio.h>
int main(void){ puts("mac_pool skipped: non-macOS"); return 0; }
#endif
