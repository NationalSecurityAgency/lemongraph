# Deploying behind a middleware

> If you only read this: `lgd` has no authentication or TLS, so put a gateway in front of users that authenticates them, decides which jobs they may see, and forwards only the routes they should reach. The middleware knows which adapters are available and configures the appropriate flows on each job; `lgd` does not discover adapters. Adapters can connect directly on a private network or through an authenticated adapter-facing gateway. Keep `lgd` reachable only from trusted callers, over a unix socket, localhost or a restricted private network. Going deeper: [SECURITY.md](SECURITY.md) for the trust model, [OPERATIONS.md](OPERATIONS.md) for running it.

`lgd` is meant to sit behind a service you control: your own application server, an API gateway or a reverse proxy with some logic in it. That service (the *middleware*) authenticates callers, decides which jobs they may see, and forwards a narrow set of requests to `lgd`, naming the caller in `user` and `role` so that `lgd` can check the job's access list. It also chooses which of the available adapters to configure on each job. `lgd` itself has no users, sessions, passwords or TLS. This page is the practical side. The threat model and the rules `lgd` relies on are in [SECURITY.md](SECURITY.md); read that first, and do not skip it.

```
 end users ──▶ middleware (auth, TLS, rate limits, user/role mapping) ──▶ lgd ◀── adapters
                                                                          │
                                                                    --dir (job files)
```

## Listening

- Default: `127.0.0.1:8000`. Fine for a middleware on the same host.
- The default `./lg-data` is created 0770 narrowed by the umask; a real deployment names its directory with `--dir` and sets the permissions it wants.
- A unix socket is better on one host: `--listen unix:/run/lg/lgd.sock --socket-mode 0660 --allow-uid 1001`. `--allow-uid` and `--allow-gid` (repeatable) check the connecting process (`SO_PEERCRED` on Linux, `getpeereid` on macOS and the BSDs), so only the middleware's account can connect, whatever the file permissions.
- Over TCP to another host, restrict the port with a firewall or network policy; lgd cannot check TCP peers. Terminate TLS in front of it: lgd speaks plain HTTP/1.1 and HTTP/1.0. HTTP/1.0 requests close after one response; streamed replies use the close to delimit the body, not chunked encoding, and response compression is off.
- `--listen fd:N` takes an already-bound socket from a supervisor (systemd socket activation, for instance).
- Run it as an unprivileged account that owns only `--dir`.

## Which routes to expose

Every operation in `/openapi.json` carries `x-lg-audience`: `client`, `middleware` or `system`. The paths follow the tiers, so the gateway rule is one prefix each: forward `/lg/job/…` to users, and never `/lg/manage/…` or `/lg/adapter/…`. The rule, and every route in each tier, are in [SECURITY.md](SECURITY.md#which-routes-to-expose).

| Tier | Who calls it | Typical handling |
|---|---|---|
| `client` (`/lg/job/…`) | End users, through you | Proxy, always adding `user` (and `role` where a route needs a specific one), and pin a `limit` on `/query`. Nothing here adds to a job or makes new work: a user's data write or inject goes through you, to `/lg/manage`. |
| `middleware` (`/lg/manage/…`) | Your service, on its own behalf | Create, configure, clone, delete, dump and restore jobs; write meta and flows; read and write config; `/lg/manage/usage`, and `/lg/status` (outside the prefix). Call these unscoped (no `user`) or add one when you want lgd to enforce access on a user's behalf; `/lg/manage/usage` and `/lg/status` take no `user`. |
| `system` (`/lg/adapter/…`) | Adapters | Never forwarded to end users. Trusted adapters connect directly over a private network or through an authenticated gateway. |

Beyond the prefixes:

- `lgd` does not run adapter processes. The middleware may start or scale multiple instances as work changes, or a separate supervisor or orchestrator may manage them. Instances claiming under the same adapter name draw from that name's work across jobs.
- `GET /lg/manage/usage` goes to an admin dashboard only: it is instance-wide.
- `/openapi.json`, `/docs/`, the web UI at `/inspect/`, `/admin/` and `/audit/` and the landing page at `/` have no access checks: run with `--serve none` (or list only the pages you want, `--serve docs`) unless you want them reachable. For a caller who may look at `/admin/` but not change anything, refuse the write routes and add `X-LG-UI-Read-Only: true` to responses so the page grays out its controls ([UI.md](UI.md)).

## Creating and configuring jobs

- Under `/lg/manage/` the middleware creates jobs with the roles the user should have, configures flows, decides priorities, enables, disables and deletes. A deletion with a retention policy can be the middleware revoking the user's roles instead.
- The middleware also chooses each job's node and edge primary key fields when it creates the job, if its data needs something other than the default `type` and `value` (edge `value` may be null). Send `keys` in `POST /lg/manage/job` or `PUT /lg/manage/job/{job}`; when omitted, lgd uses the defaults. The schema is fixed for the life of the job, so decide before ingesting data ([Key schema](FORMAT.md#key-schema), [Choosing a key schema](OPERATIONS.md#choosing-a-key-schema)).
- Per-job adapter configuration is the middleware's too. It knows the adapter pool, so it chooses each flow's query and merges any user-tunable settings into `meta` or `config` under keys it picked (adapters ask for those keys at claim time; see [ADAPTERS.md](ADAPTERS.md)).

## Users and roles

A job's `config.roles` is `{user: [role, ...]}`. Put the people who may use a job in it when the middleware creates the job:

```sh
curl -X POST $LG/lg/manage/job -H 'content-type: application/json' \
  -d '{"nodes":[...],"config":{"enabled":true,"roles":{"alice":["owner"],"bob":["viewer"]}}}'
```

Then, per request, forward the authenticated identity:

```
GET /lg/job/<job>/status?user=alice
GET /lg/job/<job>/query?user=bob&role=owner&query=...
```

How `lgd` checks them (a job the caller may not open is a `404`, lists show only the caller's jobs, `user` and `role` come from the query string only) is in [SECURITY.md](SECURITY.md#how-users-and-roles-help). What to do with them:

- Separate read from write with `role`. With no `role` the user needs any role on the job; with `role` they need one of those, so map the read-only routes to `role=viewer&role=owner` and the write routes to `role=owner`.
- Roles merge by union, so `config.roles` only adds. To take access away post a config `$delete` (`{"$delete": [["roles", "alice", "reader"]]}`, or `["roles", "alice"]` for every role of that user). It applies to the next request that opens the job; a request already open (a long stream, say) runs to its end.
- A role-holder who may call the full `POST /lg/manage/job/<job>` can edit the roles map. Pass a user's data write to `POST /lg/manage/job/<job>/data` instead, after your checks and with their `user`; it takes `chains`, `nodes` and `edges` and nothing else.

## Strip, pin and suppress

The middleware must, on every request it forwards:

1. **Remove** any `user` and `role` the caller sent, then add its own. A single-valued name repeated in the query is a 400, so sloppy appends are caught rather than silently accepted.
2. **Pin** anything it does not want the caller to choose. The query string wins over a JSON body and an empty value unsets the field, so `&limit=100` caps a query, with no body parsing. See [Pinning and suppressing parameters](SECURITY.md#pinning-and-suppressing-parameters) for the recipes.
3. **Not forward** `/lg/adapter/…` or `/lg/manage/…`, and of `/lg/job/…` only what the deployment offers.

Unknown parameter names are a 400 on every route, so a typo in a pin fails loudly.

## Caching and compression

- Every API response carries `Cache-Control: no-store`, errors included. Do not cache lgd responses in the middleware and do not override the header. Only the static assets are cacheable, with `ETag` validators; [SECURITY.md](SECURITY.md) lists them.
- Responses are gzip/deflate-compressed when the caller sends `Accept-Encoding`. If the middleware compresses for its own clients, send `Accept-Encoding: identity` to lgd on the internal hop, or let lgd compress and pass the encoding through.
- Streamed answers (queries, export, dump, large lists) are chunked. Pass chunked bodies through without buffering; buffering a long stream holds a read transaction open for as long as you hold the data.

## Limits to set deliberately

Defaults are in the [flags table](OPERATIONS.md#flags); this is which ones to decide on purpose.

| Flag | What to think about |
|---|---|
| `--max-body` | The largest request body, after decompression. Size it to your largest legitimate ingest. |
| `--max-restore` | Limit of JSON text for job restore and import, both `middleware` routes; lower it if you only restore small jobs. |
| `--max-depth` | JSON nesting (at most 128). |
| `--spool-at` | Bodies larger than this many bytes spool to a temp file (in `$TMPDIR`, `/tmp` if unset) instead of memory; raise it only if the temp directory is slow. |
| `--query-budget`, `--query-deadline` | The main protection against a runaway or hostile query: entities examined, and wall-clock time, before it stops with `LIMIT` (422). Lower both on a client-facing instance; a limit hit is logged with the flag to change ([OPERATIONS.md](OPERATIONS.md#limit-reports)). |
| `--max-requests` | Requests per keep-alive connection. A client's pool reconnects after it; `0` removes the limit. |
| `--max-job-size` | A cap on one job file. A write past it is 507 `FULL`; set it if one runaway job must not fill the disk. |
| `--conns` | One forked child per connection, and a long poll holds its connection: size it above every adapter that waits plus the middleware's pool. At the cap a new connection gets `503` with `Retry-After: 1`. How shedding and waiting work: [OPERATIONS.md](OPERATIONS.md#connections-and-long-polling). |
| `--max-wait` | The longest a long poll (`wait=` on a delta or a claim) is held. A proxy's read timeout in front of `lgd` must be longer; `0` turns long polling off for the whole server. |
| `--idle`, `--header-timeout` | Keep-alive idle time and time to complete headers. |

CORS is off unless you pass `--cors-origin`; it is a browser convenience, never access control. If a middleware or proxy adds large headers or cookies, the header and URL limits (431 and 414) are [build settings](OPERATIONS.md#build-settings).

### Keep a small pool of connections

Talk to lgd through a bounded pool of long-lived keep-alive connections rather than one connection per request. Every connection is a forked child that runs its setup before the first request, so a reused connection skips the fork and the setup, and `--conns` stays a deployment size instead of following your traffic.

- A connection serves one request at a time. Streamed exports, long queries and anything that waits hold their connection for the whole call, so size the pool above the number of long calls you expect at once, or give them a small pool of their own so short requests never queue behind them.
- Connections end: after `--idle` seconds, after 1000 requests, and when the server is under pressure and asks an idle one to leave. The pool must reconnect without the application noticing.
- Retry a request that failed on a reused connection, or that got `503`, only if repeating it is safe. A write that was already on the wire when the connection closed may or may not have been applied. A `503` is always safe to retry after `Retry-After`: nothing was served.
- Adapters that poll for work should hold one connection each (or share a small pool), not open one per poll, and should let the claim wait (see [ADAPTERS.md](ADAPTERS.md#claim); an empty claim holds 5 seconds by default); a held request ends after at most `--max-wait` seconds (15 by default), so a proxy's idle or read timeout in front of `lgd` must be longer than the longest wait clients ask for. `--max-wait 0` turns long polling off for the whole server.

## Running it

- Large-property updates use splices and periodic checkpoints rather than logging the whole value on every change; see [Property churn](OPERATIONS.md#property-churn-what-rewriting-a-large-value-costs) for the remaining costs.
- Run lgd under a supervisor. SIGTERM stops accepting, lets in-flight requests finish for about 5 seconds, then stops the rest; the flush helper drains first. See [OPERATIONS.md](OPERATIONS.md).
- To keep job files unreadable off the machine (a stolen disk, a backup), turn on [encryption at rest](OPERATIONS.md#encryption-at-rest): a cipher plugin and a key file only `lgd`'s account can read. A directory is all encrypted or all plain, and it costs throughput (see [PERFORMANCE.md](PERFORMANCE.md#encryption)); an encrypted `lgd` writes no core files.
- Give `--dir` its own filesystem or quota, and watch free space with `GET /lg/manage/usage`; writes fail when it runs out.
- Probe liveness with `GET /lg/status` (cheap, unscoped).
- Adapters can connect directly on a private network or through an authenticated gateway. Adapter routes are unscoped across jobs, so a gateway can restrict each adapter farm to its own name ([SECURITY.md](SECURITY.md#what-lgd-trusts)).
