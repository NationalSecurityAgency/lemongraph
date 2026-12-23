# Security model

> If you only read this: `lgd` trusts whoever can reach it, so never expose it directly. A gateway in front of users does authentication, TLS and rate limiting, maps their identities to `user` and `role` parameters and strips anything it should not pass on. Trusted adapters connect privately or through their own authenticated gateway, without `user` or `role`. The sections below say exactly which routes and parameters need that care. Going deeper: [DEPLOYING.md](DEPLOYING.md) for how to set it up.

`lgd` is an application server for trusted callers, not an internet-facing service. It has no authentication, no TLS and no rate limiting. Keep user-facing access behind something that does those things, and direct adapter access on a restricted private path.

## Deployment rule

- Never expose `lgd` directly to untrusted networks or the public internet.
- Put a gateway in front of user-facing traffic (reverse proxy, API gateway or your own application server). It authenticates callers, terminates TLS, applies rate limits and decides which requests reach `lgd`. Adapters may connect directly on a private network or through an authenticated gateway.
- The default listen address is `127.0.0.1:8000`. Prefer a unix socket that only the gateway's account may connect to (`--allow-uid`/`--allow-gid` check the connecting process; see [Listening](DEPLOYING.md#listening)).
- If you listen on a TCP port that other hosts can reach, restrict it with a firewall or network policy. `lgd` has no peer check for TCP.

## What `lgd` trusts

Everything that reaches `lgd` is trusted, whether from a gateway or a directly connected adapter on a private network. In particular:

- The `user` and `role` query parameters are claims, not credentials. `lgd` does not verify them. The gateway must set them from the identity it authenticated, and must strip or overwrite any `user` or `role` the end caller supplied. If a caller can reach `lgd` directly, they can claim any user. A repeated `user` is a 400, so a copy the caller sent cannot win over the gateway's.
- The `actor` and `reason` parameters on the writes that can change a job setting (the job create and post, `/config`, `/adapters`, the pause, the clone) are recorded with the change and never checked ([AUDIT.md](AUDIT.md#settings-changes)). A request with a `user` records that user and ignores `actor`, so a gateway that pins `user` also pins who the record names, and the roles it records are the `role`s the request named that the user holds. Only an unscoped request names its actor with `actor`; keep those on the trusted path, as above.
- A `role` without a `user` is a 400, so a gateway that loses the `user` fails closed instead of running the request unscoped.
- A request with no `user` is unscoped: access checks are skipped entirely. Use unscoped requests only for trusted internal callers (workers, adapters, admin tooling), and keep those off the public path.
- **Adapter routes** (everything under `/lg/adapter/`) are system-level and unscoped by design; `user` or `role` on them is a 400.
  - They are the backlog, the claim, and an adapter's own tasks: reading one and reporting on it (`/lg/adapter/{adapter}/{job}/{task}` refuses another adapter's task). Adapters cannot delete tasks.
  - Adapters see every job, because the claim path round-robins across all jobs by priority and has no per-user view. They are managed by the instance owner; a tenant that needs its own adapters runs its own `lgd`.
  - Adapters may connect directly on a private network or through a gateway that authenticates them. Never forward `/lg/adapter/` to end users. An adapter-facing gateway can restrict each farm to its own `/lg/adapter/{adapter}/` routes (not the instance-wide `GET /lg/adapter` backlog); `lgd` does not authenticate the adapter identity.
  - An adapter reporting on a task can write any job `meta` key along with graph data, but not `config` (which holds roles) or adapter flows. Do not use adapter-writable meta as authority for access decisions; keep ownership used for authorization in the middleware's own store.
- **Task routes.** A user's bulk task update (`POST /lg/job/{job}/tasks`) only moves tasks to `retry` or `void` and leaves `active` ones alone. The full update and deletion are `/lg/manage/job/{job}/tasks`, and deletion is its own method (`DELETE`), so a gateway that refuses it there keeps every task. The per-job task and config routes are job routes like the others and honor `user`/`role`.
- `GET|POST /lg/job/query` (`client`) runs a query over many jobs, so a user can search all of their own. It is scoped like the job list: with a `user` only the jobs that user may open are searched (a `role` narrows it), and a request with no `user` searches every job, so the gateway must pin `user`; its cost follows the jobs it selects, bounded by one work budget and deadline per request.
- `GET /lg/manage/usage` (`middleware`) is unscoped like the other system data and refuses `user`/`role` (400), as `GET /lg/status` does: it reports instance-wide disk use, job and enabled counts, host load and memory, the `lgd` process tree's memory and CPU, and per-adapter claim and completion counts. It reveals adapter names and activity levels, never job contents; give it to an admin dashboard, not to end users.
- **Docs and UI pages** (`/openapi.json`, `/docs/`, `/inspect/`, `/admin/`, `/audit/`) are served without any checks. Where the interface should not be discoverable, leave them out of `--serve` (`--serve none` turns all four off), build with `DOCS=0` or `UI=0`, or block the paths at the gateway.
  - The UI only calls the API, with the `user` and `role` of its own page address, so it shows no more than the API does to that caller, and a gateway that pins `user`/`role` constrains it like any client. One exception: the admin view shows `/lg/manage/usage`, which reports instance-wide totals and adapter names even when the page is opened with `?user=`.
  - The admin view's job watcher can enable, disable, reprioritize and delete jobs, through `POST /lg/manage/job/{job}/config` and `DELETE /lg/manage/job/{job}`, and has no read-only mode of its own. Keep `/admin/` to administrators at the gateway, or refuse those writes there and add `X-LG-UI-Read-Only: true` to responses so the page disables its controls (a courtesy; the refusal is the protection, see [UI.md](UI.md)).
- The request parser is strict so that `lgd` and the gateway in front of it read a request the same way: lines end in CRLF, a control character (a bare CR or LF included) in a header value is a 400, and conflicting framing (`Content-Length` with `Transfer-Encoding`, or two different `Content-Length`s) is a 400. A head that uses bare LF line endings never completes; it is answered 408 at `--header-timeout` and the connection closed.
- Every API response carries `Cache-Control: no-store`, errors included, because responses reflect live job state. The gateway must not cache `lgd` responses or override that header. Only the static assets are cacheable: `/favicon.ico`, `/docs/`, `/openapi.json`, `/inspect/`, `/admin/`, `/audit/`, and the `/ui/*` scripts and stylesheets the UI pages load. They are served with validators (`ETag`; `If-None-Match` answers `304`) and, all but the favicon, `Cache-Control: no-cache`, so a browser checks them on each use. `/`, the route list, is `no-cache` without a validator.
- CORS is off unless `--cors-origin` is given. It is a browser convenience, not an access control. A wildcard origin cannot be combined with credentials.

## How users and roles help

Each job carries an access map, `{"<user>": ["<role>", ...]}`, stored in the reserved graph property `$roles` (see [FORMAT.md](FORMAT.md#reserved-graph-properties); clients cannot write `$` names, and the log keeps every change, for post-incident review by whoever has the job file). When a request names a `user`, `lgd` checks it before opening the job:

- With no `role` parameters, the user must hold at least one role on the job.
- With `role` parameters, the user must hold any one of the requested roles.
- A mismatch answers `404`, never `403`. A job the caller may not open is indistinguishable from one that does not exist.
- List and bulk-delete routes only see the jobs the caller may open. The job index holds a copy of each job's access map to preselect them quickly; every candidate is still opened with the check above, so a stale row can hide a job (until it is refreshed) but never grants access.
- User and role names cannot contain `:` (the access map rejects them with 400, and so does a clone's `roles`). A gateway `user` or `role` claim that contains one is not refused, but it can never match a stored entry: scoped requests from that user always answer `404`. Map such identities to a name without `:` in the gateway.

Users and roles are the seam between the authentication of a given environment and the enforcement inside lg. lg does not care how callers authenticate (SSO, mTLS, API keys, session cookies, an internal service identity). The middleware maps whatever mechanism the environment has onto users and roles, and lg enforces them per job and on the bulk endpoints (list, bulk delete).

This keeps the gateway simple. It authenticates the caller, maps them to a user name, and forwards `?user=<name>` (plus a `role` if the route needs a specific one). Per-job authorization lives with the data and is enforced in one place, instead of the gateway needing its own per-job rules. Read-only roles can be separated from write roles by having the gateway request the appropriate `role` per route.

## Pinning and suppressing parameters

Parameters can come from the query string or, on `POST .../query` and the adapter claim, from a JSON body. The rule that matters to a gateway: the query string wins, and a query parameter with an empty value (`?limit=` or a bare `?limit`) unsets the field and makes `lgd` ignore the body for it. A gateway can read and write query strings without parsing bodies, so it can still override or remove any field the caller put in a body.

Examples (the gateway sets the name in the forwarded query string; it must first remove any copy of that name the caller sent in their own query string, because a single-valued name repeated in the query is a 400):

- Pin a clamp: forward `POST /lg/job/<job>/query?user=alice&limit=100`. A body asking for `"limit": 100000` is ignored for `limit`. Pin the query text the same way (`&query=...`) to expose only fixed queries. Without a limit a query answer holds every match, streamed under one read transaction for as long as the client takes to read it (up to `--query-max-time`), so a slow client can keep old database pages pinned and let the job file grow; pin a limit on client routes unless you trust the caller.
- Suppress a field: forward a claim as `POST /lg/adapter/<adapter>?meta=&config=`. Whatever key lists the caller's body names are dropped, and the task carries empty `meta` and `config`.

`user` and `role` are never read from a body. They are query-only, and a body that carries either is a 400. A gateway cannot inspect bodies, so a body field must never be able to claim an identity or override the gateway's `user`/`role`.

Unknown parameter names are 400 on every route, so a typo cannot silently bypass a pinned value.

## Which routes to expose

Every operation in `/openapi.json` carries an `x-lg-audience` tag. It is guidance for gateway authors; `lgd` does not enforce it.

The paths follow the audiences, so a gateway can route on the prefix alone:

- `/lg/job/…` is what a user may do with their jobs: list and search them, read them and their task history, retry or void tasks, pause and resume. Forward it with the user's pinned `user`/`role`.
- `/lg/manage/…` is what only the middleware does: create, configure, grant, delete, clone, dump and restore. The path after the prefix names the same resource as on the client side, so users read `GET /lg/job/{job}/meta` and the middleware writes `POST /lg/manage/job/{job}/meta`. Never forward it to users.
- `/lg/adapter/…` is the adapters'. Never forward it to users.
- `/lg/status` and `/openapi.json` are under none of the prefixes; the table below tags them `middleware`, so a gateway that exposes them does so by name.

The middleware may call any route, unscoped, so it needs no copy of the client routes.

<!-- BEGIN GENERATED: audience -->
| Audience | Meaning | Routes |
|---|---|---|
| `client` | Reasonable to proxy to end users by default (still add `user`/`role`) | `GET /lg/job`, `GET /lg/job/query`, `POST /lg/job/query`, `GET /lg/job/{job}`, `GET /lg/job/{job}/status`, `POST /lg/job/{job}/paused`, `GET /lg/job/{job}/meta`, `GET /lg/job/{job}/export`, `POST /lg/job/{job}/export`, `GET /lg/job/{job}/query`, `POST /lg/job/{job}/query`, `GET /lg/job/{job}/delta`, `POST /lg/job/{job}/delta`, `GET /lg/job/{job}/adapters`, `GET /lg/job/{job}/adapters/{adapter}`, `GET /lg/job/{job}/tasks`, `POST /lg/job/{job}/tasks`, `GET /lg/job/{job}/audit`, `GET /lg/job/{job}/claims`, `GET /lg/job/{job}/provenance`, `GET /lg/job/{job}/writes`, `GET /lg/job/{job}/tasks/{task}` |
| `middleware` | Not proxied by default; the gateway or service in front decides per deployment | `GET /openapi.json`, `GET /lg/status`, `POST /lg/manage/job`, `DELETE /lg/manage/job`, `GET /lg/manage/usage`, `PUT /lg/manage/job/{job}`, `POST /lg/manage/job/{job}`, `DELETE /lg/manage/job/{job}`, `POST /lg/manage/job/{job}/clone`, `GET /lg/manage/job/{job}/config`, `POST /lg/manage/job/{job}/config`, `GET /lg/manage/job/{job}/changes`, `GET /lg/manage/job/{job}/dump`, `POST /lg/manage/job/{job}/import`, `POST /lg/manage/job/{job}/meta`, `PUT /lg/manage/job/{job}/restore`, `POST /lg/manage/job/{job}/adapters`, `POST /lg/manage/job/{job}/adapters/{adapter}`, `POST /lg/manage/job/{job}/tasks`, `DELETE /lg/manage/job/{job}/tasks`, `DELETE /lg/manage/job/{job}/tasks/{task}`, `POST /lg/manage/job/{job}/data`, `POST /lg/manage/job/{job}/adapters/{adapter}/inject` |
| `system` | Trusted adapters, directly or through an authenticated gateway; never forwarded to users | `GET /lg/adapter`, `GET /lg/adapter/{adapter}`, `POST /lg/adapter/{adapter}`, `GET /lg/adapter/{adapter}/{job}/{task}`, `POST /lg/adapter/{adapter}/{job}/{task}`, `POST /lg/adapter/{adapter}/{job}/{task}/touch` |
<!-- END GENERATED: audience -->

The middleware owns job lifetime and per-job adapter configuration: it knows the adapter pool and each adapter's defaults, merges any user-tunable knobs into the job `config`, and creates and deletes jobs. Clients get observability, task retries and pausing through the `client` routes; their data writes go through the middleware to `POST /lg/manage/job/{job}/data`.

Dump and restore (`GET /lg/manage/job/{job}/dump`, `PUT /lg/manage/job/{job}/restore`) include everything in the job: the graph, flows and tasks, adapter config, roles, `priority` and `enabled`. There is no separate gate on them: `user` and `role` are gateway claims, and anyone who can call lg functions has full access. Do not give end users dump or restore unless you mean them to have all of that.

On meta, config and pausing:

- The full `POST /lg/manage/job/{job}` is a manage route because it accepts `meta`, `config` and `adapters`: a caller with it could add themselves or others to `config.roles`, take roles away with a config `$delete` (including everyone else's), change `enabled`, or reconfigure adapters. A user's data write goes through the middleware to `POST /lg/manage/job/{job}/data`, which rejects every member but `chains`, `nodes` and `edges`.
- A user pauses and resumes their job with `POST /lg/job/{job}/paused`, which takes only `{"paused": bool}`. The pause is separate from `enabled`, the operator's switch in the config: a job hands out work only when it is enabled and not paused, so a user cannot undo an operator's disable.
- `GET /lg/manage/job/{job}/config` returns the roles map and whatever keys the middleware keeps there (tokens or endpoints, perhaps), so it is a manage route. No client route carries it: job GET and delta give the meta at most. Users read `meta` and the adapter configuration (`GET /lg/job/{job}/adapters`: queries, limits and timeouts), which holds no secrets.
- A job query's `meta()` gate sees and returns `meta` only, never `config`, so a query route that is safe to expose does not leak the roles map. The meta's `$updateID` is its own, so a config change does not show through it either.

## Ownership and sharing

`lgd` has no concept of a job owner. Any role on a job grants access, and a caller with a role could change the roles if the gateway forwarded the config routes to them. Who owns a job and who may change its roles is a policy that differs between deployments, so it belongs in the middleware, which already owns job lifetime and per-job configuration. A pattern that works:

1. **The middleware records the owner.** Keep the authoritative owner in its own store: adapters can write job `meta`, and `lgd` never checks an owner value there.
2. **The gateway pins the claims.** It authenticates the caller and sets `user` and `role` itself, so a client cannot choose them.
3. **Two tiers of routes.** End users get only `/lg/job/…`, under their pinned claims. The middleware calls `/lg/manage/…` itself, unscoped, after checking that the caller owns the job.
4. **Sharing is a middleware operation.** "Share with Bob" is the middleware posting a grant to `config.roles`; "unshare" is a config `$delete` of `["roles", "bob"]`; "transfer ownership" changes the owner entry in the middleware's store. The people a job is shared with never reach those routes.
5. **Set the owner on clone and restore.** A clone copies `meta` and, unless `roles=false`, the roles; restore carries both. The middleware records the new job's owner in its own store and sets its roles, rather than treating a copied `meta.owner` as authority.

A role that `lgd` itself treats as an admin would add a concept every middleware has to mirror anyway, and it would only matter where the gateway forwards routes it should not.

## Other limits

These bound the damage from a misbehaving caller but do not replace the gateway:

- Request size, JSON nesting, header size and count, header and idle timeouts, a connection cap, and the per-query work budget and deadline. Which to tune, and why: [DEPLOYING.md](DEPLOYING.md#limits-to-set-deliberately); defaults: [OPERATIONS.md](OPERATIONS.md#flags).
- Compressed request bodies are capped after inflation, so a zip bomb answers `413`.
- LGQL queries have size limits and a matcher step budget (`LIMIT`, 422), and regexes run in linear time.
- `lgd` runs one forked child per connection, with the privileges of the `lgd` process. Run it as an unprivileged user that owns only the `--dir` directory.
- Anyone with access to the data directory can read job files directly. Protect it with filesystem permissions, and where the disk itself is not trusted (a stolen volume, a backup copy) encrypt the files, or the volume under them: [encryption at rest](OPERATIONS.md#encryption-at-rest). It protects page contents only: the file's name, length and write times, and each page's number and transaction id, stay in the clear, and `lgd` itself holds the key in memory and serves the plain data to whoever reaches it, so it does not replace the gateway. The secret comes from a file or descriptor, never the environment, and must be random (it is key material, not a password: [what it is and how to make one](OPERATIONS.md#encryption-at-rest)); a cipher plugin is native code that runs with `lgd`'s privileges, so load only one you built.
