# HTTP API reference

> If you only read this: the interactive version at `/docs/` on a running `lgd` is easier to explore than this page. The core loop is create a job (`POST /lg/manage/job`), claim (`POST /lg/adapter/{name}`), report (`POST /lg/adapter/{name}/{job}/{task}`), and query (`GET /lg/job/{id}/query`). This page is the full reference for every route and parameter, generated from [openapi.json](openapi.json).

The reference below is generated from [openapi.json](openapi.json), which is the single source of truth for routes, parameters and responses. Do not edit between the markers; edit the spec and run `make docs` ([CONTRIBUTING.md](CONTRIBUTING.md#docs)). The same spec drives the interactive page at `/docs/` and the contract checks in `tests/http`.

For deployment and which routes to expose, see [SECURITY.md](SECURITY.md). For moving from the Python lg-lite, see [MIGRATING.md](MIGRATING.md).

<!-- BEGIN GENERATED: routes -->
### `GET /openapi.json`

This document. Audience: `middleware`. Operation ID: `openapi`.

The OpenAPI 3 description of this server, served from the binary. The interactive page is at `/docs/`.

| Status | Body | Headers | Description |
|---|---|---|---|
| 200 | object | `Cache-Control` | The OpenAPI document |
| default | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |

### `GET /lg/status`

Server status and limits. Audience: `middleware`. Operation ID: `status`.
Old route: `GET /lg/status`.

| Status | Body | Headers | Description |
|---|---|---|---|
| 200 | Status | `Cache-Control` | Server name and request limits |
| default | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |

### `GET /lg/job`

List jobs. Audience: `client`. Operation ID: `listJobs`.
Old route: `GET /graph`.

Job IDs in ID order. With `user`, only jobs that user may open: the job index preselects the jobs whose access map names the user (and a requested role), and each of those is then opened to confirm, so the cost follows the user's jobs rather than all of them. With `summary=true` the answer is instead one object per job (its status without `keys`; see `GET /lg/job/{job}/status`) for the newest `limit` jobs (default and cap 1000), in ID order, each read once: a dashboard needs one request instead of a status call per job, and `meta=<key>` adds the meta keys it shows. The first element is a header: `total` is how many jobs the caller sees, and when older jobs were left out `more` is true and `cursor` names the oldest job of the answer; send it back as `cursor` for the page before it (`X-LG-Total`, `X-LG-More` and `X-LG-Cursor` mirror them). The `created_*` and `modified_*` filters (same meaning as on `DELETE /lg/manage/job`) apply to both forms.

| Name | In | Type | Required | Description |
|---|---|---|---|---|
| user | query | string |  | Scope the request to this user: 1 to 1024 bytes of text without control characters (else 400). With no `user` the request is unscoped (trusted middleware). A job the user may not open is 404, never 403. |
| role | query | array of string |  | A role of the user (repeatable, at most 64): 1 to 1024 bytes of text without control characters (else 400). Needs `user`: a `role` without one is a 400. A write that changes a job setting records the ones the user holds in its change row (`GET /lg/manage/job/{job}/changes`). |
| enabled | query | boolean |  | Only jobs whose `enabled` is true (`1`/`true`), or only those where it is false or never set (`0`/`false`). Accepts 1/true/t/yes/y or 0/false/f/no/n (case-insensitive); an empty value means unset. |
| summary | query | boolean |  | Answer with a summary object per job instead of the IDs (see the route description). |
| limit | query | integer |  | With `summary`: the most jobs in the answer, the newest of those before `cursor` (0 or absent, or over 1000, means 1000). Without `summary` it has no effect. |
| cursor | query | string |  | With `summary` only: the `cursor` of the previous page's header (also `X-LG-Cursor`): answers the jobs before this one in ID order, the newest first cut. Without `summary` it is a 400. |
| meta | query | array of string |  | With `summary` only, repeatable: meta keys to copy into each summary's `meta` (keys a job lacks are left out; without `meta` there is no `meta` member). Without `summary` it is a 400. |
| created_after | query | string |  | Only jobs created at or after this time (epoch seconds or ISO 8601 UTC). |
| created_before | query | string |  | Only jobs created before this time. |
| modified_after | query | string |  | Only jobs last modified at or after this time. |
| modified_before | query | string |  | Only jobs last modified before this time. |

| Status | Body | Headers | Description |
|---|---|---|---|
| 200 | any | `X-LG-Total`, `X-LG-More`, `X-LG-Cursor`, `Cache-Control` | Job IDs, or with `summary` a header and one summary per job |
| default | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |

### `GET /lg/job/query`

Run an LGQL query across jobs. Audience: `client`. Operation ID: `queryJobs`.

Runs one LGQL query (as `GET /lg/job/{job}/query`, at each job's latest state) over every job that `GET /lg/job` would list for the same `user`, `role`, `enabled`, `created_*` and `modified_*`, in ID order. One request instead of a query per job. The answer is one JSON array: a header (`jobs` searched, `more`, `cursor`), then, for each job with a match, a marker `{job, pos}` followed by that job's chains. Jobs without a match are left out. `limit` (default 1000) caps the chains of the whole answer, and the request runs under one work budget and deadline (`--query-budget`, `--query-deadline`). A page ends before a job that would not fit in what is left of `limit`, or when the budget or deadline runs out after at least one job was searched: the header and `X-LG-More` say `more`, and `cursor` (also `X-LG-Cursor`) is the last job searched, to send back as `cursor` for the next page. When a page stopped only because `limit` was reached, the next page may be empty. The first job of a page is never held back: if it alone has more than `limit` matches its chains are cut and its marker says `more` (read it alone with the single-job query). A job that is deleted or stops being openable meanwhile is skipped. Any other failure fails the request: a query that does not parse is a 400, and one that alone exceeds the budget a 422 `LIMIT`. The query may begin with a gate, `meta(tests):chain` or `meta(tests)` alone (see `GET /lg/job/{job}/query`): only jobs whose meta passes it are searched for the chain, and a job whose gate holds gets a marker carrying `meta` (unless `@meta`) even when it has no chain. A gate alone lists the matching jobs, each counting one toward `limit`. There is no streaming, `all` or `stop` mode. The job index preselects jobs by time window and by the access of `user` (and `role`); each candidate is still opened to confirm.

| Name | In | Type | Required | Description |
|---|---|---|---|---|
| user | query | string |  | Scope the request to this user: 1 to 1024 bytes of text without control characters (else 400). With no `user` the request is unscoped (trusted middleware). A job the user may not open is 404, never 403. |
| role | query | array of string |  | A role of the user (repeatable, at most 64): 1 to 1024 bytes of text without control characters (else 400). Needs `user`: a `role` without one is a 400. A write that changes a job setting records the ones the user holds in its change row (`GET /lg/manage/job/{job}/changes`). |
| query | query | string |  | LGQL query. Required. |
| filter | query | string |  | LGQL filter applied to matches. |
| limit | query | integer |  | Maximum number of results |
| cursor | query | string |  | The `cursor` of the previous page's header (also `X-LG-Cursor`): searches the jobs after this one in ID order. |
| enabled | query | boolean |  | Only jobs whose `enabled` is true (`1`/`true`), or only those where it is false or never set (`0`/`false`). Accepts 1/true/t/yes/y or 0/false/f/no/n (case-insensitive); an empty value means unset. |
| created_after | query | string |  | Only jobs created at or after this time (epoch seconds or ISO 8601 UTC). |
| created_before | query | string |  | Only jobs created before this time. |
| modified_after | query | string |  | Only jobs last modified at or after this time. |
| modified_before | query | string |  | Only jobs last modified before this time. |

| Status | Body | Headers | Description |
|---|---|---|---|
| 200 | JobsChains | `X-LG-More`, `X-LG-Cursor`, `Cache-Control` | A header, then the matching chains of each job, each group led by a job marker |
| 400 | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |
| 422 | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |
| default | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |

### `POST /lg/job/query`

Run an LGQL query across jobs (body form). Audience: `client`. Operation ID: `queryJobsPost`.

Runs one LGQL query (as `GET /lg/job/{job}/query`, at each job's latest state) over every job that `GET /lg/job` would list for the same `user`, `role`, `enabled`, `created_*` and `modified_*`, in ID order. One request instead of a query per job. The answer is one JSON array: a header (`jobs` searched, `more`, `cursor`), then, for each job with a match, a marker `{job, pos}` followed by that job's chains. Jobs without a match are left out. `limit` (default 1000) caps the chains of the whole answer, and the request runs under one work budget and deadline (`--query-budget`, `--query-deadline`). A page ends before a job that would not fit in what is left of `limit`, or when the budget or deadline runs out after at least one job was searched: the header and `X-LG-More` say `more`, and `cursor` (also `X-LG-Cursor`) is the last job searched, to send back as `cursor` for the next page. When a page stopped only because `limit` was reached, the next page may be empty. The first job of a page is never held back: if it alone has more than `limit` matches its chains are cut and its marker says `more` (read it alone with the single-job query). A job that is deleted or stops being openable meanwhile is skipped. Any other failure fails the request: a query that does not parse is a 400, and one that alone exceeds the budget a 422 `LIMIT`. The query may begin with a gate, `meta(tests):chain` or `meta(tests)` alone (see `GET /lg/job/{job}/query`): only jobs whose meta passes it are searched for the chain, and a job whose gate holds gets a marker carrying `meta` (unless `@meta`) even when it has no chain. A gate alone lists the matching jobs, each counting one toward `limit`. There is no streaming, `all` or `stop` mode. The job index preselects jobs by time window and by the access of `user` (and `role`); each candidate is still opened to confirm.

| Name | In | Type | Required | Description |
|---|---|---|---|---|
| user | query | string |  | Scope the request to this user: 1 to 1024 bytes of text without control characters (else 400). With no `user` the request is unscoped (trusted middleware). A job the user may not open is 404, never 403. |
| role | query | array of string |  | A role of the user (repeatable, at most 64): 1 to 1024 bytes of text without control characters (else 400). Needs `user`: a `role` without one is a 400. A write that changes a job setting records the ones the user holds in its change row (`GET /lg/manage/job/{job}/changes`). |
| query | query | string |  | LGQL query. Required. |
| filter | query | string |  | LGQL filter applied to matches. |
| limit | query | integer |  | Maximum number of results |
| cursor | query | string |  | The `cursor` of the previous page's header (also `X-LG-Cursor`): searches the jobs after this one in ID order. |
| enabled | query | boolean |  | Only jobs whose `enabled` is true (`1`/`true`), or only those where it is false or never set (`0`/`false`). Accepts 1/true/t/yes/y or 0/false/f/no/n (case-insensitive); an empty value means unset. |
| created_after | query | string |  | Only jobs created at or after this time (epoch seconds or ISO 8601 UTC). |
| created_before | query | string |  | Only jobs created before this time. |
| modified_after | query | string |  | Only jobs last modified at or after this time. |
| modified_before | query | string |  | Only jobs last modified before this time. |

Request body (`application/json`): object. Same fields as the query parameters, with their JSON types. The query string wins; an empty query value unsets the field.

| Status | Body | Headers | Description |
|---|---|---|---|
| 200 | JobsChains | `X-LG-More`, `X-LG-Cursor`, `Cache-Control` | A header, then the matching chains of each job, each group led by a job marker |
| 400 | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |
| 422 | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |
| default | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |

### `GET /lg/job/{job}`

Get a whole job. Audience: `client`. Operation ID: `getJob`.
Old route: `GET|HEAD /graph/<id>`.

The whole graph in memory: nodes and edges in the delta item shape. Large graphs should be paged with `/lg/job/{job}/delta` instead. `pos` is the job's next transaction id as of the read, to send as `if_pos` on a write based on it. A `HEAD` request only checks that the job exists and may be read: it reads the status, not the graph.

| Name | In | Type | Required | Description |
|---|---|---|---|---|
| job | path | JobId | yes | Job ID (UUID) |
| user | query | string |  | Scope the request to this user: 1 to 1024 bytes of text without control characters (else 400). With no `user` the request is unscoped (trusted middleware). A job the user may not open is 404, never 403. |
| role | query | array of string |  | A role of the user (repeatable, at most 64): 1 to 1024 bytes of text without control characters (else 400). Needs `user`: a `role` without one is a 400. A write that changes a job setting records the ones the user holds in its change row (`GET /lg/manage/job/{job}/changes`). |

| Status | Body | Headers | Description |
|---|---|---|---|
| 200 | JobDump | `Cache-Control` | The job |
| 404 | Error | `Cache-Control` | No such job, task or flow (also returned when the caller may not open the job) |
| default | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |

### `GET /lg/job/{job}/status`

Job summary. Audience: `client`. Operation ID: `jobStatus`.
Old route: `/graph/<id>/status`.

The job's counters, times, position and run state. `pos` is the job's next transaction id (as a query's header gives it), to send as `if_pos`; `enabled` is the operator's switch and `paused` the user's (see `POST /lg/job/{job}/paused`). `meta=<key>` (repeatable) copies those meta keys into `meta`.

| Name | In | Type | Required | Description |
|---|---|---|---|---|
| job | path | JobId | yes | Job ID (UUID) |
| user | query | string |  | Scope the request to this user: 1 to 1024 bytes of text without control characters (else 400). With no `user` the request is unscoped (trusted middleware). A job the user may not open is 404, never 403. |
| role | query | array of string |  | A role of the user (repeatable, at most 64): 1 to 1024 bytes of text without control characters (else 400). Needs `user`: a `role` without one is a 400. A write that changes a job setting records the ones the user holds in its change row (`GET /lg/manage/job/{job}/changes`). |
| meta | query | array of string |  | Repeatable: meta keys to copy into `meta` (keys the job lacks are left out; without `meta` there is no `meta` member). |

| Status | Body | Headers | Description |
|---|---|---|---|
| 200 | JobInfo | `Cache-Control` | Counts, times, position and run state |
| 404 | Error | `Cache-Control` | No such job, task or flow (also returned when the caller may not open the job) |
| default | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |

### `POST /lg/job/{job}/paused`

Pause or resume a job. Audience: `client`. Operation ID: `pauseJob`.

The user's pause: `{"paused": true}` stops the job from handing out work (claims skip it, and the backlog and the flows' `active` leave it out) and `{"paused": false}` resumes it. It is separate from `enabled`, the operator's switch in the job config (`/lg/manage/job/{job}/config`): a job hands out work only when it is enabled and not paused, so a user cannot undo an operator's disable. Data writes, queries and task reports go on while paused. The body is exactly that one member; anything else is a 400. The config shows `paused` too, and the middleware may set it there.

| Name | In | Type | Required | Description |
|---|---|---|---|---|
| job | path | JobId | yes | Job ID (UUID) |
| user | query | string |  | Scope the request to this user: 1 to 1024 bytes of text without control characters (else 400). With no `user` the request is unscoped (trusted middleware). A job the user may not open is 404, never 403. |
| role | query | array of string |  | A role of the user (repeatable, at most 64): 1 to 1024 bytes of text without control characters (else 400). Needs `user`: a `role` without one is a 400. A write that changes a job setting records the ones the user holds in its change row (`GET /lg/manage/job/{job}/changes`). |
| actor | query | string |  | Who this write says made it, for an unscoped request: 1 to 1024 bytes of text without control characters. It goes into the change row of every transaction the write makes that changes a job setting (roles, enabled, priority, paused, config, adapters; see `GET /lg/manage/job/{job}/changes`). It is recorded, never checked. A request with a `user` ignores it: the user is the actor. |
| reason | query | string |  | Why this write was made: 1 to 256 bytes of text without control characters, kept with `actor` in the change row of every transaction the write makes that changes a job setting. |
| X-lg-sync | header | string (0, 1) |  | `1` flushes the job to disk before the response completes, whatever the server's sync mode. |

Request body (`application/json`): object. 

| Status | Body | Headers | Description |
|---|---|---|---|
| 200 | Written | `Cache-Control` | Written |
| 400 | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |
| 404 | Error | `Cache-Control` | No such job, task or flow (also returned when the caller may not open the job) |
| 409 | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |
| default | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |

### `GET /lg/job/{job}/meta`

Read job meta. Audience: `client`. Operation ID: `getMeta`.
Old route: `GET /graph/<id>/meta`.

Only the meta object, none of the graph.

| Name | In | Type | Required | Description |
|---|---|---|---|---|
| job | path | JobId | yes | Job ID (UUID) |
| user | query | string |  | Scope the request to this user: 1 to 1024 bytes of text without control characters (else 400). With no `user` the request is unscoped (trusted middleware). A job the user may not open is 404, never 403. |
| role | query | array of string |  | A role of the user (repeatable, at most 64): 1 to 1024 bytes of text without control characters (else 400). Needs `user`: a `role` without one is a 400. A write that changes a job setting records the ones the user holds in its change row (`GET /lg/manage/job/{job}/changes`). |

| Status | Body | Headers | Description |
|---|---|---|---|
| 200 | Meta | `Cache-Control` | OK |
| 400 | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |
| 404 | Error | `Cache-Control` | No such job, task or flow (also returned when the caller may not open the job) |
| default | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |

### `GET /lg/job/{job}/export`

Export a query-selected part of a job. Audience: `client`. Operation ID: `exportJob`.

Streams a selection of the job as one JSON array (`Content-Type: application/json`) with a fixed layout: `[` alone on the first line, then one record per line (each followed by a comma except the last), then `]` alone on the last line, so a client can spot the opening bracket, read each record by trimming the trailing comma, and stop after the closing bracket (or parse the whole body as JSON). The records are a header, one per selected node, one per selected edge, then a trailer `{"t":"end","nodes":N,"edges":M}`; see `ExportHeader`, `ExportNode`, `ExportEdge`. It is read-only and has no history: queries pick the entities, then `include`/`exclude` pick their properties. A node is exported once however often it matched. Only what the queries return is exported: an `@`-suppressed element never appears. An edge is exported only if both of its endpoints are also in the selection, so a node-only query exports no edges, and an edge-only query (`@n()->e()`) exports nothing; keep the edge and both endpoint elements (e.g. `n(host)-e()-n(host)`), or set `endpoints=true`, which adds the endpoint nodes of every returned edge so that no returned edge is dropped. Several `query` values are unioned: an entity is selected once however many queries and matches return it, the edge rule applies to the union, and the query work budget covers all of them together. Nodes and edges carry their key fields by the job's schema names (`key`) and their current properties (`props`). No ids are exported: edges name their endpoints by the `i` index of a node line, so the document is portable. The lg-generated `$` properties are dropped, except `$cost` on edges (subject to `include`/`exclude`) and, with `keep_depth`, `$depth` on nodes. The header carries the job's `keys` schema. The query runs, under the server's query work budget, before the first byte: a bad query is 400 `PARSE`, an over-budget one 422 `LIMIT`, so no partial output follows a failure. The server then holds one read transaction while it streams (like `dump`); the selected ids (8 bytes each) are held in memory. If the stream fails after the first byte the connection is closed and the trailer record and closing bracket are absent: a reader must check for them. Not a dump: `PUT /lg/manage/job/{job}/restore` refuses an export with 422 `VERSION`. `user`/`role` scope it like any job route.

| Name | In | Type | Required | Description |
|---|---|---|---|---|
| job | path | JobId | yes | Job ID (UUID) |
| user | query | string |  | Scope the request to this user: 1 to 1024 bytes of text without control characters (else 400). With no `user` the request is unscoped (trusted middleware). A job the user may not open is 404, never 403. |
| role | query | array of string |  | A role of the user (repeatable, at most 64): 1 to 1024 bytes of text without control characters (else 400). Needs `user`: a `role` without one is a 400. A write that changes a job setting records the ones the user holds in its change row (`GET /lg/manage/job/{job}/changes`). |
| query | query | array of string |  | LGQL query that picks the entities. Required. Repeat the parameter (or send a JSON array) to give several: their selections are unioned. Every kept (non-`@`) element of every match is selected. |
| filter | query | string |  | LGQL filter applied to matches, as for query; with several queries it applies to each. |
| stop | query | integer |  | Export the job as it was after this transaction id (inclusive; an id past the newest transaction is the latest state) instead of its latest state. |
| include | query | array of string |  | Property names to keep (a whitelist; repeat the parameter or send a JSON array). Exact top-level names only; the value is kept whole, so a nested object or a set comes through as one value. Key fields are never filtered. Given but empty (`?include=`) keeps no properties; not given keeps all. |
| exclude | query | array of string |  | Property names to drop (exact top-level names, whole values), applied after `include`. |
| keep_depth | query | boolean |  | Boolean. Keep the lg-derived `$depth` property of nodes (it is dropped by default). |
| endpoints | query | boolean |  | Boolean. Add the endpoint nodes of every returned edge to the selection, so that no returned edge is dropped for want of an endpoint (default false: only what the queries return). |

| Status | Body | Headers | Description |
|---|---|---|---|
| 200 | array of object | `Cache-Control` | A JSON array, a record per line: header, nodes, edges, trailer |
| 400 | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |
| 404 | Error | `Cache-Control` | No such job, task or flow (also returned when the caller may not open the job) |
| 422 | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |
| default | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |

### `POST /lg/job/{job}/export`

Export a query-selected part of a job (body form). Audience: `client`. Operation ID: `exportJobPost`.

Streams a selection of the job as one JSON array (`Content-Type: application/json`) with a fixed layout: `[` alone on the first line, then one record per line (each followed by a comma except the last), then `]` alone on the last line, so a client can spot the opening bracket, read each record by trimming the trailing comma, and stop after the closing bracket (or parse the whole body as JSON). The records are a header, one per selected node, one per selected edge, then a trailer `{"t":"end","nodes":N,"edges":M}`; see `ExportHeader`, `ExportNode`, `ExportEdge`. It is read-only and has no history: queries pick the entities, then `include`/`exclude` pick their properties. A node is exported once however often it matched. Only what the queries return is exported: an `@`-suppressed element never appears. An edge is exported only if both of its endpoints are also in the selection, so a node-only query exports no edges, and an edge-only query (`@n()->e()`) exports nothing; keep the edge and both endpoint elements (e.g. `n(host)-e()-n(host)`), or set `endpoints=true`, which adds the endpoint nodes of every returned edge so that no returned edge is dropped. Several `query` values are unioned: an entity is selected once however many queries and matches return it, the edge rule applies to the union, and the query work budget covers all of them together. Nodes and edges carry their key fields by the job's schema names (`key`) and their current properties (`props`). No ids are exported: edges name their endpoints by the `i` index of a node line, so the document is portable. The lg-generated `$` properties are dropped, except `$cost` on edges (subject to `include`/`exclude`) and, with `keep_depth`, `$depth` on nodes. The header carries the job's `keys` schema. The query runs, under the server's query work budget, before the first byte: a bad query is 400 `PARSE`, an over-budget one 422 `LIMIT`, so no partial output follows a failure. The server then holds one read transaction while it streams (like `dump`); the selected ids (8 bytes each) are held in memory. If the stream fails after the first byte the connection is closed and the trailer record and closing bracket are absent: a reader must check for them. Not a dump: `PUT /lg/manage/job/{job}/restore` refuses an export with 422 `VERSION`. `user`/`role` scope it like any job route. Parameters may be given in the query string, in the JSON body, or both; the query string wins and an empty query value unsets the field.

| Name | In | Type | Required | Description |
|---|---|---|---|---|
| job | path | JobId | yes | Job ID (UUID) |
| user | query | string |  | Scope the request to this user: 1 to 1024 bytes of text without control characters (else 400). With no `user` the request is unscoped (trusted middleware). A job the user may not open is 404, never 403. |
| role | query | array of string |  | A role of the user (repeatable, at most 64): 1 to 1024 bytes of text without control characters (else 400). Needs `user`: a `role` without one is a 400. A write that changes a job setting records the ones the user holds in its change row (`GET /lg/manage/job/{job}/changes`). |
| query | query | array of string |  | LGQL query that picks the entities. Required. Repeat the parameter (or send a JSON array) to give several: their selections are unioned. Every kept (non-`@`) element of every match is selected. |
| filter | query | string |  | LGQL filter applied to matches, as for query; with several queries it applies to each. |
| stop | query | integer |  | Export the job as it was after this transaction id (inclusive; an id past the newest transaction is the latest state) instead of its latest state. |
| include | query | array of string |  | Property names to keep (a whitelist; repeat the parameter or send a JSON array). Exact top-level names only; the value is kept whole, so a nested object or a set comes through as one value. Key fields are never filtered. Given but empty (`?include=`) keeps no properties; not given keeps all. |
| exclude | query | array of string |  | Property names to drop (exact top-level names, whole values), applied after `include`. |
| keep_depth | query | boolean |  | Boolean. Keep the lg-derived `$depth` property of nodes (it is dropped by default). |
| endpoints | query | boolean |  | Boolean. Add the endpoint nodes of every returned edge to the selection, so that no returned edge is dropped for want of an endpoint (default false: only what the queries return). |

Request body (`application/json`): object. Same fields as the query parameters, with their JSON types.

| Status | Body | Headers | Description |
|---|---|---|---|
| 200 | array of object | `Cache-Control` | A JSON array, a record per line: header, nodes, edges, trailer |
| 400 | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |
| 404 | Error | `Cache-Control` | No such job, task or flow (also returned when the caller may not open the job) |
| 422 | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |
| default | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |

### `GET /lg/job/{job}/query`

Run an LGQL query. Audience: `client`. Operation ID: `queryJob`.

Runs an LGQL query against the job (read-only) and streams the whole answer, so a client reads it piecemeal and may stop whenever it likes. The answer is one JSON array with a fixed layout, as export's: `[` alone on the first line, then one record per line (each followed by a comma except the last), then `]` alone on the last line; a client can read each record by trimming the trailing comma, or parse the whole body as JSON. The records are a header first (`QueryHeader`: `pos`, and `meta` when a kept gate holds), then the chains, each an array holding one entity per kept (non-`@`) element in chain order, and last a trailer (`QueryTrailer`: `{"end":{"chains":N}}`, with `more` when `limit` ended the answer, or `error` and `message` when it failed after the first byte). An answer without its trailer was cut off. Without `start` it is an ad hoc query, as of `stop` or the latest state: every match, or the first `limit`. With `start` it is a streaming query, read as a flow reads: the transactions from `start` up to `end` one at a time, each one's matches that it made new or changed (whole-match novelty), matched and shown as of that transaction's end, each followed by a checkpoint record `{"pos":T}` (`QueryCheckpoint`), the first transaction not yet read. A client that stops reading, or is cut off, resumes with `start` set to the last checkpoint it saw, at worst reading part of one transaction again; with `limit`, the answer ends at the first checkpoint at or past that many chains. A chain that leaves out an element telling two matches apart (an edge between its nodes) is returned once, not once per such element, within an ad hoc answer or one transaction of a stream (the server remembers about a million ids of recent chains, so a repeat far from its first copy can slip through). The matcher's step budget (`--query-budget`) and deadline (`--query-deadline`, the reader's waits not counted) cover the whole answer, and `--query-max-time` bounds how long it may stay open, waits included (a reader too slow to take a piece of the answer in that time is cut off); a stream's opening of a transaction counts a step per log record. Errors found before the first byte are HTTP errors (400 `PARSE`, 422 `LIMIT`, ...); later ones end the answer with an error trailer. The server holds one read transaction while it streams, which keeps writers to this job from reusing the pages the job had when it began (the job file can grow) until the answer ends; closing the connection ends it. A query may begin with a gate on the job's meta, `meta(tests):chain`, or be a gate alone, `meta(tests)`: the tests run against the meta as `GET /lg/job/{job}/meta` serves it, its own keys plus `$updateID` and `$last_modified` (e.g. `meta(owner='ann',stage='review')`; the job's `config`, roles included, is not part of it), the chain runs only if they hold, and the header gains `meta` with that object. `@meta(tests):chain` gates without returning it; `@meta()` alone is a 400, and `meta()` cannot be used with `start`.

| Name | In | Type | Required | Description |
|---|---|---|---|---|
| job | path | JobId | yes | Job ID (UUID) |
| user | query | string |  | Scope the request to this user: 1 to 1024 bytes of text without control characters (else 400). With no `user` the request is unscoped (trusted middleware). A job the user may not open is 404, never 403. |
| role | query | array of string |  | A role of the user (repeatable, at most 64): 1 to 1024 bytes of text without control characters (else 400). Needs `user`: a `role` without one is a 400. A write that changes a job setting records the ones the user holds in its change row (`GET /lg/manage/job/{job}/changes`). |
| query | query | string |  | LGQL query. Required. |
| filter | query | string |  | LGQL filter applied to matches. |
| limit | query | integer |  | At most this many chains (absent or 0: no limit). An ad hoc answer stops after that many; a streaming one at the first checkpoint at or past it. Either way the trailer then says `more` if any were left. |
| start | query | integer |  | Streaming mode: the first transaction to read (0 or 1 = from the beginning). Reads the transactions from it one at a time, as a flow does: each one's matches that it made new or changed, matched and shown as of its end, in transaction order, and within one in the order the search finds them, each followed by a checkpoint. So a transaction is never seen half-applied, a match that held only for a while is reported as it was then, and a chain comes again with each later transaction that changes what the query tests. To read on later, send the last checkpoint's `pos` (the header's, when the answer ended whole) as the next `start`. |
| end | query | integer |  | Streaming mode: reads stop before this transaction id (0 or absent: the next transaction to come, as of when the answer began); an id below `start` is a 400, and one past the next transaction to come reads up to it (the header's `pos` says where the window ends). |
| stop | query | integer |  | Ad hoc mode only: run the query as the job stood after this transaction id (inclusive; an id past the newest transaction is the latest state). With `start` it is a 400. |

| Status | Body | Headers | Description |
|---|---|---|---|
| 200 | Chains | `X-LG-Pos`, `Cache-Control` | The answer: header, chains (and, streaming, checkpoints), trailer, one record per line |
| 400 | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |
| 404 | Error | `Cache-Control` | No such job, task or flow (also returned when the caller may not open the job) |
| 422 | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |
| default | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |

### `POST /lg/job/{job}/query`

Run an LGQL query (body form). Audience: `client`. Operation ID: `queryJobPost`.

Runs an LGQL query against the job (read-only) and streams the whole answer, so a client reads it piecemeal and may stop whenever it likes. The answer is one JSON array with a fixed layout, as export's: `[` alone on the first line, then one record per line (each followed by a comma except the last), then `]` alone on the last line; a client can read each record by trimming the trailing comma, or parse the whole body as JSON. The records are a header first (`QueryHeader`: `pos`, and `meta` when a kept gate holds), then the chains, each an array holding one entity per kept (non-`@`) element in chain order, and last a trailer (`QueryTrailer`: `{"end":{"chains":N}}`, with `more` when `limit` ended the answer, or `error` and `message` when it failed after the first byte). An answer without its trailer was cut off. Without `start` it is an ad hoc query, as of `stop` or the latest state: every match, or the first `limit`. With `start` it is a streaming query, read as a flow reads: the transactions from `start` up to `end` one at a time, each one's matches that it made new or changed (whole-match novelty), matched and shown as of that transaction's end, each followed by a checkpoint record `{"pos":T}` (`QueryCheckpoint`), the first transaction not yet read. A client that stops reading, or is cut off, resumes with `start` set to the last checkpoint it saw, at worst reading part of one transaction again; with `limit`, the answer ends at the first checkpoint at or past that many chains. A chain that leaves out an element telling two matches apart (an edge between its nodes) is returned once, not once per such element, within an ad hoc answer or one transaction of a stream (the server remembers about a million ids of recent chains, so a repeat far from its first copy can slip through). The matcher's step budget (`--query-budget`) and deadline (`--query-deadline`, the reader's waits not counted) cover the whole answer, and `--query-max-time` bounds how long it may stay open, waits included (a reader too slow to take a piece of the answer in that time is cut off); a stream's opening of a transaction counts a step per log record. Errors found before the first byte are HTTP errors (400 `PARSE`, 422 `LIMIT`, ...); later ones end the answer with an error trailer. The server holds one read transaction while it streams, which keeps writers to this job from reusing the pages the job had when it began (the job file can grow) until the answer ends; closing the connection ends it. A query may begin with a gate on the job's meta, `meta(tests):chain`, or be a gate alone, `meta(tests)`: the tests run against the meta as `GET /lg/job/{job}/meta` serves it, its own keys plus `$updateID` and `$last_modified` (e.g. `meta(owner='ann',stage='review')`; the job's `config`, roles included, is not part of it), the chain runs only if they hold, and the header gains `meta` with that object. `@meta(tests):chain` gates without returning it; `@meta()` alone is a 400, and `meta()` cannot be used with `start`. Fields may also come in the JSON body (`query`, `filter`, `limit`, `start`, `stop`, `end`); Parameters of this route may be given in the query string, in the JSON body, or both. The query string wins: a gateway that appends `name=value` pins that value whatever the body says. A query parameter with an empty value (`?name=` or a bare `?name`) unsets it: the default applies and the body is ignored for that field. A repeatable field given in the query replaces the body's list wholesale (`?name=` pins an empty list). A field repeated in the query, an unknown name, or a body that is not a JSON object is a 400 naming the field. `user` and `role` are read from the query only; a body that carries them is a 400.

| Name | In | Type | Required | Description |
|---|---|---|---|---|
| job | path | JobId | yes | Job ID (UUID) |
| user | query | string |  | Scope the request to this user: 1 to 1024 bytes of text without control characters (else 400). With no `user` the request is unscoped (trusted middleware). A job the user may not open is 404, never 403. |
| role | query | array of string |  | A role of the user (repeatable, at most 64): 1 to 1024 bytes of text without control characters (else 400). Needs `user`: a `role` without one is a 400. A write that changes a job setting records the ones the user holds in its change row (`GET /lg/manage/job/{job}/changes`). |
| query | query | string |  | LGQL query. Required. |
| filter | query | string |  | LGQL filter applied to matches. |
| limit | query | integer |  | At most this many chains (absent or 0: no limit). An ad hoc answer stops after that many; a streaming one at the first checkpoint at or past it. Either way the trailer then says `more` if any were left. |
| start | query | integer |  | Streaming mode: the first transaction to read (0 or 1 = from the beginning). Reads the transactions from it one at a time, as a flow does: each one's matches that it made new or changed, matched and shown as of its end, in transaction order, and within one in the order the search finds them, each followed by a checkpoint. So a transaction is never seen half-applied, a match that held only for a while is reported as it was then, and a chain comes again with each later transaction that changes what the query tests. To read on later, send the last checkpoint's `pos` (the header's, when the answer ended whole) as the next `start`. |
| end | query | integer |  | Streaming mode: reads stop before this transaction id (0 or absent: the next transaction to come, as of when the answer began); an id below `start` is a 400, and one past the next transaction to come reads up to it (the header's `pos` says where the window ends). |
| stop | query | integer |  | Ad hoc mode only: run the query as the job stood after this transaction id (inclusive; an id past the newest transaction is the latest state). With `start` it is a 400. |

Request body (`application/json`): object. Same fields as the query parameters, with their JSON types. The query string wins; an empty query value unsets the field.

| Status | Body | Headers | Description |
|---|---|---|---|
| 200 | Chains | `X-LG-Pos`, `Cache-Control` | The answer: header, chains (and, streaming, checkpoints), trailer, one record per line |
| 400 | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |
| 404 | Error | `Cache-Control` | No such job, task or flow (also returned when the caller may not open the job) |
| 422 | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |
| default | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |

### `GET /lg/job/{job}/delta`

Changes since a cursor. Audience: `client`. Operation ID: `delta`.
Old route: `/lg/delta/<id>`.

Pages through the job's change log. The answer is one JSON array: a header object followed by items `[flags, entity]` (flags: 1 node, 2 edge, 4 deleted; the change to the job meta arrives first as `[0, {"meta": ..., "remove": [...]}]`, see `DeltaProps`; the header always carries the stored `enabled`, `paused` and `priority`). Send back the header's `pos` next time while `more` is true. Read-only. `POST` takes the same parameters in a JSON body.

| Name | In | Type | Required | Description |
|---|---|---|---|---|
| job | path | JobId | yes | Job ID (UUID) |
| user | query | string |  | Scope the request to this user: 1 to 1024 bytes of text without control characters (else 400). With no `user` the request is unscoped (trusted middleware). A job the user may not open is 404, never 403. |
| role | query | array of string |  | A role of the user (repeatable, at most 64): 1 to 1024 bytes of text without control characters (else 400). Needs `user`: a `role` without one is a 400. A write that changes a job setting records the ones the user holds in its change row (`GET /lg/manage/job/{job}/changes`). |
| pos | query | integer |  | Cursor from the previous header: the first transaction not yet delivered (0 or 1 = from the start). A page always ends on a transaction boundary; a cursor past the newest transaction gets an empty page whose `pos` is the next transaction to come (with `stop`, one past the newest reads back from the newest). |
| stop | query | integer |  | Read the graph as of this transaction (inclusive; 0 or absent: no bound). Above `pos` the answer ends there: the items go no further than that transaction and `pos` in the header is `stop + 1` once reached. Below `pos` it goes back: transactions `pos - 1` down to `stop + 1` are undone, newest first, and the items are what they touched, in their state at `stop`; objects that did not exist then are flagged deleted, objects a deletion took away come back. The header's `pos` then falls (to `stop + 1`, or lower than `pos` while `more` is true), so the next request carries it back as `pos` with the same `stop`. A reader that holds the graph as of `pos` therefore holds it as of `stop` afterwards, in either direction, at the cost of the transactions between them. The graph before the first transaction cannot be asked for. Never waits: it cannot be combined with `wait` (400). |
| limit | query | integer |  | Distinct objects per page (default 10000). |
| wait | query | string |  | Long poll: when there is nothing at or after `pos` yet, hold the request for up to this many seconds (absent: 5 seconds; clamped to `limits.max_wait` in `/lg/status`; 0 or `false` answers at once; `true` is the full `limits.max_wait`; `max_wait` 0 turns long polling off) until a transaction commits, then answer as usual. A wait that runs out answers the ordinary empty page. If the server cuts the wait short because it needs the connection (pool pressure or shutdown) an empty answer also carries `Retry-After` and `Connection: close`: wait that long before asking again. After an empty answer that held the full time, ask again at once. The client's read timeout (and any gateway's idle timeout) must be longer than `wait`. |

| Status | Body | Headers | Description |
|---|---|---|---|
| 200 | Delta | `Cache-Control`, `Retry-After` | Header plus items |
| 404 | Error | `Cache-Control` | No such job, task or flow (also returned when the caller may not open the job) |
| default | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |

### `POST /lg/job/{job}/delta`

Changes since a cursor (body form). Audience: `client`. Operation ID: `deltaPost`.

Pages through the job's change log. The answer is one JSON array: a header object followed by items `[flags, entity]` (flags: 1 node, 2 edge, 4 deleted; the change to the job meta arrives first as `[0, {"meta": ..., "remove": [...]}]`, see `DeltaProps`; the header always carries the stored `enabled`, `paused` and `priority`). Send back the header's `pos` next time while `more` is true. Read-only. Parameters of this route may be given in the query string, in the JSON body, or both. The query string wins: a gateway that appends `name=value` pins that value whatever the body says. A query parameter with an empty value (`?name=` or a bare `?name`) unsets it: the default applies and the body is ignored for that field. A field repeated in the query, an unknown name, or a body that is not a JSON object is a 400 naming the field. `user` and `role` are read from the query only; a body that carries them is a 400.

| Name | In | Type | Required | Description |
|---|---|---|---|---|
| job | path | JobId | yes | Job ID (UUID) |
| user | query | string |  | Scope the request to this user: 1 to 1024 bytes of text without control characters (else 400). With no `user` the request is unscoped (trusted middleware). A job the user may not open is 404, never 403. |
| role | query | array of string |  | A role of the user (repeatable, at most 64): 1 to 1024 bytes of text without control characters (else 400). Needs `user`: a `role` without one is a 400. A write that changes a job setting records the ones the user holds in its change row (`GET /lg/manage/job/{job}/changes`). |
| pos | query | integer |  | Cursor from the previous header: the first transaction not yet delivered (0 or 1 = from the start). A page always ends on a transaction boundary; a cursor past the newest transaction gets an empty page whose `pos` is the next transaction to come (with `stop`, one past the newest reads back from the newest). |
| stop | query | integer |  | Read the graph as of this transaction (inclusive; 0 or absent: no bound). Above `pos` the answer ends there: the items go no further than that transaction and `pos` in the header is `stop + 1` once reached. Below `pos` it goes back: transactions `pos - 1` down to `stop + 1` are undone, newest first, and the items are what they touched, in their state at `stop`; objects that did not exist then are flagged deleted, objects a deletion took away come back. The header's `pos` then falls (to `stop + 1`, or lower than `pos` while `more` is true), so the next request carries it back as `pos` with the same `stop`. A reader that holds the graph as of `pos` therefore holds it as of `stop` afterwards, in either direction, at the cost of the transactions between them. The graph before the first transaction cannot be asked for. Never waits: it cannot be combined with `wait` (400). |
| limit | query | integer |  | Distinct objects per page (default 10000). |
| wait | query | string |  | Long poll: when there is nothing at or after `pos` yet, hold the request for up to this many seconds (absent: 5 seconds; clamped to `limits.max_wait` in `/lg/status`; 0 or `false` answers at once; `true` is the full `limits.max_wait`; `max_wait` 0 turns long polling off) until a transaction commits, then answer as usual. A wait that runs out answers the ordinary empty page. If the server cuts the wait short because it needs the connection (pool pressure or shutdown) an empty answer also carries `Retry-After` and `Connection: close`: wait that long before asking again. After an empty answer that held the full time, ask again at once. The client's read timeout (and any gateway's idle timeout) must be longer than `wait`. |

Request body (`application/json`): object. Same fields as the query parameters, with their JSON types. The query string wins; an empty query value unsets the field.

| Status | Body | Headers | Description |
|---|---|---|---|
| 200 | Delta | `Cache-Control`, `Retry-After` | Header plus items |
| 404 | Error | `Cache-Control` | No such job, task or flow (also returned when the caller may not open the job) |
| default | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |
| 400 | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |

### `GET /lg/job/{job}/adapters`

Adapter configuration of a job. Audience: `client`. Operation ID: `getAdapters`.
Old route: `/lg/config/<job>`.

The job's graph property `$adapters`, with each flow's progress under `status`: change it and post it back to `POST /lg/manage/job/{job}/adapters` (its `$updateID` makes that conditional). An unconfigured job answers `{"$updateID": 0}`.

| Name | In | Type | Required | Description |
|---|---|---|---|---|
| job | path | JobId | yes | Job ID (UUID) |
| user | query | string |  | Scope the request to this user: 1 to 1024 bytes of text without control characters (else 400). With no `user` the request is unscoped (trusted middleware). A job the user may not open is 404, never 403. |
| role | query | array of string |  | A role of the user (repeatable, at most 64): 1 to 1024 bytes of text without control characters (else 400). Needs `user`: a `role` without one is a 400. A write that changes a job setting records the ones the user holds in its change row (`GET /lg/manage/job/{job}/changes`). |

| Status | Body | Headers | Description |
|---|---|---|---|
| 200 | Adapters | `Cache-Control` | Adapter name to its configuration |
| 404 | Error | `Cache-Control` | No such job, task or flow (also returned when the caller may not open the job) |
| default | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |

### `GET /lg/job/{job}/adapters/{adapter}`

One adapter's configuration. Audience: `client`. Operation ID: `getAdapter`.
Old route: `/lg/config/<job>/<adapter>`.

One adapter's part of `$adapters`, with the version of the whole property. 404 when the adapter has no flow.

| Name | In | Type | Required | Description |
|---|---|---|---|---|
| job | path | JobId | yes | Job ID (UUID) |
| adapter | path | string | yes | Adapter name |
| user | query | string |  | Scope the request to this user: 1 to 1024 bytes of text without control characters (else 400). With no `user` the request is unscoped (trusted middleware). A job the user may not open is 404, never 403. |
| role | query | array of string |  | A role of the user (repeatable, at most 64): 1 to 1024 bytes of text without control characters (else 400). Needs `user`: a `role` without one is a 400. A write that changes a job setting records the ones the user holds in its change row (`GET /lg/manage/job/{job}/changes`). |

| Status | Body | Headers | Description |
|---|---|---|---|
| 200 | Adapter | `Cache-Control` | The adapter's configuration |
| 404 | Error | `Cache-Control` | No such job, task or flow (also returned when the caller may not open the job) |
| default | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |

### `GET /lg/job/{job}/tasks`

List tasks of a job. Audience: `client`. Operation ID: `listTasks`.
Old route: `/lg/task/<job>`.

A header element, then task headers in ID order. The header holds `more` (true) when more matching tasks remain, and then `cursor`, the task to continue after: page with it as `cursor` (`X-LG-More` and `X-LG-Cursor` mirror them). Every given filter must hold. A task listed because of `id`, or with `data=true`, carries a `chains` array of its records (entity objects): with `id` only the records that hold one of the IDs, with `data=true` all of them; `data=false` leaves `chains` out. A page is at most `limit` tasks (default 1000): to read them all, follow `cursor` while `more` is true.

| Name | In | Type | Required | Description |
|---|---|---|---|---|
| job | path | JobId | yes | Job ID (UUID) |
| user | query | string |  | Scope the request to this user: 1 to 1024 bytes of text without control characters (else 400). With no `user` the request is unscoped (trusted middleware). A job the user may not open is 404, never 403. |
| role | query | array of string |  | A role of the user (repeatable, at most 64): 1 to 1024 bytes of text without control characters (else 400). Needs `user`: a `role` without one is a 400. A write that changes a job setting records the ones the user holds in its change row (`GET /lg/manage/job/{job}/changes`). |
| limit | query | integer |  | Maximum number of results |
| cursor | query | string |  | Task ID to continue after: the `cursor` of the previous page's header element. |
| state | query | array of string |  | Repeatable: only tasks in one of these states (active, done, error, retry, idle, void). |
| adapter | query | array of string |  | Repeatable. Only tasks of these adapters. |
| query | query | array of string |  | Repeatable. Only tasks made from these flow queries. |
| task | query | array of string |  | Repeatable. Only these task IDs. |
| id | query | array of integer |  | Repeatable. Only tasks with a record holding one of these node or edge IDs. |
| data | query | boolean |  | `true`: include all records of each task as `chains`; `false`: none (the default is records only for an `id` selection, and only the matching ones). |

| Status | Body | Headers | Description |
|---|---|---|---|
| 200 | Tasks | `X-LG-More`, `Cache-Control`, `X-LG-Cursor` | Tasks |
| 400 | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |
| 404 | Error | `Cache-Control` | No such job, task or flow (also returned when the caller may not open the job) |
| default | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |

### `POST /lg/job/{job}/tasks`

Retry or void tasks. Audience: `client`. Operation ID: `updateTasks`.
Old route: `/lg/task/<job>`.

Selects tasks like the list (`state`, `adapter`, `task`, `id`; each a value or a list; a selector left out matches every task, but a `task`, `adapter` or `id` list that is given and empty matches none) and takes at most `limit` of them (default 1000) after `cursor`, in ID order. It answers in the shape of `GET /lg/job/{job}/tasks`: a header element, with `more` and `cursor` when more matching tasks remain (`X-LG-More` and `X-LG-Cursor` mirror them), then the tasks taken, each as it was *before* the update. `data` works as on the list: `true` adds every record to each task, `false` none, and by default only the records that hold a selected `id`. Without `update` it only lists, in a read transaction, so the same request can be sent first to see what an update would touch. With `update` it applies it to each task taken, in one transaction per request. To update every match, repeat the request while `more` is true: an update that moves the tasks out of the selection (`error` to `retry`, say) can send the same body again, and any other passes `cursor`. A user's update is only `{"state": "retry"}` or `{"state": "void"}` (anything else is 400), and it never takes an `active` task, which an adapter holds; the operator's full update is `POST /lg/manage/job/{job}/tasks`.

| Name | In | Type | Required | Description |
|---|---|---|---|---|
| job | path | JobId | yes | Job ID (UUID) |
| user | query | string |  | Scope the request to this user: 1 to 1024 bytes of text without control characters (else 400). With no `user` the request is unscoped (trusted middleware). A job the user may not open is 404, never 403. |
| role | query | array of string |  | A role of the user (repeatable, at most 64): 1 to 1024 bytes of text without control characters (else 400). Needs `user`: a `role` without one is a 400. A write that changes a job setting records the ones the user holds in its change row (`GET /lg/manage/job/{job}/changes`). |
| X-lg-sync | header | string (0, 1) |  | `1` flushes the job to disk before the response completes, whatever the server's sync mode. |

Request body (`application/json`): TaskRetry. Selector and, to change the tasks, update

| Status | Body | Headers | Description |
|---|---|---|---|
| 200 | Tasks | `X-LG-More`, `Cache-Control`, `X-LG-Cursor` | The tasks taken, as they were before any update |
| 400 | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |
| 404 | Error | `Cache-Control` | No such job, task or flow (also returned when the caller may not open the job) |
| default | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |

### `GET /lg/job/{job}/audit`

Trace who wrote what into a job. Audience: `client`. Operation ID: `listAudit`.

The audit trail: one row for every result a task was given, in the order they were written, with the task, the adapter that claimed it, when it was written, how many times the task had been handed out again, the range of transactions the result logged (`pos_before` up to, not including, `pos_after`; equal when it changed nothing), and the reason it gave (`details`). Rows outlive their task. A header element comes first: it holds `more` (true) when more matching rows remain, and then `cursor`, the sequence number to continue after: page with it as `cursor` (`X-LG-More` and `X-LG-Cursor` mirror them). Every given filter must hold. `txn` and `record` ask the other way round: which result wrote this transaction, or this node, edge or property. The adapter is the name in the claim; the reporter is not authenticated beyond that.

| Name | In | Type | Required | Description |
|---|---|---|---|---|
| job | path | JobId | yes | Job ID (UUID) |
| user | query | string |  | Scope the request to this user: 1 to 1024 bytes of text without control characters (else 400). With no `user` the request is unscoped (trusted middleware). A job the user may not open is 404, never 403. |
| role | query | array of string |  | A role of the user (repeatable, at most 64): 1 to 1024 bytes of text without control characters (else 400). Needs `user`: a `role` without one is a 400. A write that changes a job setting records the ones the user holds in its change row (`GET /lg/manage/job/{job}/changes`). |
| limit | query | integer |  | Maximum number of results |
| cursor | query | string |  | Sequence number to continue after: the `cursor` of the previous page's header element. |
| state | query | array of string |  | Repeatable: only results that left the task in one of these states (active, done, error, retry, idle, void). |
| adapter | query | array of string |  | Repeatable. Only results of tasks claimed by these adapters. |
| task | query | array of string |  | Repeatable. Only results given to these task IDs. |
| after | query | string |  | Only results written at or after this time (epoch seconds or ISO 8601 UTC). |
| before | query | string |  | Only results written before this time (epoch seconds or ISO 8601 UTC). |
| txn | query | integer |  | Only the result that logged this transaction id. |
| record | query | integer |  | Only the result that logged this node, edge or property record ID, that is the one that wrote the record (none for an ID that was never logged). |

| Status | Body | Headers | Description |
|---|---|---|---|
| 200 | Audit | `X-LG-More`, `Cache-Control`, `X-LG-Cursor` | Report rows |
| 400 | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |
| 404 | Error | `Cache-Control` | No such job, task or flow (also returned when the caller may not open the job) |
| default | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |

### `GET /lg/job/{job}/claims`

List who claimed which task, when. Audience: `client`. Operation ID: `listClaims`.

The claim log: one row for every claim that handed out a task, in the order they happened, with the task, the adapter, the `instance` string the claim gave (absent when it gave none), how many times the task had been handed out again, when it was handed out and the timeout it was given. Rows outlive their task. A claim the server could not deliver and put back keeps its row. A header element comes first: it holds `more` (true) when more matching rows remain, and then `cursor`, the sequence number to continue after: page with it as `cursor` (`X-LG-More` and `X-LG-Cursor` mirror them). Every given filter must hold. The adapter is the name in the claim and the instance is whatever string the adapter chose to give: neither is authenticated.

| Name | In | Type | Required | Description |
|---|---|---|---|---|
| job | path | JobId | yes | Job ID (UUID) |
| user | query | string |  | Scope the request to this user: 1 to 1024 bytes of text without control characters (else 400). With no `user` the request is unscoped (trusted middleware). A job the user may not open is 404, never 403. |
| role | query | array of string |  | A role of the user (repeatable, at most 64): 1 to 1024 bytes of text without control characters (else 400). Needs `user`: a `role` without one is a 400. A write that changes a job setting records the ones the user holds in its change row (`GET /lg/manage/job/{job}/changes`). |
| limit | query | integer |  | Maximum number of results |
| cursor | query | string |  | Sequence number to continue after: the `cursor` of the previous page's header element. |
| adapter | query | array of string |  | Repeatable. Only claims by these adapters. |
| instance | query | string |  | Only claims that gave this instance string. |
| task | query | array of string |  | Repeatable. Only claims of these task IDs. |
| after | query | string |  | Only claims made at or after this time (epoch seconds or ISO 8601 UTC). |
| before | query | string |  | Only claims made before this time (epoch seconds or ISO 8601 UTC). |

| Status | Body | Headers | Description |
|---|---|---|---|
| 200 | ClaimLog | `X-LG-More`, `Cache-Control`, `X-LG-Cursor` | Claim rows |
| 400 | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |
| 404 | Error | `Cache-Control` | No such job, task or flow (also returned when the caller may not open the job) |
| default | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |

### `GET /lg/job/{job}/provenance`

Find which transactions wrote the values a node or edge holds. Audience: `client`. Operation ID: `getProvenance`.

Points at properties of a node or edge, or at something inside them, and names the transactions that contribute to what each holds now (or held as of a transaction). Each `path` (repeatable) names one target, the way a `$delete` entry does: a property name, or a JSON array (starting with `[`): the property name, then any object members to descend through, and last either a member of an object or an entry of a set (an array of just the property names its whole value). With no `path`, every property of the record (not the ones starting with `$`) is a target. A target is broken into atoms: a scalar under an object member, a member of a set, an empty object or an empty set. An atom's contributor is the transaction that began the unbroken run of versions in which the atom has been there unchanged up to now: the one that wrote that value at that path or put that member in the set. A write that repeats what was there contributes nothing (1 and 1.0 are equal), a value that was removed and written again is the later write, and deleting the property starts every run over; what a transaction removed contributes nothing, so a removal shows only as the absence of a transaction. Each transaction comes with how many atoms it contributes, a sample of them (8, or as many as `sample` asks for, each with its path and value), and the row of the task result that logged it (`report`, as the audit trail gives it, plus the `instance` of the claim it answers) when a task result did, which names the task, the adapter and the adapter instance. Only the last 4096 versions of a property are read: when atoms outlive them `truncated` is true and they are credited to the oldest version read. A target that is not there is not an error: `exists` is false and `ended` names the transaction that took it away, when the history shows one. A value of more than 50000 atoms, or more than 256 targets, is refused. Slow for a property with a long history: the cost grows with the versions read and the size of the targets, not with the job. The answer also says when the record itself was made (`created`: the transaction, its time and the task result that logged it, if one did); a record that has since been deleted, or did not exist yet as of `stop`, still names the transaction that made it. Record 0 is the graph itself, whose job `meta` is traced the same way (owner `graph`, no `created`; a path other than `meta` is a 400, and no `path` means `meta` when the job has one).

| Name | In | Type | Required | Description |
|---|---|---|---|---|
| job | path | JobId | yes | Job ID (UUID) |
| user | query | string |  | Scope the request to this user: 1 to 1024 bytes of text without control characters (else 400). With no `user` the request is unscoped (trusted middleware). A job the user may not open is 404, never 403. |
| role | query | array of string |  | A role of the user (repeatable, at most 64): 1 to 1024 bytes of text without control characters (else 400). Needs `user`: a `role` without one is a 400. A write that changes a job setting records the ones the user holds in its change row (`GET /lg/manage/job/{job}/changes`). |
| record | query | integer | yes | The node or edge (its `$ID`), or 0 for the graph itself (only its `meta` can be traced). |
| path | query | array of string |  | Repeatable. A target: a property name, or a JSON array naming a value inside one, for example `["tags","red"]` (the member `red` of the set `tags`) or `["o","w"]` (the member `w` of the object `o`). The first element is the property, the last names a member or an entry, none of them is an array or object, and all but the last are strings. A value starting with `[` is read as an array; anything else is a property name. Absent: every property of the record. |
| stop | query | integer |  | Answer as of this transaction (inclusive); absent or 0 = now. A record made after it is not found (404). |
| sample | query | integer |  | How many of a transaction's atoms to list in its `sample`. Absent or 0 = 8; 50000 or more lists all of them (a view that colors every value by its writer asks for that). The listing is as large as the target. |

| Status | Body | Headers | Description |
|---|---|---|---|
| 200 | Provenance | `Cache-Control` | One element of `targets` per path, in the order given (the record's properties, in the order the job first saw their names, when none was); each lists its contributing transactions, oldest first |
| 400 | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |
| 404 | Error | `Cache-Control` | No such job, task or flow (also returned when the caller may not open the job) |
| 413 | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |
| default | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |

### `GET /lg/job/{job}/writes`

Read what each transaction wrote into a job. Audience: `client`. Operation ID: `listWrites`.

The job log, entry by entry, over a range of transactions: what each one added, set and deleted, in the order it was logged. The audit trail's rows name the range a result logged (`pos_before` up to, not including, `pos_after`); this answers what is in it. Unlike `delta`, which shows each record as it stands now, this is history: a value written and written again shows both, and a deletion is named in the transaction that made it. Every record has `$txn`, `$op` (`add`, `set` or `delete`) and `$kind` (`node`, `edge` or `prop`). A node or edge carries `$ID` and its key fields (an edge also `$srcID` and `$tgtID`); deleting a node also lists the edges that went with it, each with `$cascade`, the node's `$ID`. A property record carries `$ID` and `$on` (the node or edge that owns it), `$path` (its key, then nested keys) and `$value`, the whole value written, or for a delete the value that was removed. Graph-level properties (meta and config, which hold the access roles) are not listed. The answer is one JSON array: a header object holding `pos`, the first transaction not yet read, and `more` (true) while the range goes on past it, then the records. A page ends on a transaction boundary, so it can run past `limit`; send the header's `pos` back as `pos` to continue.

| Name | In | Type | Required | Description |
|---|---|---|---|---|
| job | path | JobId | yes | Job ID (UUID) |
| user | query | string |  | Scope the request to this user: 1 to 1024 bytes of text without control characters (else 400). With no `user` the request is unscoped (trusted middleware). A job the user may not open is 404, never 403. |
| role | query | array of string |  | A role of the user (repeatable, at most 64): 1 to 1024 bytes of text without control characters (else 400). Needs `user`: a `role` without one is a 400. A write that changes a job setting records the ones the user holds in its change row (`GET /lg/manage/job/{job}/changes`). |
| pos | query | integer |  | First transaction to read (0 or 1 = from the start). |
| end | query | integer |  | End of the range, exclusive: pass a row's `pos_after` to read up to the end of its result (0 or absent = to the end of the log). |
| limit | query | integer |  | Records per page (default 1000); the page is cut at the next transaction boundary. |

| Status | Body | Headers | Description |
|---|---|---|---|
| 200 | Writes | `Cache-Control` | Header plus records |
| 400 | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |
| 404 | Error | `Cache-Control` | No such job, task or flow (also returned when the caller may not open the job) |
| default | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |

### `GET /lg/job/{job}/tasks/{task}`

Get a task. Audience: `client`. Operation ID: `getTask`.
Old route: `GET /lg/task/<job>/<task>`.

The task as a claim answers: `[task, record, ...]`, the header object (with `job` and `priority`) followed by one array of entity objects per record. Reading does not restart the timeout.

| Name | In | Type | Required | Description |
|---|---|---|---|---|
| job | path | JobId | yes | Job ID (UUID) |
| task | path | string | yes | Task ID (a time-based UUID) |
| user | query | string |  | Scope the request to this user: 1 to 1024 bytes of text without control characters (else 400). With no `user` the request is unscoped (trusted middleware). A job the user may not open is 404, never 403. |
| role | query | array of string |  | A role of the user (repeatable, at most 64): 1 to 1024 bytes of text without control characters (else 400). Needs `user`: a `role` without one is a 400. A write that changes a job setting records the ones the user holds in its change row (`GET /lg/manage/job/{job}/changes`). |

| Status | Body | Headers | Description |
|---|---|---|---|
| 200 | array of any | `Cache-Control` | The task header, then its records |
| 404 | Error | `Cache-Control` | No such job, task or flow (also returned when the caller may not open the job) |
| default | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |

### `POST /lg/manage/job`

Create a job. Audience: `middleware`. Operation ID: `createJob`.
Old route: `POST /graph`.

Creates a job with a generated, time-ordered UUID. The body is an ingest body (see `IngestBody`); an empty body creates an empty job. A job is created enabled unless the body sets `config.enabled` false; a job created with `config.enabled: false` is staged and no adapter takes work from it until a later write sets `enabled` true. Everything up to and including the first transaction that sets `enabled` true is the job's initial input (its `boundary`), so a creation body that enables the job (the default) makes that one transaction the boundary. Property values are sets-of-scalars in arrays: an array may hold only scalars (strings, numbers, booleans, null), otherwise the whole request is a 400 `BAD_ARG` naming the path (`arrays may hold only scalars: tags[1]`) and nothing is written. A key repeated in one object keeps its last value. Writes merge: objects merge key by key, two arrays merge as a set (sorted, no duplicates), and any other change of type replaces the old value.

| Name | In | Type | Required | Description |
|---|---|---|---|---|
| user | query | string |  | Scope the request to this user: 1 to 1024 bytes of text without control characters (else 400). With no `user` the request is unscoped (trusted middleware). A job the user may not open is 404, never 403. |
| role | query | array of string |  | A role of the user (repeatable, at most 64): 1 to 1024 bytes of text without control characters (else 400). Needs `user`: a `role` without one is a 400. A write that changes a job setting records the ones the user holds in its change row (`GET /lg/manage/job/{job}/changes`). |
| actor | query | string |  | Who this write says made it, for an unscoped request: 1 to 1024 bytes of text without control characters. It goes into the change row of every transaction the write makes that changes a job setting (roles, enabled, priority, paused, config, adapters; see `GET /lg/manage/job/{job}/changes`). It is recorded, never checked. A request with a `user` ignores it: the user is the actor. |
| reason | query | string |  | Why this write was made: 1 to 256 bytes of text without control characters, kept with `actor` in the change row of every transaction the write makes that changes a job setting. |
| X-lg-sync | header | string (0, 1) |  | `1` flushes the job to disk before the response completes, whatever the server's sync mode. |

Request body (`application/json`): IngestBody. Creation body; may be empty

| Status | Body | Headers | Description |
|---|---|---|---|
| 201 | Created | `Location`, `X-LG-Job`, `Cache-Control` | Created |
| 400 | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |
| 409 | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |
| 413 | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |
| 415 | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |
| 422 | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |
| default | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |

### `DELETE /lg/manage/job`

Delete jobs by time filter. Audience: `middleware`. Operation ID: `deleteJobs`.

Deletes the jobs (the caller may open) matching all the given filters. At least one filter is required (otherwise 400). Times are epoch seconds or ISO 8601 UTC (`YYYY-MM-DD[Thh:mm:ss[.f]][Z]`); each pair is a half-open window, `*_after` inclusive and `*_before` exclusive.

| Name | In | Type | Required | Description |
|---|---|---|---|---|
| user | query | string |  | Scope the request to this user: 1 to 1024 bytes of text without control characters (else 400). With no `user` the request is unscoped (trusted middleware). A job the user may not open is 404, never 403. |
| role | query | array of string |  | A role of the user (repeatable, at most 64): 1 to 1024 bytes of text without control characters (else 400). Needs `user`: a `role` without one is a 400. A write that changes a job setting records the ones the user holds in its change row (`GET /lg/manage/job/{job}/changes`). |
| created_after | query | string |  | Created at or after this time |
| created_before | query | string |  | Created before this time |
| modified_after | query | string |  | Last modified at or after this time |
| modified_before | query | string |  | Last modified before this time |
| dry_run | query | boolean |  | List what would be deleted, delete nothing. Accepts 1/true/t/yes/y or 0/false/f/no/n (case-insensitive); an empty value means unset. |
| limit | query | integer |  | Delete at most this many; `more` is true when matches remain. |

| Status | Body | Headers | Description |
|---|---|---|---|
| 200 | BulkDeleted | `Cache-Control` | What was (or with dry_run, would be) deleted |
| 400 | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |
| default | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |

### `GET /lg/manage/usage`

Usage: disk, host, process and adapter throughput. Audience: `middleware`. Operation ID: `usage`.

A snapshot of what the instance is using plus short throughput histories, for dashboards. Not scoped to a user. Claims count successful claims; completions count tasks entering `done` or `error`. Counters are bucketed by the server clock and kept in the job index. Adapters are listed when they claimed or completed something in the last 24 hours (an adapter idle for longer has nothing left to count). The answer is streamed: if it fails part way the connection is closed and the JSON is cut short.

| Name | In | Type | Required | Description |
|---|---|---|---|---|
| adapter | query | string |  | Only this adapter's counters |
| window | query | string (minute, hour) |  | `minute`: per-minute buckets for the last hour; `hour`: per-hour buckets for the last 24 hours |
| after | query | string |  | Drop buckets that ended before this time (epoch seconds or ISO 8601 UTC) |

| Status | Body | Headers | Description |
|---|---|---|---|
| 200 | Usage | `Cache-Control` | The snapshot |
| 400 | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |
| default | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |

### `PUT /lg/manage/job/{job}`

Create a job with a chosen ID. Audience: `middleware`. Operation ID: `putJob`.
Old route: `POST /graph/<id>?create=1`.

Like `POST /lg/manage/job` but the client supplies the ID, which must be a UUID (any case, stored lower case; the all-zero UUID is reserved). An existing ID is 409. Property values are sets-of-scalars in arrays: an array may hold only scalars (strings, numbers, booleans, null), otherwise the whole request is a 400 `BAD_ARG` naming the path (`arrays may hold only scalars: tags[1]`) and nothing is written. A key repeated in one object keeps its last value. Writes merge: objects merge key by key, two arrays merge as a set (sorted, no duplicates), and any other change of type replaces the old value.

| Name | In | Type | Required | Description |
|---|---|---|---|---|
| job | path | JobId | yes | Job ID (UUID) |
| user | query | string |  | Scope the request to this user: 1 to 1024 bytes of text without control characters (else 400). With no `user` the request is unscoped (trusted middleware). A job the user may not open is 404, never 403. |
| role | query | array of string |  | A role of the user (repeatable, at most 64): 1 to 1024 bytes of text without control characters (else 400). Needs `user`: a `role` without one is a 400. A write that changes a job setting records the ones the user holds in its change row (`GET /lg/manage/job/{job}/changes`). |
| actor | query | string |  | Who this write says made it, for an unscoped request: 1 to 1024 bytes of text without control characters. It goes into the change row of every transaction the write makes that changes a job setting (roles, enabled, priority, paused, config, adapters; see `GET /lg/manage/job/{job}/changes`). It is recorded, never checked. A request with a `user` ignores it: the user is the actor. |
| reason | query | string |  | Why this write was made: 1 to 256 bytes of text without control characters, kept with `actor` in the change row of every transaction the write makes that changes a job setting. |
| X-lg-sync | header | string (0, 1) |  | `1` flushes the job to disk before the response completes, whatever the server's sync mode. |

Request body (`application/json`): IngestBody. Creation body; may be empty

| Status | Body | Headers | Description |
|---|---|---|---|
| 201 | Created | `Location`, `X-LG-Job`, `Cache-Control` | Created |
| 400 | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |
| 409 | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |
| default | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |

### `POST /lg/manage/job/{job}`

Add data to a job. Audience: `middleware`. Operation ID: `postJob`.
Old route: `POST /graph/<id>`.

Applies an ingest body atomically (all or nothing). Property values are sets-of-scalars in arrays: an array may hold only scalars (strings, numbers, booleans, null), otherwise the whole request is a 400 `BAD_ARG` naming the path (`arrays may hold only scalars: tags[1]`) and nothing is written. A key repeated in one object keeps its last value. Writes merge: objects merge key by key, two arrays merge as a set (sorted, no duplicates), and any other change of type replaces the old value.

| Name | In | Type | Required | Description |
|---|---|---|---|---|
| job | path | JobId | yes | Job ID (UUID) |
| user | query | string |  | Scope the request to this user: 1 to 1024 bytes of text without control characters (else 400). With no `user` the request is unscoped (trusted middleware). A job the user may not open is 404, never 403. |
| role | query | array of string |  | A role of the user (repeatable, at most 64): 1 to 1024 bytes of text without control characters (else 400). Needs `user`: a `role` without one is a 400. A write that changes a job setting records the ones the user holds in its change row (`GET /lg/manage/job/{job}/changes`). |
| if_pos | query | integer |  | Optimistic concurrency: apply the write only if no transaction has committed to the job since this position, else 409 `CONFLICT` and nothing is written. Take it from the `pos` of a query answer's header element, of a delta, or of an earlier write's answer; it is the job's next transaction id. Writes to data, meta and config move the position; claims, task state and flows do not, and neither does a write that changes nothing. 0 or absent: unconditional. |
| actor | query | string |  | Who this write says made it, for an unscoped request: 1 to 1024 bytes of text without control characters. It goes into the change row of every transaction the write makes that changes a job setting (roles, enabled, priority, paused, config, adapters; see `GET /lg/manage/job/{job}/changes`). It is recorded, never checked. A request with a `user` ignores it: the user is the actor. |
| reason | query | string |  | Why this write was made: 1 to 256 bytes of text without control characters, kept with `actor` in the change row of every transaction the write makes that changes a job setting. |
| X-lg-sync | header | string (0, 1) |  | `1` flushes the job to disk before the response completes, whatever the server's sync mode. |

Request body (`application/json`): IngestBody. Ingest body

| Status | Body | Headers | Description |
|---|---|---|---|
| 200 | Written | `Cache-Control` | Written |
| 400 | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |
| 404 | Error | `Cache-Control` | No such job, task or flow (also returned when the caller may not open the job) |
| 409 | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |
| 413 | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |
| 422 | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |
| 507 | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |
| default | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |

### `DELETE /lg/manage/job/{job}`

Delete a job. Audience: `middleware`. Operation ID: `deleteJob`.
Old route: `DELETE /graph/<id>`.

| Name | In | Type | Required | Description |
|---|---|---|---|---|
| job | path | JobId | yes | Job ID (UUID) |
| user | query | string |  | Scope the request to this user: 1 to 1024 bytes of text without control characters (else 400). With no `user` the request is unscoped (trusted middleware). A job the user may not open is 404, never 403. |
| role | query | array of string |  | A role of the user (repeatable, at most 64): 1 to 1024 bytes of text without control characters (else 400). Needs `user`: a `role` without one is a 400. A write that changes a job setting records the ones the user holds in its change row (`GET /lg/manage/job/{job}/changes`). |
| X-lg-sync | header | string (0, 1) |  | `1` flushes the job to disk before the response completes, whatever the server's sync mode. |

| Status | Body | Headers | Description |
|---|---|---|---|
| 204 | (no body) | `Cache-Control` | Deleted |
| 404 | Error | `Cache-Control` | No such job, task or flow (also returned when the caller may not open the job) |
| default | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |

### `POST /lg/manage/job/{job}/clone`

Clone a job. Audience: `middleware`. Operation ID: `cloneJob`.

Creates a new job from the source. Needs read access to the source. `mode` picks what is copied: `initial` (default) is the source's start conditions exactly, the log up to the source's `boundary` (the transaction after its initial input) restored under a new ID (a source that was never enabled has no boundary yet, so its whole current log is copied, and the copy has no boundary either); `query` is a selection, an export of `query`/`filter`/`stop`/`include`/`exclude`/`keep_depth`/`endpoints` imported into a new job under the source's key schema (`query` is required, and may be repeated: the selections are unioned, with the same selection rules as `GET /lg/job/{job}/export`). Both modes copy the source's current meta, adapter configuration (with fresh bookmarks) and settings, and the users and roles unless `roles=false`, or replaced by the object given as `roles` (JSON body) or the `user:role` pairs given as repeated `roles` (query string); tasks, claim state, counters and bookmarks are never copied. The copy is staged (`enabled` false) unless `enabled=true`; a copy made with `enabled=true` in `query` mode takes its own boundary at creation. `keys` (JSON body only, query mode only) overrides the copy's key schema: the same field names per list as the source, with their order, type and nullability free to change. A failure, including invalid `roles` or `keys`, leaves no job behind. Parameters come from the query string or from a JSON object body with the same names.

| Name | In | Type | Required | Description |
|---|---|---|---|---|
| job | path | JobId | yes | Job ID (UUID) |
| user | query | string |  | Scope the request to this user: 1 to 1024 bytes of text without control characters (else 400). With no `user` the request is unscoped (trusted middleware). A job the user may not open is 404, never 403. |
| role | query | array of string |  | A role of the user (repeatable, at most 64): 1 to 1024 bytes of text without control characters (else 400). Needs `user`: a `role` without one is a 400. A write that changes a job setting records the ones the user holds in its change row (`GET /lg/manage/job/{job}/changes`). |
| mode | query | string (initial, query) |  | `initial` (default): the source's start conditions up to its boundary. `query`: a selection (needs `query`). |
| job | query | string |  | ID (a UUID) of the copy; generated when not given. |
| roles | query | string |  | Repeatable. Either a boolean (`true`, the default, copies the source's users and roles; `false` gives the copy none, so a scoped caller loses access to it) or one or more `user:role` pairs that replace the copied roles (repeat the parameter; a user's pairs accumulate). A pair has exactly one `:` and neither part empty, so users and roles cannot contain `:`. A boolean does not mix with pairs, and `roles` in both the query string and the JSON body is 400. |
| enabled | query | boolean |  | Boolean. Start the copy enabled (default false: it is staged). |
| query | query | array of string |  | `query` mode: LGQL query that picks the entities (required there). Repeat the parameter (or send a JSON array) to give several: their selections are unioned. |
| filter | query | string |  | LGQL filter applied to matches, as for query; with several queries it applies to each. |
| stop | query | integer |  | `query` mode: copy the source as it was after this transaction id (inclusive; 0 or absent is the latest state, as is an id past the newest transaction). |
| include | query | array of string |  | Property names to keep (a whitelist; repeat the parameter or send a JSON array). Exact top-level names only; the value is kept whole, so a nested object or a set comes through as one value. Key fields are never filtered. Given but empty (`?include=`) keeps no properties; not given keeps all. |
| exclude | query | array of string |  | Property names to drop (exact top-level names, whole values), applied after `include`. |
| keep_depth | query | boolean |  | `query` mode: Boolean. Keep the lg-derived `$depth` of nodes (dropped by default). |
| endpoints | query | boolean |  | `query` mode: Boolean. Add the endpoint nodes of every returned edge to the selection (default false: an edge whose endpoints the queries did not return is left out). |
| actor | query | string |  | Who this write says made it, for an unscoped request: 1 to 1024 bytes of text without control characters. It goes into the change row of every transaction the write makes that changes a job setting (roles, enabled, priority, paused, config, adapters; see `GET /lg/manage/job/{job}/changes`). It is recorded, never checked. A request with a `user` ignores it: the user is the actor. |
| reason | query | string |  | Why this write was made: 1 to 256 bytes of text without control characters, kept with `actor` in the change row of every transaction the write makes that changes a job setting. |
| X-lg-sync | header | string (0, 1) |  | `1` flushes the job to disk before the response completes, whatever the server's sync mode. |

Request body (`application/json`): object. Same fields as the query parameters, with their JSON types.

| Status | Body | Headers | Description |
|---|---|---|---|
| 201 | Created | `Location`, `X-LG-Job`, `Cache-Control` | Created |
| 400 | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |
| 404 | Error | `Cache-Control` | No such job, task or flow (also returned when the caller may not open the job) |
| 409 | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |
| default | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |

### `GET /lg/manage/job/{job}/config`

Read job config. Audience: `middleware`. Operation ID: `getJobConfig`.

The composed view: enabled, priority, roles, then the other settings. Holds the roles map, so a gateway should keep it away from clients.

| Name | In | Type | Required | Description |
|---|---|---|---|---|
| job | path | JobId | yes | Job ID (UUID) |
| user | query | string |  | Scope the request to this user: 1 to 1024 bytes of text without control characters (else 400). With no `user` the request is unscoped (trusted middleware). A job the user may not open is 404, never 403. |
| role | query | array of string |  | A role of the user (repeatable, at most 64): 1 to 1024 bytes of text without control characters (else 400). Needs `user`: a `role` without one is a 400. A write that changes a job setting records the ones the user holds in its change row (`GET /lg/manage/job/{job}/changes`). |

| Status | Body | Headers | Description |
|---|---|---|---|
| 200 | JobConfig | `Cache-Control` | OK |
| 400 | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |
| 404 | Error | `Cache-Control` | No such job, task or flow (also returned when the caller may not open the job) |
| default | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |

### `POST /lg/manage/job/{job}/config`

Merge into job config. Audience: `middleware`. Operation ID: `postJobConfig`.

Body is the config object. enabled must be boolean, priority an integer 0-255, roles {user: [role, ...]}; anything else is 400. A top-level `$delete` list takes roles away and removes settings, and a top-level `$updateID` is a precondition on the config's own version (409 `CONFLICT` on a mismatch), so a config read from `GET` can be changed and posted back whole; any other top-level `$` name is 400 `RESERVED_KEY` (see `JobConfig`). Adapters are configured under `adapters` (`$adapters`). Property values are sets-of-scalars in arrays: an array may hold only scalars (strings, numbers, booleans, null), otherwise the whole request is a 400 `BAD_ARG` naming the path (`arrays may hold only scalars: tags[1]`) and nothing is written. A key repeated in one object keeps its last value. Writes merge: objects merge key by key, two arrays merge as a set (sorted, no duplicates), and any other change of type replaces the old value.

| Name | In | Type | Required | Description |
|---|---|---|---|---|
| job | path | JobId | yes | Job ID (UUID) |
| user | query | string |  | Scope the request to this user: 1 to 1024 bytes of text without control characters (else 400). With no `user` the request is unscoped (trusted middleware). A job the user may not open is 404, never 403. |
| role | query | array of string |  | A role of the user (repeatable, at most 64): 1 to 1024 bytes of text without control characters (else 400). Needs `user`: a `role` without one is a 400. A write that changes a job setting records the ones the user holds in its change row (`GET /lg/manage/job/{job}/changes`). |
| if_pos | query | integer |  | Optimistic concurrency: apply the write only if no transaction has committed to the job since this position, else 409 `CONFLICT` and nothing is written. Take it from the `pos` of a query answer's header element, of a delta, or of an earlier write's answer; it is the job's next transaction id. Writes to data, meta and config move the position; claims, task state and flows do not, and neither does a write that changes nothing. 0 or absent: unconditional. |
| actor | query | string |  | Who this write says made it, for an unscoped request: 1 to 1024 bytes of text without control characters. It goes into the change row of every transaction the write makes that changes a job setting (roles, enabled, priority, paused, config, adapters; see `GET /lg/manage/job/{job}/changes`). It is recorded, never checked. A request with a `user` ignores it: the user is the actor. |
| reason | query | string |  | Why this write was made: 1 to 256 bytes of text without control characters, kept with `actor` in the change row of every transaction the write makes that changes a job setting. |
| X-lg-sync | header | string (0, 1) |  | `1` flushes the job to disk before the response completes, whatever the server's sync mode. |

Request body (`application/json`): JobConfig. 

| Status | Body | Headers | Description |
|---|---|---|---|
| 200 | Written | `Cache-Control` | Written |
| 400 | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |
| 404 | Error | `Cache-Control` | No such job, task or flow (also returned when the caller may not open the job) |
| 409 | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |
| default | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |

### `GET /lg/manage/job/{job}/changes`

List who changed the job's settings, when and why. Audience: `middleware`. Operation ID: `listChanges`.

One row for every transaction that changed a job setting (roles, enabled, priority, paused, config or adapters), in transaction order: when, the `actor` and `reason` the write gave, and what changed, old and new values side by side. Every such transaction has a row, whichever route made it; a write that changed nothing has none. Rows are never removed, and dump, restore and an initial clone carry them. A header element comes first: it holds `more` (true) when more matching rows remain, and then `cursor`, the transaction to continue after: page with it as `cursor` (`X-LG-More` and `X-LG-Cursor` mirror them). Every given filter must hold. The actor is recorded, not authenticated. This is a manage route because the rows show every user's roles.

| Name | In | Type | Required | Description |
|---|---|---|---|---|
| job | path | JobId | yes | Job ID (UUID) |
| user | query | string |  | Scope the request to this user: 1 to 1024 bytes of text without control characters (else 400). With no `user` the request is unscoped (trusted middleware). A job the user may not open is 404, never 403. |
| role | query | array of string |  | A role of the user (repeatable, at most 64): 1 to 1024 bytes of text without control characters (else 400). Needs `user`: a `role` without one is a 400. A write that changes a job setting records the ones the user holds in its change row (`GET /lg/manage/job/{job}/changes`). |
| limit | query | integer |  | Maximum number of results |
| cursor | query | string |  | Transaction to continue after: the `cursor` of the previous page's header element. |
| key | query | array of string (roles, enabled, priority, paused, config, adapters) |  | Repeatable. Only transactions that changed one of these settings. |
| actor | query | array of string |  | Repeatable. Only changes these actors made. |
| actor_role | query | array of string |  | Repeatable. Only changes made under one of these roles (a row's `roles`). Not `role`, which scopes the request itself. |
| after | query | string |  | Only changes made at or after this time (epoch seconds or ISO 8601 UTC). |
| before | query | string |  | Only changes made before this time (epoch seconds or ISO 8601 UTC). |

| Status | Body | Headers | Description |
|---|---|---|---|
| 200 | ChangeLog | `X-LG-More`, `Cache-Control`, `X-LG-Cursor` | Change rows |
| 400 | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |
| 404 | Error | `Cache-Control` | No such job, task or flow (also returned when the caller may not open the job) |
| default | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |

### `GET /lg/manage/job/{job}/dump`

Dump a job, log-faithfully. Audience: `middleware`. Operation ID: `dumpJob`.
Old route: `GET /graph/<id>` (`Accept: application/octet-stream`).

Streams the whole job as one JSON array that reproduces the job's log exactly: every record id, the transactions that wrote them (so transaction ids reproduce too), the derived records and the timestamps, plus the job's settings change rows (`GET /lg/manage/job/{job}/changes`), flows, their buffered records and the tasks (in their compact form: lists of node/edge ids) and its boundary. The server holds one read transaction for the whole response (a consistent snapshot, also pinning the job's database pages until the client has read everything, like a query answer), so a stalled client can let the job file grow. If the stream fails after the first byte the connection is closed and the array is left truncated (invalid JSON): check that it parsed to its end. The job's hash seed is never dumped. Feed the document to `PUT /lg/manage/job/{job}/restore` to restore it as a new job; see `DumpDoc` for the format. A property version the job stores as a splice is dumped as the splice (`sp` op), so the restore reproduces the stored records. `user`/`role` scope it like any job route. Dump and restore carry everything in the job, including adapter config, roles, priority and enabled; `user`/`role` are claims, not a gate on this content, so a middleware author should not expose this route to end users (allow it only deliberately).

| Name | In | Type | Required | Description |
|---|---|---|---|---|
| job | path | JobId | yes | Job ID (UUID) |
| user | query | string |  | Scope the request to this user: 1 to 1024 bytes of text without control characters (else 400). With no `user` the request is unscoped (trusted middleware). A job the user may not open is 404, never 403. |
| role | query | array of string |  | A role of the user (repeatable, at most 64): 1 to 1024 bytes of text without control characters (else 400). Needs `user`: a `role` without one is a 400. A write that changes a job setting records the ones the user holds in its change row (`GET /lg/manage/job/{job}/changes`). |

| Status | Body | Headers | Description |
|---|---|---|---|
| 200 | DumpDoc | `Cache-Control` | The dump document |
| 400 | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |
| 404 | Error | `Cache-Control` | No such job, task or flow (also returned when the caller may not open the job) |
| default | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |

### `POST /lg/manage/job/{job}/import`

Import an lg-export document into a job. Audience: `middleware`. Operation ID: `importJob`.

Ingests a document produced by `GET /lg/job/{job}/export` into this existing job, as ordinary client writes: every node and edge gets a fresh id, merges by key with what the job already holds (an entity whose key exists has the document's properties set over its own; nothing is deleted), and derive recomputes everything derived. `$depth` (nodes) and `$cost` (edges) are plain validated client writes; any other `$`-prefixed property name is rejected. The body is the export verbatim: one JSON array of its records (`[` and `]` on lines of their own is how the export is laid out, but any JSON layout of the same array is read). It is read whole (into memory, or a temporary file past a size) before anything is applied: the header's `keys` must match the job's key schema field for field (name, type, nullability, order), else 422 `SCHEMA` (distinct from 400 `BAD_ARG`); a dump document or an unknown format version is 422 `VERSION` (a version that is not a number, or a repeated header member, is 400 `BAD_ARG`). A malformed record, an edge index out of range, a key value that does not fit its type, a duplicate property, a missing `end` trailer or one whose counts disagree, and records after the trailer are 400 `BAD_ARG` (the message names the line, counting the opening bracket as line 1); invalid JSON, or JSON that is not one array (the old JSON-lines layout, say), is 400 `PARSE`. The whole document is validated first (every check above, plus key types and `$depth`/`$cost` values) before anything is written, so a bad document changes nothing. It is then applied in one write transaction, so it lands whole or not at all (readers see none of it until it commits); the log gets a transaction boundary about every 1 MiB of records, so a flow reads a large import a piece at a time. A failure after validation (an exhausted map, 422 `LIMIT` or 507 `FULL`, a full disk, a property array holding an object) leaves the job as it was. The body is limited by `--max-restore` (413 `TOO_LARGE` over it), not `--max-body`. Content-Encoding gzip/deflate is accepted. Needs write access like `/data`. There is no key mapping or rename: the schemas must be identical.

| Name | In | Type | Required | Description |
|---|---|---|---|---|
| job | path | JobId | yes | Job ID (UUID) |
| user | query | string |  | Scope the request to this user: 1 to 1024 bytes of text without control characters (else 400). With no `user` the request is unscoped (trusted middleware). A job the user may not open is 404, never 403. |
| role | query | array of string |  | A role of the user (repeatable, at most 64): 1 to 1024 bytes of text without control characters (else 400). Needs `user`: a `role` without one is a 400. A write that changes a job setting records the ones the user holds in its change row (`GET /lg/manage/job/{job}/changes`). |
| X-lg-sync | header | string (0, 1) |  | `1` flushes the job to disk before the response completes, whatever the server's sync mode. |

Request body (`application/json`): array of object. An lg-export: one JSON array of records

| Status | Body | Headers | Description |
|---|---|---|---|
| 200 | object | `Cache-Control` | OK |
| 400 | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |
| 404 | Error | `Cache-Control` | No such job, task or flow (also returned when the caller may not open the job) |
| 413 | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |
| 415 | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |
| 422 | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |
| default | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |

### `POST /lg/manage/job/{job}/meta`

Merge into job meta. Audience: `middleware`. Operation ID: `postMeta`.
Old route: `PUT /graph/<id>/meta`.

Body is the meta object itself. Property values are sets-of-scalars in arrays: an array may hold only scalars (strings, numbers, booleans, null), otherwise the whole request is a 400 `BAD_ARG` naming the path (`arrays may hold only scalars: tags[1]`) and nothing is written. A key repeated in one object keeps its last value. Writes merge: objects merge key by key, two arrays merge as a set (sorted, no duplicates), and any other change of type replaces the old value. A top-level `$delete` list removes from the meta after the merge, as on a node record: each entry is a member name, or a path of member names ending in a member or a set entry (`{"$delete": ["draft", ["tags", "old"]]}`); what is not there is left alone and an emptied container stays. A member the body also sets is a 400, and a refused list writes nothing. A top-level `$updateID` is a precondition on the meta's own version (409 `CONFLICT` on a mismatch), so a meta read from `GET /lg/job/{job}/meta` can be changed and posted back whole; its `$last_modified` is ignored, any other top-level `$` name is 400 `RESERVED_KEY`, and deeper down a `$` name is data.

| Name | In | Type | Required | Description |
|---|---|---|---|---|
| job | path | JobId | yes | Job ID (UUID) |
| user | query | string |  | Scope the request to this user: 1 to 1024 bytes of text without control characters (else 400). With no `user` the request is unscoped (trusted middleware). A job the user may not open is 404, never 403. |
| role | query | array of string |  | A role of the user (repeatable, at most 64): 1 to 1024 bytes of text without control characters (else 400). Needs `user`: a `role` without one is a 400. A write that changes a job setting records the ones the user holds in its change row (`GET /lg/manage/job/{job}/changes`). |
| if_pos | query | integer |  | Optimistic concurrency: apply the write only if no transaction has committed to the job since this position, else 409 `CONFLICT` and nothing is written. Take it from the `pos` of a query answer's header element, of a delta, or of an earlier write's answer; it is the job's next transaction id. Writes to data, meta and config move the position; claims, task state and flows do not, and neither does a write that changes nothing. 0 or absent: unconditional. |
| X-lg-sync | header | string (0, 1) |  | `1` flushes the job to disk before the response completes, whatever the server's sync mode. |

Request body (`application/json`): Meta. 

| Status | Body | Headers | Description |
|---|---|---|---|
| 200 | Written | `Cache-Control` | Written |
| 400 | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |
| 404 | Error | `Cache-Control` | No such job, task or flow (also returned when the caller may not open the job) |
| 409 | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |
| default | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |

### `PUT /lg/manage/job/{job}/restore`

Restore a job from a dump document. Audience: `middleware`. Operation ID: `restoreJob`.
Old route: `PUT /graph/<id>` (a binary upload).

Creates the job named by the path from a dump document (`GET /lg/manage/job/{job}/dump`) and replays it at the graph level, so the new job's log has the same record ids, transactions (and so transaction ids) and derived records as the source. The id in the path is the new job's; the id inside the document is ignored. `created` and `modified` are taken from the document unless `restamp=true`, which sets both to now. An existing id is 409. The job is built in a temporary file and published only when the whole document replayed and checked out, so a malformed, truncated or inconsistent document leaves no job behind: structural problems are 400 `BAD_ARG`, a document of any other format version (including an `lg-export` selection from `GET /lg/job/{job}/export`, which has no history and cannot be restored) is 422 `VERSION`, and a log that does not replay to the ids and counts the document claims, or whose settings changes are not the change rows it lists, is 422 `DIVERGED`. The body is limited by `--max-restore` (default 1 GiB of JSON text; 413 `TOO_LARGE` over it), not by `--max-body`, and may nest `max_depth + 3` levels because the dump envelope wraps stored values three levels deep. Content-Encoding gzip/deflate is accepted; the inflated size counts against `--max-restore`. `user`/`role` do not apply to a job that does not exist yet and are not checked. Dump and restore carry everything in the job, including adapter config, roles, priority and enabled; `user`/`role` are claims, not a gate on this content, so a middleware author should not expose this route to end users (allow it only deliberately). A property whose array holds an object or array, or whose array is unsorted or repeats an element, is rejected as malformed (400), as is a repeated object key, and so is a splice whose parent is not the current version of the same owner and key, whose range lies outside that value, or whose result is not a valid stored value.

| Name | In | Type | Required | Description |
|---|---|---|---|---|
| job | path | JobId | yes | Job ID (UUID) |
| user | query | string |  | Scope the request to this user: 1 to 1024 bytes of text without control characters (else 400). With no `user` the request is unscoped (trusted middleware). A job the user may not open is 404, never 403. |
| role | query | array of string |  | A role of the user (repeatable, at most 64): 1 to 1024 bytes of text without control characters (else 400). Needs `user`: a `role` without one is a 400. A write that changes a job setting records the ones the user holds in its change row (`GET /lg/manage/job/{job}/changes`). |
| X-lg-sync | header | string (0, 1) |  | `1` flushes the job to disk before the response completes, whatever the server's sync mode. |
| restamp | query | boolean |  | Boolean (`1`, `true`, `t`, `yes` or `y`, or `0`, `false`, `f`, `no` or `n`; case-insensitive). Set `created` and `modified` to the restore time instead of keeping the dumped values. |

Request body (`application/json`): DumpDoc. A dump document

| Status | Body | Headers | Description |
|---|---|---|---|
| 201 | Created | `Location`, `X-LG-Job`, `Cache-Control` | Created |
| 400 | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |
| 409 | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |
| 413 | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |
| 415 | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |
| 422 | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |
| default | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |

### `POST /lg/manage/job/{job}/adapters`

Configure adapters. Audience: `middleware`. Operation ID: `postAdapters`.
Old route: `/lg/config/<job>`.

The configuration is the job's graph property `$adapters`, so it has a version and a history like meta and config; each flow's progress lives beside it and is not part of it. An adapter has one current flow, the one its `query` names, and keeps every flow it had (flows are never deleted). Setting `query` to another makes that flow current, as lg-lite did: a new query takes the settings the write leaves out from the old current flow and continues from its position, and the old one is retired (`autotask` false) and drains its buffer and open tasks, unless `drain` is false. Settings given beside `query` apply to the current flow; `flows` adjusts any existing flow in place. `pos` rewinds a flow and drops its buffer; changing `filter` keeps the buffer. A top-level `$updateID` is a precondition on the whole property (409 `CONFLICT` on a mismatch), so a read can be changed and posted back; posted back unchanged it writes nothing. `$last_modified` is ignored, `$delete` is 400 (flows are never removed) and any other top-level `$` name is 400 `RESERVED_KEY`. An unknown member is 400 `BAD_ARG` (a typo is not taken as a default). All or nothing. Each task records the `$updateID` its flow's settings last changed in as `adapters_rev`. The answer is `{"pos": N}`, as for the other job writes.

| Name | In | Type | Required | Description |
|---|---|---|---|---|
| job | path | JobId | yes | Job ID (UUID) |
| user | query | string |  | Scope the request to this user: 1 to 1024 bytes of text without control characters (else 400). With no `user` the request is unscoped (trusted middleware). A job the user may not open is 404, never 403. |
| role | query | array of string |  | A role of the user (repeatable, at most 64): 1 to 1024 bytes of text without control characters (else 400). Needs `user`: a `role` without one is a 400. A write that changes a job setting records the ones the user holds in its change row (`GET /lg/manage/job/{job}/changes`). |
| if_pos | query | integer |  | Optimistic concurrency: apply the write only if no transaction has committed to the job since this position, else 409 `CONFLICT` and nothing is written. Take it from the `pos` of a query answer's header element, of a delta, or of an earlier write's answer; it is the job's next transaction id. Writes to data, meta and config move the position; claims, task state and flows do not, and neither does a write that changes nothing. 0 or absent: unconditional. |
| actor | query | string |  | Who this write says made it, for an unscoped request: 1 to 1024 bytes of text without control characters. It goes into the change row of every transaction the write makes that changes a job setting (roles, enabled, priority, paused, config, adapters; see `GET /lg/manage/job/{job}/changes`). It is recorded, never checked. A request with a `user` ignores it: the user is the actor. |
| reason | query | string |  | Why this write was made: 1 to 256 bytes of text without control characters, kept with `actor` in the change row of every transaction the write makes that changes a job setting. |
| X-lg-sync | header | string (0, 1) |  | `1` flushes the job to disk before the response completes, whatever the server's sync mode. |

Request body (`application/json`): AdaptersConfigBody. Adapter name to its configuration

| Status | Body | Headers | Description |
|---|---|---|---|
| 200 | Written | `Cache-Control` | Written |
| 400 | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |
| 404 | Error | `Cache-Control` | No such job, task or flow (also returned when the caller may not open the job) |
| 409 | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |
| default | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |

### `POST /lg/manage/job/{job}/adapters/{adapter}`

Configure one adapter. Audience: `middleware`. Operation ID: `postAdapter`.
Old route: `/lg/config/<job>/<adapter>`.

One adapter's configuration, as a member of the all-adapters form (see there for the rules); its `$updateID` is the whole property's, as `GET /lg/job/{job}/adapters/{adapter}` shows it. The answer is `{"pos": N}`.

| Name | In | Type | Required | Description |
|---|---|---|---|---|
| job | path | JobId | yes | Job ID (UUID) |
| adapter | path | string | yes | Adapter name |
| user | query | string |  | Scope the request to this user: 1 to 1024 bytes of text without control characters (else 400). With no `user` the request is unscoped (trusted middleware). A job the user may not open is 404, never 403. |
| role | query | array of string |  | A role of the user (repeatable, at most 64): 1 to 1024 bytes of text without control characters (else 400). Needs `user`: a `role` without one is a 400. A write that changes a job setting records the ones the user holds in its change row (`GET /lg/manage/job/{job}/changes`). |
| if_pos | query | integer |  | Optimistic concurrency: apply the write only if no transaction has committed to the job since this position, else 409 `CONFLICT` and nothing is written. Take it from the `pos` of a query answer's header element, of a delta, or of an earlier write's answer; it is the job's next transaction id. Writes to data, meta and config move the position; claims, task state and flows do not, and neither does a write that changes nothing. 0 or absent: unconditional. |
| actor | query | string |  | Who this write says made it, for an unscoped request: 1 to 1024 bytes of text without control characters. It goes into the change row of every transaction the write makes that changes a job setting (roles, enabled, priority, paused, config, adapters; see `GET /lg/manage/job/{job}/changes`). It is recorded, never checked. A request with a `user` ignores it: the user is the actor. |
| reason | query | string |  | Why this write was made: 1 to 256 bytes of text without control characters, kept with `actor` in the change row of every transaction the write makes that changes a job setting. |
| X-lg-sync | header | string (0, 1) |  | `1` flushes the job to disk before the response completes, whatever the server's sync mode. |

Request body (`application/json`): AdapterConfigBody. The adapter's configuration

| Status | Body | Headers | Description |
|---|---|---|---|
| 200 | Written | `Cache-Control` | Written |
| 400 | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |
| 404 | Error | `Cache-Control` | No such job, task or flow (also returned when the caller may not open the job) |
| 409 | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |
| default | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |

### `GET /lg/adapter`

Backlog of every adapter. Audience: `system`. Operation ID: `backlog`.
Old route: `GET /lg`.

The backlog, for sizing adapter farms: for each adapter and each of its flow queries, `ready` is how many running jobs (enabled and not paused) have work a claim could take now, and `active` how many tasks are out with adapters in running jobs. Work a claim could take now is a task waiting to retry, an active task whose timeout has passed, buffered records, or stream the flow has not read; a task still leased to an adapter is `active`, not `ready`, until its timeout passes (one with no timeout never is), and idle, void, done and error tasks never count. The query is the adapter's flow query in that job, `""` for tasks of an adapter with no flow there. A query with neither is left out. Disabled jobs and disabled flows are not counted. Answered from the job index without opening jobs. Unscoped: adapters are system processes and see every job; `user` and `role` are a 400.

| Status | Body | Headers | Description |
|---|---|---|---|
| 200 | object | `Cache-Control` | Adapter, then query, then `ready` and `active` |
| default | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |

### `GET /lg/adapter/{adapter}`

Backlog of one adapter. Audience: `system`. Operation ID: `adapterBacklog`.

One adapter's part of `GET /lg/adapter`: `{query: {ready, active}}`, `{}` when it has none. Unscoped, like the rest of `/lg/adapter`.

| Name | In | Type | Required | Description |
|---|---|---|---|---|
| adapter | path | string | yes | Adapter name |

| Status | Body | Headers | Description |
|---|---|---|---|
| 200 | Backlog | `Cache-Control` | Query, then `ready` and `active` |
| default | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |

### `POST /lg/adapter/{adapter}`

Claim a task. Audience: `system`. Operation ID: `claimTask`.
Old route: `GET /lg/adapter/<a>`.

An adapter claims a task: lgd hands out a claimable task of this adapter from any job, marks it active and gives the adapter a lease of `timeout` seconds on it (a touch renews the lease; when it runs out, the task can be claimed again). A job with nothing claimable but a flow for this adapter makes the task now: it takes buffered records first, then reads the flow's query forward from its position one transaction at a time until the task holds `limit` records or the graph ends, stopping at the end of the transaction that fills it; matches of that transaction that did not fit are buffered for the next claim. Jobs are served by priority: the job `config.priority` (0-255, default 100, higher first) decides, and a lower level is reached only when no job above it has claimable work. Jobs at the same priority take turns, each claim going to the next job (in job ID order, wrapping) after the one last claimed at that level, so none is starved. Disabled jobs (`config.enabled` false) are skipped. A priority or enabled change applies from the next claim. If the job index cannot be used, the order is priority then job ID with no rotation. `204` when nothing is claimable, after holding the request for `wait` (5 seconds when the request does not say; `wait=0` answers at once). The answer is `[task, [entity, ...], ...]`: the task header (with `job`, `priority` and any requested `meta` and `config`), then one array of entities per record; `Location` names the task and `X-LG-Priority` is the job's priority. (`GET` on this path is the adapter's backlog.) Claimed tasks come with `Location: /lg/adapter/{adapter}/{job}/{task}`, where the adapter reports on the task. Parameters of this route may be given in the query string, in the JSON body, or both. The query string wins: a gateway that appends `name=value` pins that value whatever the body says. A query parameter with an empty value (`?name=` or a bare `?name`) unsets it: the default applies and the body is ignored for that field. A repeatable field given in the query replaces the body's list wholesale (`?name=` pins an empty list). A field repeated in the query, an unknown name, or a body that is not a JSON object is a 400 naming the field. The route is unscoped: `user` and `role` are a 400, in the query or the body.

| Name | In | Type | Required | Description |
|---|---|---|---|---|
| adapter | path | string | yes | Adapter name |
| timeout | query | number |  | Timeout in seconds. Absent: the flow's `timeout` for this adapter in the job (60 unless set). 0: the task never expires (no timeout; it stays active until a result, retry or delete). |
| meta | query | array of string |  | Repeatable. Copy this key of the job meta, as of the task's newest record, into the task envelope as `meta.<key>` (missing keys omitted); `meta.$updateID` says which version that was. |
| config | query | array of string |  | Repeatable. Copy this key of the job config settings, as they are now, into the envelope as `config.<key>` (roles is never copied); `config.$updateID` says which version that was. |
| query | query | array of string |  | Repeatable. Claim only tasks of flows with one of these queries (tasks of a retired flow can be drained this way). A job is skipped unless its index says it has work for one of them. |
| ignore | query | array of string |  | Repeatable. Task IDs not to hand out (for example ones this worker already gave up on). |
| job | query | array of string |  | Repeatable. Claim only from these jobs, tried in the given order, ignoring the job index and priority. Jobs that are disabled are skipped as usual. |
| limit | query | integer |  | Most records in the task made by this claim, buffered and streamed alike, instead of the flow's `limit` (at most 100000, as a flow's own). Only affects a task built now; an open task keeps the records it has. |
| wait | query | string |  | Long poll: when nothing is claimable, hold the request for up to this many seconds (absent: 5 seconds; clamped to `limits.max_wait` in `/lg/status`; 0 or `false` answers at once; `true` is the full `limits.max_wait`; `max_wait` 0 turns long polling off) until a task may be claimable (a write to a job, a new job, a flow or enable change, a task timeout running out), then claim as usual. A wait that runs out answers `204`. If the server cuts the wait short because it needs the connection (pool pressure or shutdown) a `204` also carries `Retry-After` and `Connection: close`: wait that long before asking again. After a `204` that held the full time, ask again at once. The client's read timeout (and any gateway's idle timeout) must be longer than `wait`. |
| instance | query | string |  | Names the adapter process that is claiming, for the claim log (`GET /lg/job/{job}/claims`): a hostname, a pid, a worker name. 1 to 255 bytes of text without control characters, else `400`. Every job keeps a copy of each distinct string it is given, so use a stable identity (a host, a worker slot) and not a value that changes each claim (a timestamp, a request id). |

Request body (`application/json`): object. Same fields as the query parameters. `meta`, `config`, `query`, `ignore` and `job` take a string or a list of strings. The query string wins; an empty query value unsets the field (`?meta=` pins an empty list).

| Status | Body | Headers | Description |
|---|---|---|---|
| 200 | ClaimResult | `Location`, `Cache-Control`, `X-LG-Priority` | Claimed task and its records |
| 204 | (no body) | `Cache-Control`, `Retry-After` | Nothing to claim |
| 400 | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |
| default | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |

### `GET /lg/adapter/{adapter}/{job}/{task}`

Get the adapter's task. Audience: `system`. Operation ID: `getAdapterTask`.
Old route: `GET /lg/task/<job>/<task>`.

The adapter's own task, as a claim answers: `[task, record, ...]`, the header object (with `job` and `priority`) followed by one array of entity objects per record. `meta` and `config` add those members of the job's meta and config to the header, as on a claim. Another adapter's task is a 404, as is a missing one. Reading does not restart the timeout. Unscoped, like the rest of `/lg/adapter`: `user` and `role` are a 400.

| Name | In | Type | Required | Description |
|---|---|---|---|---|
| adapter | path | string | yes | Adapter name |
| job | path | JobId | yes | Job ID (UUID) |
| task | path | string | yes | Task ID (a time-based UUID) |
| meta | query | array of string |  | Repeatable. Copy this key of the job meta, as of the task's newest record, into the task envelope as `meta.<key>` (missing keys omitted); `meta.$updateID` says which version that was. |
| config | query | array of string |  | Repeatable. Copy this key of the job config settings, as they are now, into the envelope as `config.<key>` (roles is never copied); `config.$updateID` says which version that was. |

| Status | Body | Headers | Description |
|---|---|---|---|
| 200 | array of any | `Cache-Control` | The task header, then its records |
| 404 | Error | `Cache-Control` | No such job, task or flow (also returned when the caller may not open the job) |
| default | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |
| 400 | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |

### `POST /lg/adapter/{adapter}/{job}/{task}`

Post a task result. Audience: `system`. Operation ID: `postTask`.
Old route: `POST /lg/task/<job>/<task>`.

The body takes `meta` (job metadata) and graph data (`chains`, `nodes`, `edges`) plus `state` (default `done`), `details`, `touch` and `timeout` (see the schema). It cannot change `config`, adapter flows or the key schema. The state is checked before anything is written: a refused post changes nothing. The keepalive is a post of `{"state": ["active"]}`: the task stays active and `touch` (default true) restarts its timeout; add `timeout` to extend the lease or `details` to report progress. A task that is no longer active refuses it with 400, which tells the adapter it lost the task. lg-lite's keepalive was a `HEAD`, which is meant to change nothing, so it is gone. A post needs a body: without one it is a 400, so a keepalive that loses its body cannot finish the task. Property values are sets-of-scalars in arrays: an array may hold only scalars (strings, numbers, booleans, null), otherwise the whole request is a 400 `BAD_ARG` naming the path (`arrays may hold only scalars: tags[1]`) and nothing is written. A key repeated in one object keeps its last value. Any other member is 400 `BAD_ARG`. The task must be this adapter's: another adapter's task is a 404, as is a missing one. Unscoped, like the rest of `/lg/adapter`: `user` and `role` are a 400.

| Name | In | Type | Required | Description |
|---|---|---|---|---|
| adapter | path | string | yes | Adapter name |
| job | path | JobId | yes | Job ID (UUID) |
| task | path | string | yes | Task ID (a time-based UUID) |
| X-lg-sync | header | string (0, 1) |  | `1` flushes the job to disk before the response completes, whatever the server's sync mode. |

Request body (`application/json`): TaskResult. Result

| Status | Body | Headers | Description |
|---|---|---|---|
| 200 | Written | `Cache-Control` | Written |
| 400 | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |
| 404 | Error | `Cache-Control` | No such job, task or flow (also returned when the caller may not open the job) |
| 409 | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |
| default | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |

### `POST /lg/adapter/{adapter}/{job}/{task}/touch`

Touch a task (renew its lease). Audience: `system`. Operation ID: `touchTask`.
Old route: `HEAD /lg/task/<job>/<task>`.

The keepalive for work that can outlast the task's lease: an active task's lease starts over at its `timeout`, as if it had just been claimed. Touch at less than half the timeout. Nothing else changes: the state, details and graph are left alone and no audit row is written (a touch is no result; to report progress, post `{"state": ["active"], "details": ...}` to the task). The body is optional; its only member may be `timeout` (seconds; `0` or `null`: the task never expires), which replaces the task's timeout. A task that is no longer active is refused with 400 (`current task state 'retry' not in allowed: active`): stop working on it. Another adapter's task is a 404. The answer is the task header, with `job`; its `timeout` is how long the task now has.

| Name | In | Type | Required | Description |
|---|---|---|---|---|
| adapter | path | string | yes | Adapter name |
| job | path | JobId | yes | Job ID (UUID) |
| task | path | string | yes | Task ID (a time-based UUID) |
| X-lg-sync | header | string (0, 1) |  | `1` flushes the job to disk before the response completes, whatever the server's sync mode. |

Request body (`application/json`): object. Optional: a new timeout

| Status | Body | Headers | Description |
|---|---|---|---|
| 200 | Task | `Cache-Control` | The task header |
| 400 | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |
| 404 | Error | `Cache-Control` | No such job, task or flow (also returned when the caller may not open the job) |
| default | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |

### `POST /lg/manage/job/{job}/tasks`

Update tasks. Audience: `middleware`. Operation ID: `manageTasks`.
Old route: `/lg/task/<job>` (any update).

Selects tasks like the list (`state`, `adapter`, `task`, `id`; each a value or a list; a selector left out matches every task, but a `task`, `adapter` or `id` list that is given and empty matches none) and takes at most `limit` of them (default 1000) after `cursor`, in ID order. It answers in the shape of `GET /lg/job/{job}/tasks`: a header element, with `more` and `cursor` when more matching tasks remain (`X-LG-More` and `X-LG-Cursor` mirror them), then the tasks taken, each as it was *before* the update. `data` works as on the list: `true` adds every record to each task, `false` none, and by default only the records that hold a selected `id`. Without `update` it only lists, in a read transaction, so the same request can be sent first to see what an update would touch. With `update` it applies it to each task taken, in one transaction per request. To update every match, repeat the request while `more` is true: an update that moves the tasks out of the selection (`error` to `retry`, say) can send the same body again, and any other passes `cursor`. `update` needs at least one member: `state` (any but `delete`: deleting is `DELETE /lg/manage/job/{job}/tasks`), `touch` (restart the timeout of an active task), `timeout` (the tasks' timeout in seconds for later extensions; 0 or null: the task never expires), `details` (a string; null clears it) and `retry` (`true` counts one more retry; a number sets the count). Unlike the user's form it takes active tasks too.

| Name | In | Type | Required | Description |
|---|---|---|---|---|
| job | path | JobId | yes | Job ID (UUID) |
| user | query | string |  | Scope the request to this user: 1 to 1024 bytes of text without control characters (else 400). With no `user` the request is unscoped (trusted middleware). A job the user may not open is 404, never 403. |
| role | query | array of string |  | A role of the user (repeatable, at most 64): 1 to 1024 bytes of text without control characters (else 400). Needs `user`: a `role` without one is a 400. A write that changes a job setting records the ones the user holds in its change row (`GET /lg/manage/job/{job}/changes`). |
| X-lg-sync | header | string (0, 1) |  | `1` flushes the job to disk before the response completes, whatever the server's sync mode. |

Request body (`application/json`): TaskUpdate. Selector and, to change the tasks, update

| Status | Body | Headers | Description |
|---|---|---|---|
| 200 | Tasks | `X-LG-More`, `Cache-Control`, `X-LG-Cursor` | The tasks taken, as they were before any update |
| 400 | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |
| 404 | Error | `Cache-Control` | No such job, task or flow (also returned when the caller may not open the job) |
| default | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |

### `DELETE /lg/manage/job/{job}/tasks`

Delete tasks. Audience: `middleware`. Operation ID: `deleteTasks`.
Old route: `/lg/task/<job>` (bulk update to `delete`).

Deletes the tasks the selectors match (`state`, `adapter`, `task`, `id`, as on the task list), at most `limit` (default 1000) after `cursor`, in ID order, in one transaction. It answers in the shape of `GET /lg/job/{job}/tasks`: a header element, with `more` and `cursor` when more matching tasks remain (`X-LG-More` and `X-LG-Cursor` mirror them), then each task deleted, as it was; `data` as on the list. To delete every match, repeat the request while `more` is true. Deleting tasks is only ever a `DELETE` under `/lg/manage/job/{job}/tasks`: users retry or void, adapters finish their own tasks, and a site that keeps its task history refuses this method there.

| Name | In | Type | Required | Description |
|---|---|---|---|---|
| job | path | JobId | yes | Job ID (UUID) |
| user | query | string |  | Scope the request to this user: 1 to 1024 bytes of text without control characters (else 400). With no `user` the request is unscoped (trusted middleware). A job the user may not open is 404, never 403. |
| role | query | array of string |  | A role of the user (repeatable, at most 64): 1 to 1024 bytes of text without control characters (else 400). Needs `user`: a `role` without one is a 400. A write that changes a job setting records the ones the user holds in its change row (`GET /lg/manage/job/{job}/changes`). |
| X-lg-sync | header | string (0, 1) |  | `1` flushes the job to disk before the response completes, whatever the server's sync mode. |
| limit | query | integer |  | Maximum number of results |
| cursor | query | string |  | Task ID to continue after: the `cursor` of the previous page's header element. |
| state | query | array of string |  | Repeatable: only tasks in one of these states (active, done, error, retry, idle, void). |
| adapter | query | array of string |  | Repeatable. Only tasks of these adapters. |
| query | query | array of string |  | Repeatable. Only tasks made from these flow queries. |
| task | query | array of string |  | Repeatable. Only these task IDs. |
| id | query | array of integer |  | Repeatable. Only tasks with a record holding one of these node or edge IDs. |
| data | query | boolean |  | `true`: include all records of each task as `chains`; `false`: none (the default is records only for an `id` selection, and only the matching ones). |

| Status | Body | Headers | Description |
|---|---|---|---|
| 200 | Tasks | `X-LG-More`, `Cache-Control`, `X-LG-Cursor` | The tasks deleted, as they were |
| 400 | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |
| 404 | Error | `Cache-Control` | No such job, task or flow (also returned when the caller may not open the job) |
| default | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |

### `DELETE /lg/manage/job/{job}/tasks/{task}`

Delete a task. Audience: `middleware`. Operation ID: `deleteTask`.
Old route: `DELETE /lg/task/<job>/<task>`.

Deletes the task, whichever adapter's. A missing task is a 404.

| Name | In | Type | Required | Description |
|---|---|---|---|---|
| job | path | JobId | yes | Job ID (UUID) |
| task | path | string | yes | Task ID (a time-based UUID) |
| user | query | string |  | Scope the request to this user: 1 to 1024 bytes of text without control characters (else 400). With no `user` the request is unscoped (trusted middleware). A job the user may not open is 404, never 403. |
| role | query | array of string |  | A role of the user (repeatable, at most 64): 1 to 1024 bytes of text without control characters (else 400). Needs `user`: a `role` without one is a 400. A write that changes a job setting records the ones the user holds in its change row (`GET /lg/manage/job/{job}/changes`). |
| X-lg-sync | header | string (0, 1) |  | `1` flushes the job to disk before the response completes, whatever the server's sync mode. |

| Status | Body | Headers | Description |
|---|---|---|---|
| 204 | (no body) | `Cache-Control` | Deleted |
| 404 | Error | `Cache-Control` | No such job, task or flow (also returned when the caller may not open the job) |
| default | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |

### `POST /lg/manage/job/{job}/data`

Write graph data only. Audience: `middleware`. Operation ID: `postData`.

Accepts `chains`, `nodes` and `edges` and nothing else, so the middleware can pass on a user's write, after whatever checks the site wants, without letting it reach meta, config or adapters (the full `POST /lg/manage/job/{job}` takes those). Needs write access; pass the user's `user` so the write is checked against, and recorded as, theirs. Property values are sets-of-scalars in arrays: an array may hold only scalars (strings, numbers, booleans, null), otherwise the whole request is a 400 `BAD_ARG` naming the path (`arrays may hold only scalars: tags[1]`) and nothing is written. A key repeated in one object keeps its last value. Writes merge: objects merge key by key, two arrays merge as a set (sorted, no duplicates), and any other change of type replaces the old value.

| Name | In | Type | Required | Description |
|---|---|---|---|---|
| job | path | JobId | yes | Job ID (UUID) |
| user | query | string |  | Scope the request to this user: 1 to 1024 bytes of text without control characters (else 400). With no `user` the request is unscoped (trusted middleware). A job the user may not open is 404, never 403. |
| role | query | array of string |  | A role of the user (repeatable, at most 64): 1 to 1024 bytes of text without control characters (else 400). Needs `user`: a `role` without one is a 400. A write that changes a job setting records the ones the user holds in its change row (`GET /lg/manage/job/{job}/changes`). |
| if_pos | query | integer |  | Optimistic concurrency: apply the write only if no transaction has committed to the job since this position, else 409 `CONFLICT` and nothing is written. Take it from the `pos` of a query answer's header element, of a delta, or of an earlier write's answer; it is the job's next transaction id. Writes to data, meta and config move the position; claims, task state and flows do not, and neither does a write that changes nothing. 0 or absent: unconditional. |
| X-lg-sync | header | string (0, 1) |  | `1` flushes the job to disk before the response completes, whatever the server's sync mode. |

Request body (`application/json`): DataBody. 

| Status | Body | Headers | Description |
|---|---|---|---|
| 200 | Written | `Cache-Control` | Written |
| 400 | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |
| 404 | Error | `Cache-Control` | No such job, task or flow (also returned when the caller may not open the job) |
| 409 | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |
| default | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |

### `POST /lg/manage/job/{job}/adapters/{adapter}/inject`

Inject records into a flow. Audience: `middleware`. Operation ID: `injectTasks`.
Old route: `/lg/adapter/<a>/<job>`.

Pushes work onto a flow's buffer, for claims to turn into tasks (buffered records come before the flow's stream; see `qlen` of the flow). It runs a flow's query over the whole graph and pushes every match, whatever the flow's `pos`, `enabled` and `autotask` say and without moving `pos`: the flow is the one with the given `query`, else the adapter's current flow, and `filter` narrows it (trailer items appended to the flow's query, such as `1($ID=8)` to inject the matches that start at one node). The flow's own stored filter is not applied: it limits what the flow makes by itself. The answer is `{"chains": n}`, the number of matches pushed. A claim then packs buffered records into tasks of up to the flow's `limit`. The whole graph is read in one write transaction, so on a very large graph this is one large write. 404 when the adapter has no such flow in the job. Parameters of this route may be given in the query string, in the JSON body, or both. The query string wins: a gateway that appends `name=value` pins that value whatever the body says. A query parameter with an empty value (`?name=` or a bare `?name`) unsets it: the default applies and the body is ignored for that field. A field repeated in the query, an unknown name, or a body that is not a JSON object is a 400 naming the field. Needs write access. It is a manage route because it makes work: the middleware decides whether a user may start a run, and how large.

| Name | In | Type | Required | Description |
|---|---|---|---|---|
| job | path | JobId | yes | Job ID (UUID) |
| adapter | path | string | yes | Adapter name |
| user | query | string |  | Scope the request to this user: 1 to 1024 bytes of text without control characters (else 400). With no `user` the request is unscoped (trusted middleware). A job the user may not open is 404, never 403. |
| role | query | array of string |  | A role of the user (repeatable, at most 64): 1 to 1024 bytes of text without control characters (else 400). Needs `user`: a `role` without one is a 400. A write that changes a job setting records the ones the user holds in its change row (`GET /lg/manage/job/{job}/changes`). |
| X-lg-sync | header | string (0, 1) |  | `1` flushes the job to disk before the response completes, whatever the server's sync mode. |
| query | query | string |  | Select the adapter's flow with this query instead of the current one (404 if there is none). It selects only; use `filter` to narrow what is injected. |
| filter | query | string |  | LGQL trailer items appended to the flow's query for this run, such as `1($ID=8)` or `1(value='x')`; the flow's stored filter is not used. |

Request body (`application/json`): object. Same fields as the query parameters. The query string wins; an empty query value unsets the field.

| Status | Body | Headers | Description |
|---|---|---|---|
| 200 | object | `Cache-Control` | `{"chains": n}`: the matches pushed |
| 400 | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |
| 404 | Error | `Cache-Control` | No such job, task or flow (also returned when the caller may not open the job) |
| default | Error | `Cache-Control` | JSON `{"error": NAME, "message": ..., "offset": N}` (`offset` only for parse errors). Statuses: PARSE, BAD_ARG, RESERVED_KEY 400; NOT_FOUND 404 (a job the caller may not open is also 404); EXISTS, CONFLICT 409; TOO_LARGE 413; LIMIT, VERSION, DIVERGED, SCHEMA 422; BUSY, NOMEM, READERS_FULL 503; TIMEOUT 504; FULL 507; otherwise 500. Routing and framing errors use the same shape (BAD_REQUEST, NOT_FOUND, ...). |
<!-- END GENERATED: routes -->
