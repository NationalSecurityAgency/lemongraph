# Documentation

The index of everything in `docs/`. What lg is and why is in the [top-level README](../README.md).

## 1. Get going

| Page | For | What it covers |
|---|---|---|
| [DESIGN.md](DESIGN.md) | Everyone | What lg is for, what it is not, and the choices that follow. |
| [QUICKSTART.md](QUICKSTART.md) | Everyone | Start `lgd` and walk the whole loop with `curl`: create a job, claim a task, post results, watch the graph grow. Ten minutes. |
| [MIGRATING.md](MIGRATING.md) | Lemongraph users | Coming from lemongraph (the Python lg-lite): the old-to-new route table, wire and parameter changes, LGQL changes, operations differences, regressions and dropped behaviors, a client checklist. |

## 2. Guides: build something

| Page | For | What it covers |
|---|---|---|
| [GRAPH.md](GRAPH.md) | Everyone | The graph model: nodes, edges, properties, merging, derived properties. |
| [LGQL.md](LGQL.md) | Everyone | The query language used by flows and the query route, and why it exists. |
| [ADAPTERS.md](ADAPTERS.md) | Adapter authors | The claim, timeout, report protocol; per-job settings; idempotence; injecting tasks by hand; a well-behaved checklist. |
| [AUDIT.md](AUDIT.md) | Everyone | Who wrote what: the audit trail of results, the claim log, what a result wrote, and tracing a value to the adapter process behind it. |
| [JOBS.md](JOBS.md) | Middleware authors | Jobs, staging and the boundary, flows and tasks, retrying and deleting tasks, clone and cursors. |

## 3. Run it for real

| Page | For | What it covers |
|---|---|---|
| [DEPLOYING.md](DEPLOYING.md) | Whoever puts it behind a service | Listening, which routes to expose to whom, users and roles, strip/pin rules, caching, limits. |
| [SECURITY.md](SECURITY.md) | Everyone deploying | The trust model and the rules a gateway must follow. |
| [OPERATIONS.md](OPERATIONS.md) | Operators | Data directory, the index, encryption, usage metrics, sync modes, backups and export, choosing a key schema, disk growth, shutdown, every flag, compatibility policy. |
| [UI.md](UI.md) | Operators, developers | The web UI: the inspect view at `/inspect/`, the admin view at `/admin/` and the audit view at `/audit/`. |
| [ACCESSIBILITY.md](ACCESSIBILITY.md) | Contributors, procurement | The web UI's accessibility target (WCAG 2.2 AA, covering Section 508 and EN 301 549), its design rules, how it is tested, and the known gaps. |

## 4. Reference

| Page | For | What it covers |
|---|---|---|
| [API.md](API.md) | Everyone | Every route and parameter. Generated from `openapi.json`. |
| [openapi.json](openapi.json) | Client authors | The OpenAPI 3.0 description; also served at `/openapi.json`, with Swagger UI at `/docs/`. |
| [FORMAT.md](FORMAT.md) | Operators, contributors | On-disk and dump formats. |

## 5. Internals

| Page | For | What it covers |
|---|---|---|
| [ARCHITECTURE.md](ARCHITECTURE.md) | Contributors | The module map, layers, concurrency, data flow. |
| [CONTRIBUTING.md](CONTRIBUTING.md) | Contributors | Building, the test lanes, how the docs are generated and checked. |
| [INTERNALS.md](INTERNALS.md) | Contributors | The native C layer under `lgd`, as the tests use it. Not a supported embedding API. |
| [PERFORMANCE.md](PERFORMANCE.md) | Contributors, operators | The benchmark workloads in `examples/bench/`: size on disk, ingest and query speed, concurrent readers and writers, large property churn, adapter claim rate; how to reproduce them and what a reference run measured. |

## 6. Project status

| Page | For | What it covers |
|---|---|---|
| [KNOWN_GAPS.md](KNOWN_GAPS.md) | Everyone | What is not built or not decided: the maintained to-do list. |
| [CHANGELOG.md](CHANGELOG.md) | Everyone | The running list of what the rewrite has, to become the release notes. |

## Keeping the docs honest

The route reference is generated from `openapi.json` and checked by `make check`; the rule is in [CONTRIBUTING.md](CONTRIBUTING.md#docs).
