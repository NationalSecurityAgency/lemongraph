# lg

lg is a human-guided LLM-coded experimental rewrite and enhancement of LemonGraph's lg-lite branch.

lg is intended to be a flexible automation platform built around iterative graph enrichment. It does not attempt to be a general-purpose graph database or long-term store ([docs/DESIGN.md](docs/DESIGN.md)).

Each lg **job** has its own graph. Job **flows** are standing queries that bundle new matches into **tasks** for **adapters**. Adapters are external HTTP clients that claim flow tasks and feed results back into the graph. Flows can run automatically, tracking the job graph as it grows, or can be externally driven against specific elements of the job graph.

## Run it

```sh
make          # builds build/lgd
build/lgd     # serves on 127.0.0.1:8000, jobs in ./lg-data
```

For cross-builds, including 32-bit Linux and BSD targets, see [Build](docs/CONTRIBUTING.md#build). Cross-built binaries need a compatible host to run.

Open <http://127.0.0.1:8000/inspect/> to watch a job's graph, or <http://127.0.0.1:8000/docs/> to try the API from the browser. Then walk the whole loop (create a job, claim a task as an adapter, post results) in [docs/QUICKSTART.md](docs/QUICKSTART.md).

The C99 server is self-contained, with vendored third party libs compiled in - jsb, LMDB, miniz, monocypher, and xxhash. API docs, swagger-ui, and web resources are embedded as well.

For end users, `lgd` belongs behind a gateway: it has no authentication or TLS, but groups routes by caller and has a users-and-roles seam for per-job access.

## Features

### Storage and data management

- **One file per job**: its graph, flows and tasks live together; jobs can be written independently and deleted instantly, and the cross-job index is rebuilt from those files.
- **Dump and restore**, faithful to the log, plus selective export and import.
- **Encryption at rest**, optional.

### Graph and queries

- **LGQL**: the query language behind flows, with a linear-time regex engine and a work budget per query.
- **Configurable identity**: a per-job key schema decides which fields make a node or edge unique (by default `type` and `value`), so repeated writes merge into one entity.
- **Depth from seeds**: mark seeds with `$depth` 0 and edges with a `$cost`, and lg keeps each node's distance from the seeds as the graph grows, so flows can bound the expansion.

### Tasks and flows

- **Fair scheduling**: priority-aware task claiming across jobs, so one busy job cannot starve the rest.
- **Task leases**: a claim holds a task for a timeout; a task whose adapter goes quiet is handed out again, and an adapter keeps a long one by touching it periodically.
- **Human in the loop**: flows optionally triggered by hand ("inject"), a visible `error` state and bulk task updates.
- **Long polling**: task claims wait for new work and delta feeds wait for changes instead of busy polling.

### Inspection and audit

- **Delta feeds**: a watcher sees only what changed since its cursor.
- **History and provenance**: queries, delta feeds and provenance can read past transactions; trace which task, adapter and process wrote a value, when, and after how many attempts.
- **Web UI**: inspect a job's graph and history; admin and audit views for load, disk and adapter throughput.

The running list of everything the rewrite has is the [changelog](docs/CHANGELOG.md).

## Where next

| If you want to | Read |
|----------------|------|
| Write an adapter | [docs/ADAPTERS.md](docs/ADAPTERS.md) |
| Put it in front of users | [docs/DEPLOYING.md](docs/DEPLOYING.md), [docs/SECURITY.md](docs/SECURITY.md) |
| Come from lemongraph (the Python lg-lite): what changed, route by route | [docs/MIGRATING.md](docs/MIGRATING.md) |
| Build it, test it, change it | [docs/CONTRIBUTING.md](docs/CONTRIBUTING.md), [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) |
| Look anything else up | [docs/README.md](docs/README.md), the index of all documentation, ordered from first steps to internals |

## Status

Pre-release. The API and the on-disk format may still change; nothing has been tagged. What is not built or not decided is in [docs/KNOWN_GAPS.md](docs/KNOWN_GAPS.md).

Licensed under Apache 2.0 ([LICENSE](LICENSE)); provenance of copied code is in [NOTICE](NOTICE).
