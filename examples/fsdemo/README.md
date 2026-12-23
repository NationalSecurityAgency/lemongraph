# File triage demo

> If you only read this: run `python3 examples/fsdemo/demo.py --open --slow 0.2` (after `make`) and watch two collections of files get hashed, typed and unpacked, layer after layer, until every container has been opened or refused. Nothing leaves the machine, and the same `--seed` always gives the same files and the same graphs.

A collection is a directory tree, read where it is. Each one becomes an lg job of its own. lg turns every new match of a flow into a task, so whatever an adapter unpacks is hashed, typed and unpacked in turn. It stops when nothing new turns up, or when a container is nested too deep. Every byte goes through the collection's output directory, a content-addressed store (`OUT/ab/abcdef…` by sha256). Nothing is ever written under a name taken from an archive, so hostile names, links and devices are recorded in the graph and never followed.

This demo shows what can be done with lg. It is not a recommended way to build a file triage system.

## Running it

```
make check-fsdemo                                        # from the repo root: the end-to-end test, about 10 s
python3 examples/fsdemo/demo.py                          # needs an lgd (see below); prints what the graphs show
python3 examples/fsdemo/demo.py --open --slow 0.2        # the view page in your browser while it runs, then until Ctrl-C
python3 examples/fsdemo/demo.py --serve                  # and keep working what submit.py submits, until Ctrl-C
python3 examples/fsdemo/submit.py IN OUT --lg URL        # (another terminal) submit a directory of your own
python3 examples/fsdemo/submit.py IN --lg URL            # and again, after it changed
python3 examples/fsdemo/demo.py --keep                   # leave lgd, the collections and their output, to explore afterwards
python3 examples/fsdemo/demo.py --seed 7                 # other files
```

Which lgd it starts is chosen as in the [network demo](../netdemo/README.md#running-it): `--lgd` names one, the default being the newer of the repo's `build-lto/lgd` and `build/lgd`. `--read-rate B` reads submitted files at most B bytes a second, so the hasher has to renew its lease on the large one.

**Collections.** A collection is a directory, set up however you like and read where it is. `submit.py IN OUT --lg URL` submits `IN` to the lgd that `demo.py --serve` uses, with everything that comes out of it landing in `OUT`; later, `submit.py IN --lg URL` submits it again. The demo's own two collections go through the same code, `IN` under `<root>/collections/` and `OUT` under `<root>/out/` (it prints both).

**Output.** `OUT` (made if missing) is the collection's own content-addressed store: `OUT/ab/<sha256>` for every file read or unpacked, plus `OUT/scratch/` while 7-Zip extracts. Nothing in it has a name taken from the input; the graph says what each blob is and where it was found. The job's meta records it (`meta.store`), and every adapter asks for that key when it claims (`meta=store`) and writes only there. So:

- `submit.py` refuses an `OUT` inside `IN`, or the other way round: the next walk of `IN` would take the output for input.
- `OUT` is required the first time. Submitting `IN` again uses the recorded one; an `OUT` given then must be the same, or `submit.py` refuses and names the one recorded.
- Collections do not share bytes: content found in two collections is stored in both.

- **The first submission** makes the collection's job, staged:
  - created disabled, with its flows
  - then given the tree, walked without following links
  - then enabled, with the actor and reason recorded in the job's settings changes ([AUDIT.md](../../docs/AUDIT.md#settings-changes))

  The job's meta holds the directory's absolute path (`meta.source`). The hasher asks for that key when it claims (`meta=source`) and reads the files from there. So the adapters must run where the directory can be read, and the directory should stay still until its files are hashed: a file that changes while it is read goes back as `retry`, and one gone by then ends in `error`.
- **Submitting the same directory again** finds its job by that path and writes what changed:
  - new entries
  - entries whose size or mtime changed
  - `gone` on entries no longer there (an entry that comes back loses it)

  The hasher's flow watches size and mtime change-aware (`n(type='entry',kind='file',origin='input',size=*,mtime=*)`, [LGQL.md](../../docs/LGQL.md#streaming)). So new and changed files are hashed, and everything after follows; nothing else is touched. A changed file keeps a `content` edge per version read, each with the size and mtime it was read at; the current one has the entry's mtime. Nothing is removed from the graph. Each later submission also records its counts in the job config (`submissions`), so the settings changes say who submitted again, when, and what it found. An unchanged directory writes nothing.

**One job per collection.** Separate jobs mean each collection has its own lifetime, priority, pause and audit trail. Claims take turns between jobs of equal priority, so a large collection cannot starve the others. The `mailbox` collection has priority 150 and is worked first. The cost is that content shared between collections is unpacked, and stored, once per collection.

With `--serve`, the demo prints its view page (`/view/`) and lgd's inspector (`/inspect/`).

- **Header:** a collection picker (one job each, collections submitted later included), the job's history track (as in the network demo), and links to the inspector and audit pages at the same moment.
- **Tree browser:** the panel "Files and what came out of them" opens the collection's tree one LGQL query at a time.
  - A file opens into its blob, with its hashes, magic, entropy, known-bad flag and rule matches.
  - A blob opens into what came out of it: the tree an unpacker found, the partitions of a disk image, or the blob a decoder produced.
  - So source and derived content read as one tree, to any depth.
  - It works from the keyboard: arrow keys move and open, Left closes, Enter toggles.

## The graph

| Node | `value` | |
| --- | --- | --- |
| `submission` | the collection's name | the root, `$depth: 0` |
| `entry` | `<container>:<path>` | a file, directory, link or device in a tree. The container is `in:<collection>`, a blob's sha256, or `<sha256>:p<N>` for partition N of a disk image. `name` is the raw name; `issues` says what was odd about it |
| `blob` | sha256 | content: `md5`, `sha1`, `size`, `magic`, `mime`, `entropy`, `known` |
| `volume` | `<sha256>:p<N>` | a partition: `offset`, `length`, `fs` |
| `rule` | its name | what a rule looks for |

| Edge | |
| --- | --- |
| `submission -[root]->`, `blob -[root]->` | a tree's root |
| `entry -[child]-> entry` | value: the member's name |
| `entry -[content]-> blob` | a file's bytes |
| `blob -[derived]-> blob` | value: the decoder (`gzip`, `xz`, `base64`, `pdftotext`...); `name`: the name gzip stored |
| `blob -[partition]-> volume` | value: the partition number |
| `blob -[matches]-> rule` | `offsets` |

**Nesting depth.** lg works out nesting depth itself (`$depth` from `$cost`, [GRAPH.md](../../docs/GRAPH.md#depth-and-cost)).

- Each layer of unpacking or decoding (`root` from a blob, `derived`) costs 1. Every other edge costs 0.
- The unpackers' flows take only `n(type='blob',magic=[...],$depth<8)`.
- So a blob nested 8 deep is hashed and typed but never opened, and one query lists those.

**Property-triggered flows.** Unpacker flows match a property another adapter adds later (`magic`). lg's streaming queries pick up the new match when it appears ([LGQL.md](../../docs/LGQL.md#streaming)).

## The adapters

| Adapter | Flow | Does |
| --- | --- | --- |
| `hash` (4 workers) | `n(type='entry',kind='file',origin='input',size=*,mtime=*)` | reads a submitted file where it is, once, into the store, md5, sha1 and sha256 in one pass; `retry` if the file changes while read; renews its lease on long reads |
| `magic` | `n(type='blob')` | the content type, from signatures and a few heuristics, never from the name |
| `entropy` | `n(type='blob')` | bits per byte of the first MiB |
| `hashset` | `n(type='blob')` | known-good and known-bad hashes, from the job config (`config=hashset` on the claim) |
| `rules` | `n(type='blob',magic=['text','eml'])` | a few regular expressions: an AWS-shaped key id, a private key header, a planted canary |
| `zip`, `tar`, `ar`, `cpio`, `mime` | by magic, `$depth<8` | unpackers, standard library only; a `.deb` is an ar of tars, an email's parts are its members |
| `gzip`, `bzip2`, `xz`, `zstd`, `base64` | by magic, `$depth<8` | decoders (zstd needs Python 3.14) |
| `sevenzip` | `magic=['7z','iso']` | 7-Zip: 7z archives and ISO 9660/Joliet images; sizes are checked from the listing before extracting |
| `tsk` | `magic=['mbr','ext']` | the Sleuth Kit: a volume per partition, each file system's tree, deleted files included |
| `pdftotext` | `magic='pdf'` | poppler |

**Optional adapters.** `sevenzip`, `tsk` and `pdftotext` run only where their tools are installed. The demo says which it left out. The test skips what depends on them, and `make verify` names what was left out in its last line.

**Limits.** Every unpacker shares one way of turning members into a tree (`lgfs/tree.py`), with these limits:

- member count
- bytes out
- bytes out per byte in (checked against what the container declares, before reading)
- seconds an external tool may run

Past a limit, the task ends in `error` with the reason.

## What it shows

- **Expansion.** Two small collections become about 260 nodes. A `.deb` is an ar of xz-compressed tars. An email carries a zip that holds a gzipped tar. A disk image holds a partition table, an ext2 file system and a deleted file.
- **Convergence.**
  - The same bytes are one blob wherever they are found. A library file sits in a zip, in the same tree as a tar under two compressors, in a `.deb`, in a 7z archive and, in the other collection, in an email's attachment.
  - The same container content is one tree: the `.tar.bz2` and `.tar.xz` decode to one tar.
- **Names that lie, and names that attack.**
  - A zip saved as `report.txt` (extension and magic disagree).
  - In a tar: `../../escape.txt` (traversal), `/tmp/absolute.txt`, a link to `../../../etc/passwd` (link-escapes), a character device, a hard link, a name twice (duplicate-name, the second kept as `#2`), and `README` beside `readme` (case-collision).
  - All of them are entries in the graph. None is followed or written out.
- **Limits.**
  - A zip bomb (16 MiB of zeros in 16 KiB) is refused from its declared sizes before anything is read.
  - A truncated gzip ends in `error`.
  - A zip nested ten deep is unpacked to depth 7. The one at depth 8 is left packed.
- **Re-running.** After the run, the operator adds a hash to `config.hashset.bad` in every job (with actor and reason) and injects every blob into `hashset` again. The newly bad file shows up in both collections, and no unpacking runs twice. One query over all jobs (`GET /lg/job/query` with a `meta(app='fsdemo')` gate) lists every known-bad file in every collection.
- **Submitting again.** After the run, `acme-release` changes where it is: a hotfix archive is added, the README is rewritten and a source file is deleted. It is submitted again. The hasher takes the two new and changed files, the zip adapter opens the new archive, the README has two versions, and the deleted file is marked gone. Nothing else runs again.
- **Following the graph.** The demo prints findings as they land by following each job's change feed (`GET /lg/job/{job}/delta`).

Some queries to try in the inspector:

```
n(type='entry',kind='file')->e(type='content')->n(type='blob',known='bad')
n(type='blob',magic='mbr')->e(type='partition')->n(type='volume')->e(type='root')->n()->e(type='child')->n()
n(type='entry',deleted=true)
n(type='blob')->e(type='derived')->n(type='blob')
n(type='blob',$depth>=8)
```

## Files

- `demo.py` starts lgd (or uses `--lg URL`), makes and submits the collections, works them, re-runs the hash set, changes a collection and submits it again, and prints the report. With `--serve`, it also runs the view server, and keeps working what `submit.py` submits.
- `submit.py` submits a directory as a collection, or again, with its output directory.
- `lgfs/`:
  - `collection.py`: a directory in, a job out, and what changed on a later submission.
  - `adapters.py`: the adapters and their flows.
  - `tree.py`: members into trees, with names, issues and limits.
  - `formats.py`: the standard-library unpackers and decoders.
  - `external.py`: 7-Zip, the Sleuth Kit and poppler.
  - `magic.py`: content types.
  - `store.py`: the content-addressed store an output directory holds.
  - `corpus.py`: the seeded collections.
  - `iso9660.py`: a small ISO 9660/Joliet writer for the generated disc image.
  - `facts.py`: the report's queries.
  - `crawl.py`: the in-memory crawl the test compares against.
- `view.html` is the view page's panels and the tree browser, on the shell shared with the network demo ([`../common/`](../common)).
- `test_fsdemo.py` is what `make check-fsdemo` runs. It checks:
  - that a seed always gives the same files
  - that each collection's graph in lgd is exactly what the same crawl gives in memory, replaying both submissions
  - that submitting again hashes only what is new or changed, and that an unchanged directory writes nothing
  - that each collection's blobs are in its own output directory, that a new collection needs one, and that another or an overlapping one is refused
  - that the facts above are there
  - that no adapter imports a networking module
