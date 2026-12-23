# Fuzz targets

One libFuzzer target per untrusted input path: `http.c`, `json.c`, `zc.c`, `ingest.c`, `lgql.c`, `restore.c` and `import.c`. The ingest, LGQL, restore and import targets each have a matching `.dict` file. The replay driver (`replay.c`) runs each target's checked-in seeds and past failures from `corpus/<target>/` without libFuzzer.

`make check-fuzz` replays the corpora (part of `make sanitize` and `make verify`); `make fuzz` fuzzes with clang's libFuzzer. How to run them and handle failures is in [docs/CONTRIBUTING.md](../../docs/CONTRIBUTING.md#fuzzing).
