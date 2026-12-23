#!/usr/bin/env python3
"""Submits a directory IN to the file triage demo as a collection, read where it is, with everything that comes out of
it landing in OUT (a content-addressed store, OUT/ab/<sha256>; the graph says what each file is and where it came from).
The first time, OUT is required: it makes a new job (staged, given the tree, then enabled) that records OUT. Again later,
OUT can be left out (the job's own is used; one given must be the same): it adds what changed: new files and changed
ones are hashed and unpacked, deleted ones are marked gone. An unchanged directory writes nothing. Keep IN still until
its files are hashed. IN and OUT must not be inside one another.

The adapters run in demo.py: start it with --serve (it prints the lgd URL to use), then submit from another terminal.

  python3 examples/fsdemo/submit.py ~/Downloads/drop ~/triage/drop --lg http://127.0.0.1:PORT    # the first time
  python3 examples/fsdemo/submit.py ~/Downloads/drop --lg http://127.0.0.1:PORT                  # and later
"""
import argparse
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path[:0] = [HERE, os.path.join(os.path.dirname(HERE), "common")]
from lgdemo.client import LG  # noqa: E402
from lgfs.adapters import ADAPTERS  # noqa: E402
from lgfs.collection import submit  # noqa: E402


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("input", help="the directory to submit")
    ap.add_argument("output", nargs="?", help="where what comes out of it lands (made if missing): required the first time, "
                    "the job's own when left out later")
    ap.add_argument("--lg", required=True, help="the lgd demo.py --serve uses")
    ap.add_argument("--name", help="the collection's name, the first time (default: the directory's name)")
    ap.add_argument("--priority", type=int, help="the job's priority, the first time (default 100; higher is worked first)")
    a = ap.parse_args()
    try:
        job, body, counts = submit(LG(a.lg, "lg-fsdemo/0.1"), a.input, a.output, {n: x.flow for n, x in ADAPTERS.items()},
                                   {"hashset": {"bad": []}}, name=a.name, priority=a.priority)
    except ValueError as e:
        ap.error(str(e))
    print("job %s: %s" % (job, ", ".join("%d %s" % (n, k) for k, n in counts.items() if n) if body else "no change"))


if __name__ == "__main__":
    main()
