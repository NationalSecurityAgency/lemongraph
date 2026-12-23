#!/bin/sh
# Prints the number of CPUs (nproc on Linux, sysctl on macOS), 4 if neither says: the default job count of make verify and check_http.sh.
nproc 2>/dev/null || sysctl -n hw.ncpu 2>/dev/null || echo 4
