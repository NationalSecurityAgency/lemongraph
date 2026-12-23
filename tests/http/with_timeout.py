"""with_timeout.py SECONDS COMMAND...: GNU `timeout` for systems without it (macOS). Exits 124 on timeout, killing the command's whole process group."""
import os
import signal
import subprocess
import sys

proc = subprocess.Popen(sys.argv[2:], start_new_session=True)
try:
    sys.exit(proc.wait(timeout=float(sys.argv[1])))
except subprocess.TimeoutExpired:
    os.killpg(proc.pid, signal.SIGKILL)
    proc.wait()
    sys.exit(124)
