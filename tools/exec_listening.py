"""exec_listening.py PORTFILE COMMAND...: binds 127.0.0.1 on a free port, writes the port number to PORTFILE, then replaces
itself with COMMAND, in which "{fd}" is the number of the open listening socket (lgd --listen fd:{fd}). The port is never
released between choosing and using it, so nothing else can take it."""
import os
import socket
import sys

s = socket.socket()
s.bind(("127.0.0.1", 0))
s.listen(128)
os.set_inheritable(s.fileno(), True)
with open(sys.argv[1], "w") as f:
    f.write("%d\n" % s.getsockname()[1])
cmd = [a.replace("{fd}", str(s.fileno())) for a in sys.argv[2:]]
os.execv(cmd[0], cmd)
