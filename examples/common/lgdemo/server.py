"""A demo's view server: the demo's page at /view/, the shared view code at /view/common/ (examples/common/view/),
/view/config (which job, which lgd), and a same-origin proxy of lgd's /lg routes and of its UI modules under /ui/, so
the page needs no CORS and can import the inspector's modules."""
import json
import os
import threading
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

COMMON = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "view")
TYPES = {".js": "text/javascript; charset=utf-8", ".css": "text/css; charset=utf-8"}


def serve(lg_url, config, page, port=0):
    """Start the server in a thread; returns (server, its base URL). `page` is the demo's HTML file. `config` is what
    /view/config answers (a dict the caller may fill in later, such as the job once it exists)."""
    common = {n: os.path.join(COMMON, n) for n in os.listdir(COMMON) if os.path.splitext(n)[1] in TYPES}

    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.0"

        def log_message(self, fmt, *args):
            pass

        def reply(self, status, ctype, body):
            self.send_response(status)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(body)

        def proxy(self, method):
            n = int(self.headers.get("Content-Length") or 0)
            req = urllib.request.Request(lg_url + self.path, data=self.rfile.read(n) if n else None, method=method,
                                         headers={"Content-Type": "application/json"})
            try:
                with urllib.request.urlopen(req, timeout=60) as r:
                    self.reply(r.status, r.headers.get("Content-Type", "application/json"), r.read())
            except urllib.error.HTTPError as e:
                self.reply(e.code, e.headers.get("Content-Type", "application/json"), e.read())

        def do_GET(self):
            if self.path in ("/", "/view"):
                self.send_response(302)
                self.send_header("Location", "/view/")
                self.end_headers()
            elif self.path.split("?")[0] == "/view/":
                with open(page, "rb") as f:
                    self.reply(200, "text/html; charset=utf-8", f.read())
            elif self.path.startswith("/view/common/") and self.path[len("/view/common/"):] in common:
                name = self.path[len("/view/common/"):]
                with open(common[name], "rb") as f:
                    self.reply(200, TYPES[os.path.splitext(name)[1]], f.read())
            elif self.path == "/view/config":
                self.reply(200, "application/json", json.dumps(config).encode())
            elif self.path.startswith(("/lg/", "/ui/")):
                self.proxy("GET")
            else:
                self.reply(404, "text/plain", b"not found\n")

        def do_POST(self):
            if self.path.startswith("/lg/job/") and "/query" in self.path:
                self.proxy("POST")
            else:
                self.reply(405, "text/plain", b"read only\n")

    srv = ThreadingHTTPServer(("127.0.0.1", port), Handler)
    srv.daemon_threads = True
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    return srv, "http://127.0.0.1:%d" % srv.server_address[1]
