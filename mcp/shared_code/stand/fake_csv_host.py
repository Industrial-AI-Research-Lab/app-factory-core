"""Stand-in for "a CSV served over HTTPS" (the source Planning and works-csv fetch with `https://` URLs).

Real TLS with the stand certificate, so the services' certificate checks, host allow-list, redirect handling and size
limits are exercised for real. Scenarios put files in with `PUT /files/<name>` and read them with `GET`.

    GET /files/<name>         the stored file (404 if missing)          GET /status/<code>   an empty answer with that status
    GET /redirect/<name>      302 to /files/<name>                      GET /hang            accepts, never answers
    GET /redirect-loop        302 to itself                             GET /endless         200 without a length, never stops
    GET /redirect-away        302 to a host that is not allow-listed    GET /health          200
"""

import ssl
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

FILES: dict[str, bytes] = {}
LOCK = threading.Lock()


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def _send(self, status: int, body: bytes = b"", headers: dict | None = None) -> None:
        self.send_response(status)
        for name, value in (headers or {}).items():
            self.send_header(name, value)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_PUT(self):
        length = int(self.headers.get("Content-Length", 0))
        with LOCK:
            FILES[self.path.removeprefix("/files/")] = self.rfile.read(length)
        self._send(201)

    def do_GET(self):
        path = self.path
        if path == "/health":
            self._send(200, b"ok")
        elif path.startswith("/files/"):
            with LOCK:
                body = FILES.get(path.removeprefix("/files/"))
            self._send(404) if body is None else self._send(200, body, {"Content-Type": "text/csv"})
        elif path.startswith("/redirect/"):
            self._send(302, headers={"Location": "/files/" + path.removeprefix("/redirect/")})
        elif path == "/redirect-loop":
            self._send(302, headers={"Location": "/redirect-loop"})
        elif path == "/redirect-away":
            self._send(302, headers={"Location": "https://other-host.example/a.csv"})
        elif path.startswith("/status/"):
            self._send(int(path.removeprefix("/status/")))
        elif path == "/hang":
            time.sleep(3600)
        elif path == "/endless":
            self.send_response(200)
            self.end_headers()
            try:
                while True:
                    self.wfile.write(b"x" * 65536)
            except OSError:
                pass
        else:
            self._send(404)

    def log_message(self, *args):
        pass


if __name__ == "__main__":
    server = ThreadingHTTPServer(("0.0.0.0", 8443), Handler)
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain("/certs/public.crt", "/certs/private.key")
    server.socket = context.wrap_socket(server.socket, server_side=True)
    server.serve_forever()
