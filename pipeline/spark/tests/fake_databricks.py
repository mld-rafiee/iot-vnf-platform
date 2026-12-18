"""A minimal stand-in for the Databricks Files API, for tests.

PUT  /api/2.0/fs/directories/<path>   create (mkdir -p)
GET  /api/2.0/fs/directories/<path>   list, 2 entries per page (tests paging)
PUT  /api/2.0/fs/files/<path>         store the body under ROOT/<path>
Files are kept under ROOT so a test can check them. Usage: fake_databricks.py <port> <root>
"""
import http.server
import json
import os
import sys
import urllib.parse

ROOT = sys.argv[2]


class Handler(http.server.BaseHTTPRequestHandler):
    def _path(self):
        u = urllib.parse.urlparse(self.path)
        return u, urllib.parse.unquote(u.path)

    def _reply(self, code, body=None):
        data = json.dumps(body).encode() if body is not None else b""
        self.send_response(code)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_PUT(self):
        _, p = self._path()
        if self.headers.get("Authorization") != "Bearer test-token":
            return self._reply(401, {"error": "bad token"})
        if p.startswith("/api/2.0/fs/directories/"):
            os.makedirs(ROOT + p[len("/api/2.0/fs/directories"):], exist_ok=True)
            return self._reply(204)
        if p.startswith("/api/2.0/fs/files/"):
            dest = ROOT + p[len("/api/2.0/fs/files"):]
            os.makedirs(os.path.dirname(dest), exist_ok=True)
            with open(dest, "wb") as f:
                f.write(self.rfile.read(int(self.headers["Content-Length"])))
            return self._reply(204)
        self._reply(404, {})

    def do_GET(self):
        u, p = self._path()
        d = ROOT + p[len("/api/2.0/fs/directories"):]
        if not os.path.isdir(d):
            return self._reply(404, {"error_code": "NOT_FOUND"})
        names = sorted(os.listdir(d))
        start = int(urllib.parse.parse_qs(u.query).get("page_token", ["0"])[0])
        body = {"contents": [{"name": n, "is_directory": False} for n in names[start:start + 2]]}
        if start + 2 < len(names):
            body["next_page_token"] = str(start + 2)
        self._reply(200, body)

    def log_message(self, *args):
        pass


http.server.ThreadingHTTPServer(("", int(sys.argv[1])), Handler).serve_forever()
