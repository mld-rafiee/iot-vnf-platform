"""A minimal stand-in for Prometheus' /api/v1/query_range, for tests.

Every query returns one series per VNF in VNFS, one value per second, so the
export job's parsing, merging and Delta writing can be checked without a real
Prometheus. Usage: python fake_prometheus.py [port]
"""
import http.server
import json
import sys
import urllib.parse

VNFS = ["firewall-1", "dpi", "nat"]


def series(query, start, end):
    value = float(sum(map(ord, query)) % 97)      # a different value per query
    return [{"metric": {"vnf": v, "pod": f"{v}-abc12-xyz34"},
             "values": [[t, str(value)] for t in range(start, end + 1)]} for v in VNFS]


class Handler(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        q = urllib.parse.parse_qs(urllib.parse.urlparse(self.path).query)
        start, end = int(float(q["start"][0])), int(float(q["end"][0]))
        body = json.dumps({"status": "success", "data": {"resultType": "matrix",
                                                         "result": series(q["query"][0], start, end)}})
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(body.encode())

    def log_message(self, *args):
        pass


if __name__ == "__main__":
    http.server.ThreadingHTTPServer(("0.0.0.0", int(sys.argv[1]) if len(sys.argv) > 1 else 9090),
                                    Handler).serve_forever()
