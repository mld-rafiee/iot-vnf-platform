"""Unit tests of the Prometheus export (no Spark, no Delta): query parsing,
merging into one row per second and VNF, and the choice of hours to export."""
import datetime as dt
import os
import sys
import threading
import http.server

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
sys.path.insert(0, os.path.join(HERE, "..", "jobs"))
import fake_prometheus  # noqa: E402

srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), fake_prometheus.Handler)
threading.Thread(target=srv.serve_forever, daemon=True).start()
os.environ["PROMETHEUS_URL"] = f"http://127.0.0.1:{srv.server_address[1]}"
import prometheus_export as P  # noqa: E402

UTC = dt.timezone.utc
H = dt.datetime(2026, 12, 14, 9, tzinfo=UTC)


def test_one_row_per_second_and_vnf_with_every_column():
    rows = P.fetch_hour(H)
    assert len(rows) == 3600 * len(fake_prometheus.VNFS)
    assert rows[0]["ts"] == int(H.timestamp()) and rows[-1]["ts"] == int(H.timestamp()) + 3599
    assert {r["vnf"] for r in rows} == set(fake_prometheus.VNFS)
    assert all(set(P.COLUMNS) <= set(r) for r in rows)


def test_hours_to_export_skips_existing_and_current_hour():
    now = dt.datetime(2026, 12, 14, 12, 7, tzinfo=UTC)
    todo = P.hours_to_export({dt.datetime(2026, 12, 14, 10, tzinfo=UTC)}, now)
    assert todo[-1] == dt.datetime(2026, 12, 14, 11, tzinfo=UTC)          # last whole hour
    assert dt.datetime(2026, 12, 14, 10, tzinfo=UTC) not in todo          # already exported
    assert dt.datetime(2026, 12, 14, 12, tzinfo=UTC) not in todo          # not finished yet
    assert len(todo) == P.LOOKBACK - 1 and todo == sorted(todo)


def test_queries_group_by_vnf():
    for col, q in P.MEASUREMENTS.items():
        assert '"vnf"' in q or "by (vnf" in q, col


def test_hours_before_start_are_not_exported():
    now = dt.datetime(2026, 12, 14, 12, 7, tzinfo=UTC)
    P.START = dt.datetime(2026, 12, 14, 9, tzinfo=UTC)
    try:
        todo = P.hours_to_export(set(), now)
    finally:
        P.START = None
    assert todo == [dt.datetime(2026, 12, 14, h, tzinfo=UTC) for h in (9, 10, 11)]
