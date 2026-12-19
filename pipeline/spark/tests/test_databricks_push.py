"""Unit tests of the Databricks push (no Spark, no Databricks)."""
import datetime as dt
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "jobs"))
import databricks_push as D  # noqa: E402

UTC = dt.timezone.utc


def h(hour, day=18):
    return dt.datetime(2026, 12, day, hour, tzinfo=UTC)


def test_file_name_is_the_utc_hour():
    assert D.file_name(h(9)) == "2026-12-18T09.parquet"


def test_only_settled_hours_without_a_file_are_pushed():
    now = dt.datetime(2026, 12, 18, 12, 10, tzinfo=UTC)          # 11:00 ended 10 min ago
    local = [h(11), h(9), h(10)]
    remote = {"2026-12-18T09.parquet"}
    assert D.hours_to_push(local, remote, now) == [h(10)]


def test_an_hour_is_pushed_once_settled():
    now = dt.datetime(2026, 12, 18, 12, 15, tzinfo=UTC)          # 11:00 ended 15 min ago
    assert D.hours_to_push([h(11)], set(), now) == [h(11)]
