"""Writes one hour with only the first 11 columns, like the table before the
2026-12 columns were added. The export runs after it must add the new columns
to the existing table (schema evolution) without losing this hour.

Usage: spark-submit make_old_table.py   (HOUR is fixed to 2026-12-14T08)
"""
import os
import sys

sys.path.insert(0, "/opt/jobs")
import prometheus_export as P  # noqa: E402

OLD_COLUMNS = P.COLUMNS[:11]          # cpu_cores .. processing_delay_p95_s
P.MEASUREMENTS = {c: P.MEASUREMENTS[c] for c in OLD_COLUMNS}
P.COLUMNS = OLD_COLUMNS
os.environ["HOUR"] = "2026-12-14T08"
P.main()
