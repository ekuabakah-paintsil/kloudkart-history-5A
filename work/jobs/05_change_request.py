"""
05_change_request.py - the mid-lab change, applied to the existing tables WITHOUT rewriting history.

Run:  spark-submit /home/jovyan/work/jobs/05_change_request.py

The change:
  * Finance wants every corrected line to say why   -> ADD COLUMN correction_reason to order_lines
  * Adwoa now asks about the last 90 days by day     -> partition order_lines and events by day from now on

Both are metadata-only in Iceberg: columns are tracked by id, so the new column reads
as null on old rows (correct: they were never corrected); each partition layout is a
numbered "spec", so old files keep the monthly layout, new writes use the daily one,
and a query across both is planned per layout. The job proves it instead of assuming
it: the list of data files and the row count must not change, and a query spanning
the old and new layouts must give the same answer before and after.
Safe to run twice: each change is skipped if already applied.
"""
import json

import common as C

spark = C.spark_session("05A-05-change-request")
# what changed, per table, saved to reports/layout/change_request.json
report = {}


# A snapshot of table T's state (ts = its time column), taken before and after the change,
# to prove nothing was rewritten.
def state(T, ts):
    # files: every data file the table points to right now
    return {"files": {r.file_path for r in spark.sql(f"SELECT file_path FROM {T}.files").collect()},
            # rows: the table's row count
            "rows": spark.table(T).count(),
            # last_120_days: rows per day for the newest 120 days, a query that spans the old monthly
            # and the new daily layout once new data arrives
            "last_120_days": [tuple(r) for r in spark.sql(
                f"SELECT to_date({ts}) d, COUNT(*) n FROM {T} "
                f"WHERE {ts} >= (SELECT max({ts}) FROM {T}) - INTERVAL 120 DAYS GROUP BY 1 ORDER BY 1").collect()],
            # partitioned_by: the CURRENT layout, e.g. ['months(order_ts)']
            "partitioned_by": [r.data_type for r in spark.sql(f"DESCRIBE TABLE {T}").collect()
                               if r.col_name.startswith("Part ")]}


# the same change for both big tables; ts = the column each one is partitioned by
for name, ts in (("order_lines", "order_ts"), ("events", "event_ts")):
    # full table name, e.g. lake.kk.order_lines
    T = C.t(name)

    # read the latest version of the table, then record its state
    spark.sql(f"REFRESH TABLE {T}")
    before = state(T, ts)
    with C.Timer("05_change", name):
        # change 1: the new column (skipped if it already exists)
        if name == "order_lines" and "correction_reason" not in spark.table(T).columns:
            spark.sql(f"ALTER TABLE {T} ADD COLUMNS (correction_reason string "
                      "COMMENT 'why Finance corrected this line; null = never corrected')")
        # change 2: monthly -> daily partitions for new writes (skipped if already daily)
        if f"days({ts})" not in before["partitioned_by"]:
            spark.sql(f"ALTER TABLE {T} REPLACE PARTITION FIELD {ts}_month WITH days({ts})")
    # record the state again after both changes
    spark.sql(f"REFRESH TABLE {T}")
    after = state(T, ts)
    # the proof: same rows, same files, same answer, new layout
    report[name] = {"rows_before_after": [before["rows"], after["rows"]],
                    "data_files_before_after": [len(before["files"]), len(after["files"])],
                    "data_files_rewritten": len(before["files"] - after["files"]),
                    "query_across_layouts_unchanged": before["last_120_days"] == after["last_120_days"],
                    "partitioned_by_after": after["partitioned_by"],
                    "columns_after": spark.table(T).columns}
    # stop loudly if the change rewrote any data or changed any answer
    assert report[name]["data_files_rewritten"] == 0 and before["rows"] == after["rows"], "history was rewritten"
    assert report[name]["query_across_layouts_unchanged"], "a query across the two layouts changed its answer"

# saved for the documents (ADR-006)
C.save_json(C.report_path("layout", "change_request.json"), report)
print(json.dumps(report, indent=1))
spark.stop()
