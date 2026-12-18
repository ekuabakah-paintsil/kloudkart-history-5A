"""
06_maintenance.py - table housekeeping, with its effect measured before and after.

Run:  spark-submit /home/jovyan/work/jobs/06_maintenance.py
      [--keep-days 7] [--keep-last 5] [--delete-orphans] [--orphans-now]

For events, order_lines and hourly_category:
  1. compaction (rewrite_data_files): many small files -> ~128 MB files; readers are
     not blocked, and the swap is one atomic commit
  2. manifest rewrite: tidies the table's own file index the same way
  3. snapshot expiry: forgets versions older than --keep-days (keeping at least
     --keep-last); tagged snapshots (Finance's before/after) are never expired
  4. orphan clean-up: files on disk that no snapshot references, which is what a write
     killed half-way leaves behind. Always listed first; deleted only with
     --delete-orphans. The standard procedure refuses files younger than 24 hours
     (they might belong to a write still running); --orphans-now overrides that and is
     for the recovery runbook only, after checking that no job is running.
"""
import argparse
import datetime as dt
import glob
import json
import os

import common as C

# housekeeping settings; the defaults are explained in decisions/DECISIONS-AND-ASSUMPTIONS.md
ap = argparse.ArgumentParser()
ap.add_argument("--keep-days", type=int, default=7)
ap.add_argument("--keep-last", type=int, default=5)
ap.add_argument("--delete-orphans", action="store_true")
ap.add_argument("--orphans-now", action="store_true")
args = ap.parse_args()
spark = C.spark_session("05A-06-maintenance")
# all cut-off times are in UTC, the session's time zone
now = dt.datetime.now(dt.timezone.utc).replace(tzinfo=None)
# before/after figures per table, saved to reports/maintenance/: maintenance_<UTC time>.json keeps every
# run (one run must not overwrite another's evidence), and maintenance.json is always the latest
report = {}


# A table's state: what the table points to (.files) against what is actually on disk.
# Files on disk minus live files = old versions plus orphans; maintenance shrinks that gap.
def state(T, loc):
    f = spark.sql(f"SELECT COUNT(*) n, COALESCE(SUM(file_size_in_bytes), 0) b FROM {T}.files").first()
    disk = [p for p in glob.glob(f"{loc}/**/*", recursive=True) if os.path.isfile(p)]
    return {"live_files": f.n, "live_mb": round(f.b / 1e6, 1), "avg_file_mb": round(f.b / max(f.n, 1) / 1e6, 2),
            "snapshots": spark.sql(f"SELECT COUNT(*) FROM {T}.snapshots").first()[0],
            "files_on_disk": len(disk), "mb_on_disk": round(sum(map(os.path.getsize, disk)) / 1e6, 1)}


# ------------------------------------------------------------------ the three tables Adwoa queries
for name in ("events", "order_lines", "hourly_category"):
    # T = full name (lake.kk.events); short = the name the CALL procedures expect (kk.events)
    T, short = C.t(name), f"{C.NS.split('.', 1)[1]}.{name}"
    spark.sql(f"REFRESH TABLE {T}")
    # where the table's files live on disk, read from the table's own description
    loc = next(r.data_type for r in spark.sql(f"DESCRIBE TABLE EXTENDED {T}").collect()
               if r.col_name == "Location").replace("file:", "")
    # every file that any version of the table still points to
    known = {r.file_path.replace("file:", "") for r in spark.sql(f"SELECT file_path FROM {T}.all_files").collect()}
    # an orphan = a data file on disk that no version points to (left by a write killed before it committed)
    orphans = sorted(set(glob.glob(f"{loc}/data/**/*.parquet", recursive=True)) - known)
    # orphans are always listed first, whether or not they are deleted
    r = {"before": state(T, loc), "orphans_found": len(orphans), "orphan_examples": orphans[:3]}

    with C.Timer("06_maintenance", f"{name}_compact_and_expire"):
        # compaction: merge small files into ~128 MB files, only where at least 2 files can be merged
        spark.sql(f"CALL lake.system.rewrite_data_files(table => '{short}', "
                  "options => map('min-input-files', '2', 'target-file-size-bytes', '134217728'))").collect()
        # manifest rewrite: tidy the table's own index of files the same way
        spark.sql(f"CALL lake.system.rewrite_manifests('{short}')").collect()
        # snapshot expiry: forget versions older than --keep-days but always keep the last --keep-last;
        # tagged versions (finance_before / finance_after) are never expired
        cutoff = (now - dt.timedelta(days=args.keep_days)).strftime("%Y-%m-%d %H:%M:%S")
        spark.sql(f"CALL lake.system.expire_snapshots(table => '{short}', older_than => TIMESTAMP '{cutoff}', "
                  f"retain_last => {args.keep_last})").collect()
    # orphans are deleted only when --delete-orphans is given
    if args.delete_orphans and orphans:
        if args.orphans_now:      # same-day clean-up: the action API accepts any age
            # --orphans-now is for the recovery runbook only, after checking that no job is running
            jt = spark._jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(spark._jsparkSession, T)
            older = int((dt.datetime.now().timestamp() - 300) * 1000)          # anything older than 5 minutes
            spark._jvm.org.apache.iceberg.spark.actions.SparkActions.get(spark._jsparkSession) \
                .deleteOrphanFiles(jt).olderThan(older).execute()
        else:
            # the standard procedure: only files older than 25 hours, so a write still running is never touched
            cutoff = (now - dt.timedelta(hours=25)).strftime("%Y-%m-%d %H:%M:%S")
            spark.sql(f"CALL lake.system.remove_orphan_files(table => '{short}', older_than => TIMESTAMP '{cutoff}')").collect()
    # the same measurements again, after housekeeping
    r["after"] = state(T, loc)
    report[name] = r
    print(name, json.dumps(r, indent=1))

C.save_json(C.report_path("maintenance", f"maintenance_{now:%Y-%m-%d_%H%M}.json"), report)
C.save_json(C.report_path("maintenance", "maintenance.json"), report)
spark.stop()
