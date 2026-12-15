"""
07_layout_experiment.py - file layout compared with real measurements (runtime report, file layout).

Run:  spark-submit /home/jovyan/work/jobs/07_layout_experiment.py [--months 6] [--runs 3]
      spark-submit /home/jovyan/work/jobs/07_layout_experiment.py --drop      (remove the test copies)

The same rows (the newest N months of events) are written in different layouts, and the
same three queries are timed on each, with the bytes Spark actually read taken from the UI:
  Q1  last 90 days, by day and category     (Adwoa's new habit)
  Q2  one promotion window: 2 hours, 1 category
  Q3  the whole slice, by category          (a full scan, the report's shape)
Layouts: by month / by day (zstd, 128 MB files) / by day with 8 MB files (file size) /
by day with snappy (compression) / unpartitioned but sorted by time.
Small files: the 92 days the platform wrote ~96 tiny files a day, read raw vs from the table.
A slice keeps the copies inside the lab disk; the slice dates are saved with the results.
"""
import argparse
import datetime as dt
import glob
import json
import os

from pyspark.sql import functions as F

import common as C

# --months: size of the slice; --runs: timed runs per query; --drop: remove the test copies
ap = argparse.ArgumentParser()
ap.add_argument("--months", type=int, default=6)
ap.add_argument("--runs", type=int, default=3)
ap.add_argument("--drop", action="store_true")
args = ap.parse_args()
spark = C.spark_session("05A-07-layout")
# test copies go in their own namespace, so the real tables are never touched
X = "lake.kk_layout"
# each layout = (partitioning, compression, target file size in bytes); 134217728 = 128 MB, 8388608 = 8 MB
LAYOUTS = {"month_zstd": ("months(event_ts)", "zstd", 134217728), "day_zstd": ("days(event_ts)", "zstd", 134217728),
           "day_zstd_8mb": ("days(event_ts)", "zstd", 8388608), "day_snappy": ("days(event_ts)", "snappy", 134217728),
           "unpartitioned_sorted": (None, "zstd", 134217728)}
# clean-up mode: delete the five copies (PURGE also deletes their files) and stop
if args.drop:
    for k in LAYOUTS:
        spark.sql(f"DROP TABLE IF EXISTS {X}.ev_{k} PURGE")
    print("test copies dropped")
    spark.stop()
    raise SystemExit(0)                # 0 = success, so PowerShell does not report an error

# ------------------------------------------------------------------ the slice: the newest N months of events
ev = C.table(spark, "events")
# the newest event day in the history
last = ev.agg(F.max("event_ts")).first()[0].date()
# the first day of the month N-1 months before it, so the slice is N whole months
start = (last.replace(day=1) - dt.timedelta(days=31 * (args.months - 1))).replace(day=1)
sl = ev.where(F.col("event_ts") >= F.lit(str(start)).cast("timestamp_ntz"))
# Q2 needs a real promotion inside the slice: the latest one on a single category
promo = (C.table(spark, "promotions").where(f"category != 'ALL' AND starts_at >= '{start}'")
         .orderBy(F.desc("starts_at")).first())
# everything measured is collected here and saved to reports/layout/layout_experiment.json
out = {"slice": [str(start), str(last)], "q2_promotion": promo.promo_code, "layouts": {}}


# The three queries, timed on one layout. Each is a realistic question:
def queries(table, tag):
    # each query is a function that builds a NEW DataFrame, so every timed run really runs
    def q1():
        """The last 90 days by day and category (Adwoa's new habit)."""
        since = F.lit(str(last - dt.timedelta(days=90))).cast("timestamp_ntz")
        return spark.table(table).where(F.col("event_ts") >= since) \
            .groupBy(F.to_date("event_ts"), "category").agg(F.count("*"))

    def q2():
        """One 2-hour promotion window in one category (the report's question)."""
        in_window = (F.col("event_ts") >= F.lit(promo.starts_at)) & (F.col("event_ts") < F.lit(promo.ends_at))
        return spark.table(table).where(in_window & (F.col("category") == promo.category)) \
            .groupBy("event_type").count()

    def q3():
        """The whole slice by category (a full scan)."""
        return spark.table(table).groupBy("category").count()

    # measure runs each query --runs times and records time, files and bytes read (from the UI)
    return {q: C.measure(spark, f"{tag}:{q}", b, args.runs) for q, b in (("Q1", q1), ("Q2", q2), ("Q3", q3))}


# ------------------------------------------------------------------ write the same rows in each layout, then time the queries
spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {X}")
for k, (part, codec, size) in LAYOUTS.items():
    T = f"{X}.ev_{k}"
    # skipped if the copy already exists, so a re-run only re-times the queries
    if not spark.catalog.tableExists(T):
        with C.Timer("07_layout", f"write_{k}"):
            # an empty table with the events' columns and this layout's settings ('WHERE false' copies no rows)
            spark.sql(f"CREATE TABLE {T} USING iceberg {f'PARTITIONED BY ({part})' if part else ''} "
                      f"TBLPROPERTIES ('write.parquet.compression-codec'='{codec}', "
                      f"'write.target-file-size-bytes'='{size}') AS SELECT * FROM {C.t('events')} WHERE false")
            # the unpartitioned copy is sorted by time instead, so time filters can still skip files
            if not part:
                spark.sql(f"ALTER TABLE {T} WRITE ORDERED BY event_ts")
            # then the same slice of rows is written into it
            sl.writeTo(T).append()
    # file count and size of this layout, from the table's own file list
    f = spark.sql(f"SELECT COUNT(*) n, SUM(file_size_in_bytes) b FROM {T}.files").first()
    out["layouts"][k] = {"files": f.n, "mb": round(f.b / 1e6, 1), "avg_file_mb": round(f.b / f.n / 1e6, 2),
                         "queries": queries(T, k)}

# which ingest days contain the tiny micro-batch files (their names start with 'mb-')
# small files: the micro-batch days straight from the raw folders vs the same days from the table
days = sorted({p.split("ingest_date=")[1][:10] for p in glob.glob(f"{C.DATA_ROOT}/clickstream/ingest_date=*/mb-*")})
if days:
    folders = [f"{C.DATA_ROOT}/clickstream/ingest_date={d}" for d in days]
    files = [f for d in folders for f in glob.glob(f"{d}/*.parquet")]

    def raw():
        """Events per day read straight from the raw folders, one task per tiny file."""
        return spark.read.schema(C.PLATFORM_EVENTS).parquet(*folders).groupBy(F.to_date("event_ts")).count()

    def cur():
        """The same count from the curated table, where those days are already packed into big files."""
        first, last_s = F.lit(days[0]).cast("timestamp_ntz"), F.lit(f"{days[-1]} 23:59:59").cast("timestamp_ntz")
        return C.table(spark, "events").where(F.col("event_ts").between(first, last_s)) \
            .groupBy(F.to_date("event_ts")).count()

    out["small_files"] = {"days": [days[0], days[-1]], "raw_files": len(files),
                          "raw_avg_kb": round(sum(map(os.path.getsize, files)) / len(files) / 1024, 1),
                          "raw": C.measure(spark, "raw_folders", raw, args.runs),
                          "curated": C.measure(spark, "curated_table", cur, args.runs)}

C.save_json(C.report_path("layout", "layout_experiment.json"), out)
print(json.dumps(out, indent=1, default=str))
spark.stop()
