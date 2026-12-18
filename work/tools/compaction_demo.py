"""
compaction_demo.py - shows what compaction does to a table made of small files.

Run:  docker compose exec spark spark-submit /home/jovyan/work/tools/compaction_demo.py

The curated tables already write one file per day, so on them compaction had nothing to merge
(maintenance_2026-12-18_1024.json). This builds a throwaway table, lake.kk_scratch.events_microbatch, from the
raw micro-batch days (the 8,843 tiny files of Jul-Oct 2025), written the way they arrived: one
data file per source file. It then measures the table, times one query, runs the same compaction
call as 06_maintenance.py, and measures and times again. The rows are fingerprinted before and
after, to show compaction changed no data. The raw exports are only read; the real tables are not
touched; the scratch table is dropped at the end unless --keep is given.
Writes reports/maintenance/compaction_demo.json.
"""
import argparse
import glob
import json
import os
import sys
import time

from pyspark.sql import functions as F

# the jobs folder next to this tools folder, wherever the project sits
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "jobs"))
import common as C  # noqa: E402

# --runs: times each query is run (first = cold); --keep: leave the scratch table for inspection
ap = argparse.ArgumentParser()
ap.add_argument("--runs", type=int, default=3)
ap.add_argument("--keep", action="store_true")
a = ap.parse_args()
spark = C.spark_session("05A-compaction-demo")
C.time_whole_job("compaction_demo")             # one line in runs.jsonl when the script ends

T = "lake.kk_scratch.events_microbatch"
SHORT = T.split(".", 1)[1]                     # the name the CALL procedures expect
TARGET = 134217728                              # 128 MB, the same target as 06_maintenance.py

# the ingest days that hold the micro-batch files (their names start with 'mb-'), as 07 finds them
days = sorted({p.split("ingest_date=")[1][:10] for p in glob.glob(f"{C.DATA_ROOT}/clickstream/ingest_date=*/mb-*")})
files = [f for d in days for f in glob.glob(f"{C.DATA_ROOT}/clickstream/ingest_date={d}/*.parquet")]
out = {"source": {"days": [days[0], days[-1]], "files": len(files),
                  "avg_kb": round(sum(map(os.path.getsize, files)) / len(files) / 1024, 1)}}


def table_state():
    """Live data files, their total and average size, and the manifests that list them."""
    f = spark.sql(f"SELECT COUNT(*) n, SUM(file_size_in_bytes) b FROM {T}.files").first()
    m = spark.sql(f"SELECT COUNT(*) FROM {T}.manifests").first()[0]
    return {"data_files": f.n, "mb": round(f.b / 1e6, 1), "avg_file_kb": round(f.b / f.n / 1024, 1),
            "manifests": m}


def fingerprint():
    """Row count and the sum of a hash of every row: equal before and after = no data changed."""
    df = spark.table(T)
    r = df.agg(F.count("*").alias("n"),
               F.sum(F.xxhash64(*sorted(df.columns)).cast("decimal(38,0)")).alias("h")).first()
    return [r.n, str(r.h)]


def daily_query():
    """Adwoa's kind of question over the period: events per day and type (a fresh query each run)."""
    return spark.table(T).groupBy(F.to_date("event_ts").alias("day"), "event_type").count()


# ------------------------------------------------------------------ 1. build the small-file table
spark.sql(f"DROP TABLE IF EXISTS {T} PURGE")
spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.kk_scratch")
# no shuffle before writing ('none') and one open file per day ('fanout'), so each source file's rows
# land in their own small file per day, as an append on arrival would leave them
spark.sql(f"CREATE TABLE {T} ({C.PLATFORM_EVENTS}) USING iceberg PARTITIONED BY (days(event_ts)) "
          "TBLPROPERTIES ('format-version'='2', 'write.parquet.compression-codec'='zstd', "
          f"'write.target-file-size-bytes'='{TARGET}', 'write.distribution-mode'='none', "
          "'write.spark.fanout.enabled'='true')")
# one read task per source file: a 128 MB open cost per file means no two files share a task
spark.conf.set("spark.sql.files.openCostInBytes", str(TARGET))
spark.conf.set("spark.sql.files.maxPartitionBytes", str(TARGET))
with C.Timer("compaction_demo", "build_small_file_table"):
    spark.read.schema(C.PLATFORM_EVENTS).parquet(*files).writeTo(T).append()
spark.conf.unset("spark.sql.files.openCostInBytes")
spark.conf.unset("spark.sql.files.maxPartitionBytes")

out["before"] = {**table_state(), "query": C.measure(spark, "before_compaction", daily_query, a.runs)}
fp_before = fingerprint()

# ------------------------------------------------------------------ 2. compact, as 06_maintenance.py does
t0 = time.time()
res = spark.sql(f"CALL lake.system.rewrite_data_files(table => '{SHORT}', "
                f"options => map('min-input-files', '2', 'target-file-size-bytes', '{TARGET}'))").first()
spark.sql(f"CALL lake.system.rewrite_manifests('{SHORT}')").collect()
out["compaction"] = {"seconds": round(time.time() - t0, 1), **res.asDict()}

out["after"] = {**table_state(), "query": C.measure(spark, "after_compaction", daily_query, a.runs)}
out["rows_unchanged"] = fingerprint() == fp_before
out["rows"] = fp_before[0]

if not a.keep:
    spark.sql(f"DROP TABLE IF EXISTS {T} PURGE")   # scratch only: nothing else reads it

C.save_json(C.report_path("maintenance", "compaction_demo.json"), out)
b, f = out["before"], out["after"]
print(json.dumps({"rows": out["rows"], "rows_unchanged": out["rows_unchanged"],
                  "data_files": [b["data_files"], f["data_files"]], "avg_file_kb": [b["avg_file_kb"], f["avg_file_kb"]],
                  "manifests": [b["manifests"], f["manifests"]],
                  "query_first_s": [b["query"]["first_s"], f["query"]["first_s"]],
                  "query_warm_s": [b["query"]["warm_median_s"], f["query"]["warm_median_s"]],
                  "compaction_s": out["compaction"]["seconds"]}, indent=1))
spark.stop()
