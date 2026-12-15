"""
08_verify_month.py - proves that reprocessing one month gives the same result as a full rebuild.

Run:  spark-submit 08_verify_month.py --month 2025-11 --label full        (after a full rebuild)
      tools/run_pipeline.sh --month 2025-11                                (reprocess the month)
      spark-submit 08_verify_month.py --month 2025-11 --label reprocess    (prints MATCH or DIFFERENT)

A fingerprint per table for the month: the row count, and the sum of a hash of every
column of every row. A sum does not depend on row order or file layout, so equal rows
give equal fingerprints, and one lost, duplicated or changed value changes it.
"""
import argparse
import json

from pyspark.sql import functions as F

import common as C

# --month: which month to fingerprint; --label: 'full' after a full rebuild, 'reprocess' after a --month run
ap = argparse.ArgumentParser()
ap.add_argument("--month", required=True)
ap.add_argument("--label", required=True)
a = ap.parse_args()
spark = C.spark_session(f"05A-08-verify-{a.month}")
C.time_whole_job("08_verify", a.month, label=a.label)   # one line in runs.jsonl when the script ends

# one fingerprint per table: [row count, sum of row hashes]
fp = {}
# the three tables a month's reprocess rewrites, each with the time column that decides its month
for name, ts in (("events", "event_ts"), ("order_lines", "order_ts"), ("hourly_category", "hour")):
    # only this month's rows
    df = C.table(spark, name).where(C.in_month(ts, a.month))
    # xxhash64 turns each whole row (columns in a fixed, sorted order) into one number; the sum of those
    # numbers does not depend on row order or file layout, so equal rows give equal fingerprints.
    # decimal(38,0) keeps the sum exact (a 64-bit integer could overflow).
    r = df.agg(F.count("*"), F.sum(F.xxhash64(*sorted(df.columns)).cast("decimal(38,0)"))).first()
    # the sum is stored as text so JSON keeps every digit
    fp[name] = [r[0], str(r[1])]

# fingerprints are kept in one file, per month and per label, so the two runs can be compared
path = C.report_path("verification", "month_fingerprints.json")
saved = C.load_json(path, {})
saved.setdefault(a.month, {})[a.label] = fp
# once both labels exist for the month, write the verdict
if {"full", "reprocess"} <= saved[a.month].keys():
    saved[a.month]["verdict"] = "MATCH" if saved[a.month]["full"] == saved[a.month]["reprocess"] else "DIFFERENT"
C.save_json(path, saved)
print(json.dumps(saved[a.month], indent=1))
spark.stop()
