"""
check_other_months.py - proves that reprocessing one month leaves every other month untouched.

Run:  docker compose exec spark spark-submit /home/jovyan/work/tools/check_other_months.py --month 2026-03 --stage before
      docker compose exec spark bash /home/jovyan/work/tools/run_pipeline.sh --profile p4_final --month 2026-03
      docker compose exec spark spark-submit /home/jovyan/work/tools/check_other_months.py --month 2026-03 --stage after

The same fingerprint as 08_verify_month.py (row count and the sum of a hash of every row), taken
for every month except the one reprocessed, in the three tables a month's run rewrites. If any
row in another month is lost, added or changed between "before" and "after", its month differs.
Writes reports/verification/other_months_<month>.json. Reads only; changes nothing.
"""
import argparse
import json
import os
import sys

from pyspark.sql import functions as F

# the jobs folder next to this tools folder, wherever the project sits
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "jobs"))
import common as C  # noqa: E402

# --month: the month being reprocessed; --stage: 'before' the reprocess or 'after' it
ap = argparse.ArgumentParser()
ap.add_argument("--month", required=True)
ap.add_argument("--stage", required=True, choices=["before", "after"])
a = ap.parse_args()
spark = C.spark_session(f"05A-other-months-{a.month}-{a.stage}")
C.time_whole_job("other_months", a.stage, month=a.month)   # one line in runs.jsonl when the script ends

fp = {}
# the three tables a month's reprocess rewrites, each with the time column that decides its month
for name, ts in (("events", "event_ts"), ("order_lines", "order_ts"), ("hourly_category", "hour")):
    df = C.table(spark, name)
    month = F.date_format(ts, "yyyy-MM")
    # one pass per table: every month except the reprocessed one, [rows, sum of row hashes]
    rows = (df.where(month != a.month)
              .groupBy(month.alias("m"))
              .agg(F.count("*").alias("n"),
                   F.sum(F.xxhash64(*sorted(df.columns)).cast("decimal(38,0)")).alias("h"))
              .collect())
    # the hash sum is saved as text, as in 08_verify_month.py: about 22 digits, beyond exact JSON numbers
    fp[name] = {r["m"]: [r["n"], str(r["h"])] for r in sorted(rows, key=lambda r: r["m"])}

path = C.report_path("verification", f"other_months_{a.month}.json")
saved = C.load_json(path, {})
saved[a.stage] = fp
# once both stages exist, write the verdict and list any month that moved
if {"before", "after"} <= saved.keys():
    changed = [f"{t}:{m}" for t in saved["before"]
               for m in sorted(set(saved["before"][t]) | set(saved["after"][t]))
               if saved["before"][t].get(m) != saved["after"][t].get(m)]
    saved["months_compared"] = {t: len(saved["before"][t]) for t in saved["before"]}
    saved["changed"] = changed
    saved["verdict"] = "UNCHANGED" if not changed else "CHANGED"
C.save_json(path, saved)
print(json.dumps({k: v for k, v in saved.items() if k not in ("before", "after")}
                 or {a.stage: {t: f"{len(v)} months fingerprinted" for t, v in fp.items()}}, indent=1))
spark.stop()
