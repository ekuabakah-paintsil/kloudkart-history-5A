"""
open_checks.py - answers the two open checks in data_findings.md from the curated tables.

Run:  docker compose exec spark spark-submit /home/jovyan/work/tools/open_checks.py

1. F-06: did any promotion run while the re-sent events (9-13 Feb 2026) were in the data?
2. F-03: the build moved 1,274,221 app lines back an hour, but the diagnosis counted 1,274,179
   as late against their own purchase click. Which 42 lines are the difference, and why?
   The build's rule is the time period (app channel, 1 Mar 2025 - 30 Apr 2026); the diagnosis
   needs a click to measure against, so a line can be moved without being counted as late.
Writes reports/data_quality/open_checks.json. Reads only; changes nothing.
"""
import json
import os
import sys

from pyspark.sql import functions as F

# the jobs folder next to this tools folder, wherever the project sits
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "jobs"))
import common as C  # noqa: E402

spark = C.spark_session("05A-open-checks")
C.time_whole_job("open_checks")             # one line in runs.jsonl when the script ends
out = {}

# ------------------------------------------------------------------ 1. promotions during the re-sent days
promos = C.read_promotions(spark)
# the re-sent days (F-06): 9 to 13 Feb 2026; RESEND_END is the first day after them
RESEND_START, RESEND_END = "2026-02-09", "2026-02-14"
# a promotion overlaps those days if it starts before RESEND_END and ends on or after RESEND_START
feb = promos.where((F.col("starts_at") < F.lit(RESEND_END).cast("timestamp_ntz"))
                   & (F.col("ends_at") >= F.lit(RESEND_START).cast("timestamp_ntz")))
out["promotions_9_13_feb_2026"] = [r.asDict() for r in feb.select("promo_code", "starts_at", "ends_at").collect()]

# ------------------------------------------------------------------ 2. the 42 app lines
# the purchase click of each order (the same rule as 01_diagnose pass 6)
click = (C.table(spark, "events").where("event_type = 'purchase'")
         .groupBy("order_id").agg(F.min("event_ts").alias("click")))
moved = C.table(spark, "order_lines").where("ts_corrected")              # lines the build moved back an hour
gap = F.unix_timestamp("order_ts_exported") - F.unix_timestamp("click")  # seconds from click to exported time
lines = moved.join(click, "order_id", "left").withColumn("gap_s", gap)
# each moved line falls in exactly one group
kind = (F.when(F.col("click").isNull(), "no purchase click")
         .when(F.col("gap_s") >= C.LATE_GAP_SECONDS, "late against its click (the diagnosis count)")
         .otherwise("moved, but under 50 min after its click"))
out["moved_lines_by_kind"] = {r.kind: r["count"] for r in lines.groupBy(kind.alias("kind")).count().collect()}
# a few of the lines that are not in the diagnosis count, to see what they look like
odd = lines.where(F.col("click").isNull() | (F.col("gap_s") < C.LATE_GAP_SECONDS))
examples = odd.select("order_id", "line_no", "channel", "order_ts_exported", "order_ts", "click", "gap_s", "status")
# sorted down to the line, so the same 10 examples come back in the same order on every run
out["examples"] = [r.asDict() for r in examples.orderBy("order_ts_exported", "order_id", "line_no").limit(10).collect()]
out["gap_s_of_those_lines"] = odd.agg(F.min("gap_s").alias("min"), F.max("gap_s").alias("max")).first().asDict()

C.save_json(C.report_path("data_quality", "open_checks.json"), out)
print(json.dumps(out, indent=1, default=str))
spark.stop()
