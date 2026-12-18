"""
02_build_curated.py - raw exports -> curated Iceberg tables (lake.kk.events, lake.kk.order_lines).

Full rebuild:  spark-submit /home/jovyan/work/jobs/02_build_curated.py
One month:     spark-submit /home/jovyan/work/jobs/02_build_curated.py --month 2026-03
(tools/run_pipeline.sh runs 02 -> 05 -> 04 -> 03 in order and times the whole run.)

The raw files are read once. Row counts for the reconciliation come for free:
raw rows from the Parquet footers, and the in-between counts from Spark
"observations" collected while the write runs, so no extra pass is needed.
"""
import argparse
import os
import time

from pyspark.sql import Observation
from pyspark.sql import functions as F

import common as C

# --month is optional: without it the whole history is rebuilt
ap = argparse.ArgumentParser()
ap.add_argument("--month", help="YYYY-MM: rebuild only this month")
month = ap.parse_args().month
scope = month or "full"                              # label used in logs, report names and the reconciliation

# ------------------------------------------------------------------ guards: stop BEFORE writing anything
# Both checks raise an error that names the file and the column, so a changed export
# can never be written into the history half-understood (drill 2).
with C.Timer("02_build", "check_exports", scope=scope):
    raw_rows = C.check_exports()                     # stops here if any export's layout changed
spark = C.spark_session(f"05A-02-build-{scope}")
orders = C.read_orders(spark, month)
C.check_order_values(orders)                         # stops here if an export's values changed meaning
cat = F.broadcast(C.read_products(spark).select("product_id", "category"))   # 1,200 rows: copied to every task
# format v2 allows row-level MERGE (Finance's corrections); zstd = smaller files at similar read speed
props = "TBLPROPERTIES ('format-version'='2', 'write.parquet.compression-codec'='zstd')"

# ------------------------------------------------------------------ reference tables (full rebuild only)
# Products and promotions are small lookup tables; a one-month reprocess never changes them.
if not month:
    C.write(spark, C.read_products(spark), "products",
            "(product_id int, product_name string, category string, subcategory string, brand string, "
            "list_price_ghs decimal(12,2), launched_on date) USING iceberg")
    C.write(spark, C.read_promotions(spark), "promotions",
            "(promo_code string, promo_name string, category string, hero_product_id int, discount_pct int, "
            "starts_at timestamp_ntz, ends_at timestamp_ntz) USING iceberg")

# ------------------------------------------------------------------ events
# Both storefronts -> one shape -> duplicates out -> rows that break a rule out (to quarantine)
# -> category added -> written. The Observations are counters that Spark fills in while the write runs.
seen, kept = Observation("events_read"), Observation("events_kept")
with C.Timer("02_build", "events", scope=scope):
    ev = C.unify_events(C.read_events(spark, month))
    if month:
        ev = ev.where(C.in_month("event_ts", month))   # late arrivals from later folders belong to this month
    ev = (ev.observe(seen, F.count(F.lit(1)).alias("rows"))                  # counter 1: rows read
          # ONE shuffle does two jobs (ADR-003): rows are grouped by event day, which the daily table
          # needs for writing, and a re-sent copy has the same event_id AND the same time as the
          # original, so duplicates meet in the same group and are removed there. Before, the rows
          # were shuffled twice: by event_id to remove duplicates, then again by day to write.
          .withColumn("_day", F.to_date("event_ts"))
          .drop("_file")                               # the only column in which a re-sent copy differs
          .repartition("_day")
          # F-06: a re-sent copy is identical to its original in every column, so whole rows are
          # compared. Spark does that with a hash table. dropDuplicates(["event_id"]) would keep "the
          # first" value of every other column, which Spark can only do by SORTING all 107M rows twice
          # (Spark UI, run C: 54 min of task time in that stage). Same result, far less work; if a
          # copy ever differed in any column, the duplicate count below would not match and the build fails.
          .dropDuplicates()
          # the rules every event must pass (data_contract.md): an unknown word, a missing id or a time
          # outside the history is never guessed at. The failed rows are written to the quarantine below.
          .withColumn("_problem", C.event_problem())
          .observe(kept, F.count(F.lit(1)).alias("rows"),                      # counter 2: rows after duplicates
                   F.sum(F.col("_problem").isNotNull().cast("int")).alias("failed"))   # ...of which failed a rule
          .where("_problem is null").drop("_problem")
          .join(cat, "product_id", "left").drop("_day"))                     # left join: no event is lost
    # the table is partitioned by the event's OWN time (not the folder date).
    # distribution-mode none: the rows are already grouped by day, so Iceberg must not shuffle them
    # again; fanout lets each task write its few days without sorting them first.
    C.write(spark, ev, "events",
            "(event_id string, session_id string, customer_id string, product_id int, category string, "
            "event_type string, event_type_raw string, event_ts timestamp_ntz, price_ghs decimal(12,2), "
            "device string, city string, referrer string, order_id string, app_version string, "
            f"source_era string) USING iceberg PARTITIONED BY (months(event_ts)) {props}",
            ts="event_ts", month=month,
            tblprops={"write.distribution-mode": "none", "write.spark.fanout.enabled": "true"})

# The events that failed a rule, kept with their reason in lake.kk.quarantine. The main pass above
# dropped the source file name (it is what makes re-sent copies differ), so the few failed rows are
# found again from the raw exports. This second read only happens when the main pass counted failures.
q_events = Observation("events_quarantined")
if kept.get["failed"]:
    with C.Timer("02_build", "quarantine_events", scope=scope):
        bad = C.unify_events(C.read_events(spark, month))
        if month:
            bad = bad.where(C.in_month("event_ts", month))
        bad = bad.withColumn("_problem", C.event_problem()).where("_problem is not null")
        # the same whole-row duplicate removal as the main pass, so both count the same rows
        bad = bad.dropDuplicates([c for c in bad.columns if c != "_file"])
        C.quarantine(spark, bad.observe(q_events, F.count(F.lit(1)).alias("rows")),
                     "events", scope, ["event_id"], "event_ts")

# ------------------------------------------------------------------ order lines
# clean_orders keeps the latest export of each line (F-02) and fixes the gateway hour (F-03).
o_seen, o_kept = Observation("orders_read"), Observation("orders_kept")
with C.Timer("02_build", "order_lines", scope=scope):
    ol = C.clean_orders(orders.observe(o_seen, F.count(F.lit(1)).alias("rows")))   # counter: rows read
    if month:
        ol = ol.where(C.in_month("order_ts", month))   # filtered on the corrected time, after the hour fix
    # the rules every order line must pass (data_contract.md). The lines are kept in memory (about
    # 5M rows) because they are used twice: the passing lines go to the curated table, the rest to quarantine.
    ol = ol.withColumn("_problem", C.order_problem()).persist()
    passed = F.col("_problem").isNull()
    good = (ol.observe(o_kept, F.count(F.lit(1)).alias("rows"),
                       F.sum(F.col("export_copies") - 1).alias("extra_copies"),   # copies dropped by "latest wins"
                       F.sum((~passed).cast("int")).alias("failed"),               # lines that failed a rule
                       F.sum((F.col("ts_corrected") & passed).cast("int")).alias("hour_fixed"))  # moved back 1 h
            .where(passed).drop("_problem")
            .join(cat, "product_id", "left").drop("_file"))
    C.write(spark, good, "order_lines",
            "(order_id string, line_no int, customer_id string, product_id int, category string, "
            "quantity int, unit_price_ghs decimal(12,2), discount_ghs decimal(12,2), promo_code string, "
            "order_ts timestamp_ntz, order_ts_exported timestamp_ntz, ts_corrected boolean, channel string, "
            "city string, status string, exported_at timestamp_ntz, export_date date, export_copies int) "
            f"USING iceberg PARTITIONED BY (months(order_ts)) {props}",
            ts="order_ts", month=month)
q_orders = Observation("orders_quarantined")
if o_kept.get["failed"]:
    C.quarantine(spark, ol.where("_problem is not null").observe(q_orders, F.count(F.lit(1)).alias("rows")),
                 "order_lines", scope, ["order_id", "line_no"], "order_ts")
ol.unpersist()

# ------------------------------------------------------------------ reconciliation: every raw row accounted for
# The Observations were filled during the writes above; .get reads their values.
e, k, o, ok = seen.get, kept.get, o_seen.get, o_kept.get
ev_failed, ol_failed = k["failed"] or 0, ok["failed"] or 0
rows = [("events: raw rows in the export files", raw_rows["legacy_events"] + raw_rows["platform_events"]),
        ("events: rows read for this scope", e["rows"]),
        ("events: left out, re-sent duplicate", e["rows"] - k["rows"]),                    # read - after duplicates
        ("events: left out, failed a rule (quarantined)", ev_failed),
        (f"events: written to {C.t('events')}", k["rows"] - ev_failed),
        ("order lines: raw rows in the export files", raw_rows["orders"]),
        ("order lines: rows read for this scope", o["rows"]),
        ("order lines: left out, second export copy", ok["extra_copies"] or 0),
        ("order lines: left out, failed a rule (quarantined)", ol_failed),
        ("order lines: app order time moved back one hour (kept)", ok["hour_fixed"] or 0),
        (f"order lines: written to {C.t('order_lines')}", ok["rows"] - ol_failed)]
counts = dict(rows)
for name, n in rows:
    print(f"  {name:<58} {n:>13,}")                  # one aligned line per stage
# Full rebuild: what was read must equal the raw footers, and written + dropped copies must
# equal what was read. A month cannot be compared with whole-history footers, so a month
# is proved by 08_verify_month.py instead.
balanced = month or (e["rows"] == rows[0][1] and o["rows"] == raw_rows["orders"]
                     and ok["rows"] + (ok["extra_copies"] or 0) == o["rows"])
# every row counted as failed must be in the quarantine table: no failed row is lost either
in_quarantine = ((q_events.get["rows"] if ev_failed else 0), (q_orders.get["rows"] if ol_failed else 0))
print(f"  {'quarantine: events / order lines written to ' + C.t('quarantine'):<58} "
      f"{in_quarantine[0]:>6,} / {in_quarantine[1]:,}")
balanced = balanced and in_quarantine == (ev_failed, ol_failed)
# Safety check for the one-shuffle design: the duplicates removed within each day must equal the
# duplicates 01_diagnose.py found by comparing every event_id with every other (no day involved).
# If a re-sent copy ever carried a different time, the two numbers would differ and the build fails.
diag = f"{C.BASE_REPORTS}/diagnosis/diagnosis_counts.json"   # the diagnosis ran on the real data once
if not month and os.path.exists(diag):
    expected = C.load_json(diag)["duplicate_event_extra_rows"] * C.COPIES
    print(f"  {'events: duplicates expected from the diagnosis':<58} {expected:>13,}")
    balanced = balanced and counts["events: left out, re-sent duplicate"] == expected
# saved as a table (history of every run) and as a JSON file for the documents
recon = spark.createDataFrame([(time.strftime("%Y-%m-%d %H:%M:%S"), scope, n, int(v)) for n, v in rows],
                              "run_at string, scope string, stage string, rows bigint")
C.append(spark, recon, "reconciliation", "(run_at string, scope string, stage string, rows bigint) USING iceberg")
report = dict(rows)
if month:   # a month run says what its zeros mean, so they are not read as a missing check
    report["note"] = ("One month only: 'rows read' and the left-out rows count this month's files, while the raw "
                      "totals cover the whole history. 'second export copy' is 0 unless this month was exported "
                      "twice (only 2025-11 was). The month itself is proved equal to the full rebuild by "
                      "08_verify_month.py.")
C.save_json(C.report_path("reconciliation", f"reconciliation_{scope}.json"), report)
C.ui_evidence(spark, f"02_build_{scope}")            # Spark UI stage metrics -> reports/spark_ui/ui_02_build_<scope>.json
spark.stop()
if not balanced:
    # non-zero exit: run_pipeline.sh stops, so no later step runs on a bad build
    raise SystemExit("RECONCILIATION FAILED: raw rows and written rows do not add up (see above)")
