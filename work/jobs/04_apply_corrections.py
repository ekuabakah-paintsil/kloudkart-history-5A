"""
04_apply_corrections.py - Finance's corrections, merged safely, with before/after by time travel.

Run:  spark-submit /home/jovyan/work/jobs/04_apply_corrections.py   (after 02 and 05; before 03)
      ... --month 2026-03   re-apply only to one month that was just reprocessed

A full run labels every row against the whole history and writes the audit file for Finance.
A one-month run (--month) only re-applies the corrections whose order lines are in that month:
it reads that month's lines alone, writes no audit file, and skips the MERGE entirely when the
month has nothing to correct (most months), so a month reprocess stays fast.

Every row of the file gets exactly one outcome BEFORE anything touches the table:
  applied       matches one order line and is sensible
  duplicate     the same row pasted again: applied once only
  conflicting   two different amounts for one order line: not applied
  no_such_line  the order line is not in the history: not applied, sent back to Finance
  exceeds_line  a discount bigger than the line itself: not applied
  unreadable    the row could not be parsed: not applied
A MERGE with two source rows for one target row fails, so the clean-up is what makes it safe.

The good rows go in with ONE MERGE = one new snapshot. The snapshots before and after it
are tagged, so "before / after" is the same query on two named versions of the table,
and snapshot expiry (06) never deletes them. Re-running changes nothing: the job first counts
the lines that still need a change, and when that is 0 it makes no MERGE, no new version and
leaves the tags where they are.
"""
import argparse
import json

from pyspark.sql import functions as F
from pyspark.sql.window import Window

import common as C

ap = argparse.ArgumentParser()
ap.add_argument("--month", help="YYYY-MM: re-apply only to this month's order lines")
month = ap.parse_args().month
spark = C.spark_session("05A-04-corrections")
# the table every step of this job works on: lake.kk.order_lines
T = C.t("order_lines")

# ------------------------------------------------------------------ step 1: label every row of Finance's file
# Nothing is written to the table in this step; it decides what is safe to apply.
# a one-month run labels ~1,900 rows against one month of lines: 8 shuffle pieces instead of
# Spark's 200 (Spark UI, November run: three jobs of 200 tasks each for 1,891 rows)
default_parts = spark.conf.get("spark.sql.shuffle.partitions")
if month:
    spark.conf.set("spark.sql.shuffle.partitions", "8")
with C.Timer("04_corrections", "classify"):
    # _row numbers the rows in file order, so 'the first copy' of a duplicate is well defined
    corr = C.read_corrections(spark).withColumn("_row", F.monotonically_increasing_id())
    # _found is true for every order line in the history; after a left join it is null when the line is missing
    lines = C.table(spark, "order_lines")
    if month:   # one month: only its daily partitions are read
        lines = lines.where(C.in_month("order_ts", month))
    lines = lines.select("order_id", "line_no", "quantity", "unit_price_ghs", "promo_code", F.lit(True).alias("_found"))
    # rows with the same line, amount and reason are exact copies of each other
    same_row = Window.partitionBy("order_id", "line_no", "correct_discount_ghs", "reason").orderBy("_row")
    # the first rule that matches wins, so the most basic problem is named first
    outcome = (F.when(F.col("_corrupt").isNotNull(), "unreadable")
               .when(F.row_number().over(same_row) > 1, "duplicate")
               # collect_set gathers the different amounts given for one line; more than one = Finance disagrees with itself
               .when(F.size(F.collect_set("correct_discount_ghs").over(Window.partitionBy("order_id", "line_no"))) > 1,
                     "conflicting")
               .when(F.col("_found").isNull(), "outside_month" if month else "no_such_line")
               .when(F.col("correct_discount_ghs") > F.col("quantity") * F.col("unit_price_ghs"), "exceeds_line")
               .otherwise("applied"))
    # left join keeps every correction row, even those whose order line does not exist
    audit = corr.join(lines, ["order_id", "line_no"], "left").withColumn("outcome", outcome).drop("_row", "_found").cache()
    # how many rows got each outcome, e.g. {'applied': 1884, 'duplicate': 2, ...}
    counts = {r.outcome: r["count"] for r in audit.groupBy("outcome").count().collect()}
    assert sum(counts.values()) == corr.count(), "every row of the file must have exactly one outcome"
    # the labelled file goes back to Finance so they can see which rows were not applied
    # (full runs only: a one-month run labels other months' rows "outside_month")
    if not month:
        audit.drop("_corrupt").toPandas().to_csv(C.report_path("corrections", "corrections_audit.csv"), index=False)
        # the rows not applied also go to lake.kk.quarantine, so every rejected row of every source is in one place
        rejected = (audit.where("outcome <> 'applied'")
                    .withColumn("_problem", F.concat(F.lit("correction "), F.col("outcome")))
                    .withColumn("_file", F.lit("corrections/finance_corrections.csv"))
                    .withColumn("_no_time", F.lit(None).cast("timestamp_ntz"))
                    .drop("outcome", "quantity", "unit_price_ghs", "promo_code"))
        C.quarantine(spark, rejected, "finance_corrections", "full", ["order_id", "line_no"], "_no_time")
    # only the 'applied' rows become the source of the MERGE. They are collected (~1,900 rows) and
    # turned back into a fixed table: Iceberg's MERGE refuses a source whose plan contains a
    # non-deterministic step (monotonically_increasing_id above), because it reads the source twice
    good = audit.where("outcome = 'applied'").select("order_id", "line_no", "correct_discount_ghs", "reason")
    spark.createDataFrame(good.collect(), good.schema).createOrReplaceTempView("fixes")

# ------------------------------------------------------------------ step 2: apply in one MERGE, tag before and after
spark.conf.set("spark.sql.shuffle.partitions", default_parts)   # back to the profile's setting
applied = counts.get("applied", 0)
if month and not applied:
    # nothing in this month to correct: no MERGE, no new snapshot, tags left where they are
    C.log_run("04_corrections", "merge", 0, status="skipped: no corrections in this month", scope=month)
else:
    with C.Timer("04_corrections", "merge", applied=applied, scope=month or "full"):
        # REFRESH makes sure Spark sees the latest version of the table (05 may have just changed it)
        spark.sql(f"REFRESH TABLE {T}")
        # the version of the table BEFORE the corrections
        before = C.snapshot_id(spark, "order_lines")
        reason = "correction_reason" in C.table(spark, "order_lines").columns   # added by 05 (mid-lab change)
        # one month: the time condition lets Iceberg skip every other month's files
        scope_sql = (f" AND t.order_ts >= TIMESTAMP_NTZ '{month}-01 00:00:00'"
                     f" AND t.order_ts < TIMESTAMP_NTZ '{C.add_months(month, 1)}-01 00:00:00'") if month else ""
        # the lines that still need a change: wrong discount, or no reason yet
        need = ("t.discount_ghs <> s.correct_discount_ghs" + (" OR t.correction_reason IS NULL" if reason else ""))
        to_change = spark.sql(f"""SELECT COUNT(*) FROM {T} t JOIN fixes s
                                  ON t.order_id = s.order_id AND t.line_no = s.line_no{scope_sql}
                                  WHERE {need}""").first()[0]
        C.log_run("04_corrections", "rows_to_change", 0, rows=to_change, scope=month or "full")
        print(f"order lines still needing a correction: {to_change:,}")
        if to_change:
            # MERGE matches each fix to its order line and updates only lines whose value is different
            spark.sql(f"""
                MERGE INTO {T} t USING fixes s
                ON t.order_id = s.order_id AND t.line_no = s.line_no{scope_sql}
                WHEN MATCHED AND ({need})
                THEN UPDATE SET t.discount_ghs = s.correct_discount_ghs{", t.correction_reason = s.reason" if reason else ""}""")
        # the version AFTER the corrections
        after = C.snapshot_id(spark, "order_lines")
        # a tag is a name for a version; RETAIN 365 DAYS stops maintenance from deleting it.
        # Only moved when this run changed something: a second run (nothing left to change) makes
        # no new version, and re-tagging would point "finance_before" at already-corrected data
        if to_change:
            for tag, snap in (("finance_before", before), ("finance_after", after)):
                spark.sql(f"ALTER TABLE {T} CREATE OR REPLACE TAG {tag} AS OF VERSION {snap} RETAIN 365 DAYS")

    # (the same SQL is run against each tag, so the only difference is the corrections)
    # before / after: one query, two versions of the table
    # the promotions touched by the corrections, as a SQL list: 'FS2603A', ...
    promos = ",".join(f"'{r.promo_code}'" for r in audit.where("outcome = 'applied'").select("promo_code").distinct().collect())

    # VERSION AS OF '<tag>' reads the table as it was at that tag (time travel). Money is returned
    # as a number rounded to the pesewa, the same JSON convention as every other report
    def q(tag):
        return spark.sql(f"""
            SELECT promo_code, COUNT(*) AS lines,
                   ROUND(CAST(SUM(CASE WHEN status IN ('delivered','pending') THEN discount_ghs ELSE 0 END)
                              AS DOUBLE), 2) AS discount_ghs,
                   ROUND(CAST(SUM(CASE WHEN status IN ('delivered','pending') THEN quantity * unit_price_ghs - discount_ghs
                                  ELSE 0 END) AS DOUBLE), 2) AS net_revenue_ghs
            FROM {T} VERSION AS OF '{tag}' WHERE promo_code IN ({promos or "''"}) GROUP BY promo_code""").collect()

    # saved for the documents: outcome counts, the two snapshot ids, and each promotion before and after
    # (a month run writes its own file, so the full run's evidence is never overwritten)
    result = {"outcomes": counts, "rows_changed_this_run": to_change, "snapshot_before": before, "snapshot_after": after,
              "before": [r.asDict() for r in q("finance_before")], "after": [r.asDict() for r in q("finance_after")]}
    # a run that changed nothing writes its own file, so the evidence of the real correction run stays
    out = C.report_path("corrections", f"corrections_before_after{'_' + month if month else ''}{'' if to_change else '_rerun'}.json")
    C.save_json(out, result)
    print(json.dumps(result, indent=1, default=str))
spark.stop()
