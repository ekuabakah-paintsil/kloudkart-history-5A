"""
03_marts_and_report.py - the promotion-performance table Nana asked for.

Run:  spark-submit /home/jovyan/work/jobs/03_marts_and_report.py [--month YYYY-MM]

Step 1 - lake.kk.hourly_category: one row per hour per category, plus an 'ALL' row
per hour, with views, cart adds, purchases, orders, revenue and discounts. Every
promotion starts on the hour and lasts whole hours, so this small table answers
every promotion question exactly, and it is what Adwoa queries by day and category.

Step 2 - lake.kk.promo_results: each promotion's window against the same clock hours
on comparable ordinary days: 1 to 4 weeks before and after (same weekday), dropping
any week that overlaps a promotion touching the same category (or a store-wide one),
the cut-over outage, or the edges of the history; the nearest 4 clean weeks are averaged.

Revenue = quantity x unit price - discount, on lines not cancelled and not returned.
"Pays for itself" = more revenue after discounts than the same hours normally bring.
Everything is also given without the bulk reseller, who can swing a window alone.
"""
import argparse
import json

from pyspark.sql import functions as F
from pyspark.sql.window import Window

import common as C

# --month: rebuild only that month's hours (promo_results is always rebuilt whole)
ap = argparse.ArgumentParser()
ap.add_argument("--month")
month = ap.parse_args().month
spark = C.spark_session(f"05A-03-report-{month or 'full'}")


# used in every aggregation below: true -> 1, false -> 0, then summed
def n(cond):
    """Count of rows where cond is true, inside one aggregation."""
    return F.sum(cond.cast("long"))


# ------------------------------------------------------------------ step 1: hourly table
# Turns the cleaned tables into one row per hour per category. Every later question
# (a promotion window, a comparison week, Adwoa's day-by-category view) is a sum of these rows.
with C.Timer("03_report", "hourly", scope=month or "full"):
    ev = C.table(spark, "events").select("event_ts", "category", "event_type")   # only the 3 columns needed
    ol = C.table(spark, "order_lines")
    if month:
        # month mode: only that month's rows
        ev, ol = ev.where(C.in_month("event_ts", month)), ol.where(C.in_month("order_ts", month))
    # date_trunc('hour') rounds 14:37 down to 14:00, so every event falls into its hour
    ev = ev.withColumn("hour", F.date_trunc("hour", "event_ts").cast("timestamp_ntz"))
    # views, cart adds and purchases counted in ONE pass over the events
    ev_aggs = [n(F.col("event_type") == w).alias(a) for w, a in
               [("view", "views"), ("cart_add", "cart_adds"), ("purchase", "purchases")]]

    # revenue rules: only delivered/pending lines earn money; revenue = quantity x price - discount
    kept = F.col("status").isin(C.REVENUE_STATUSES)
    gross, disc = F.col("quantity") * F.col("unit_price_ghs"), F.col("discount_ghs")
    # 'other' = any buyer who is not the bulk reseller (anonymous buyers included)
    other = F.col("customer_id").isNull() | (F.col("customer_id") != C.RESELLER)

    def money(v, c=None):
        """Sum v over kept lines that also meet condition c (all kept lines if c is None), to 2 decimals."""
        cond = kept if c is None else kept & c
        return F.sum(F.when(cond, v).otherwise(0)).cast("decimal(18,2)")

    ol = ol.withColumn("hour", F.date_trunc("hour", "order_ts").cast("timestamp_ntz"))   # order hour, after the gateway fix
    # one pass over the order lines gives every figure, with and without the reseller
    ol_aggs = [F.countDistinct(F.when(kept, F.col("order_id"))).alias("orders"),
               F.countDistinct(F.when(kept & other, F.col("order_id"))).alias("orders_ex_reseller"),
               money(gross).alias("gross_ghs"), money(disc).alias("discount_ghs"),
               money(gross - disc).alias("net_revenue_ghs"),
               money(gross, other).alias("gross_ex_reseller_ghs"), money(disc, other).alias("discount_ex_reseller_ghs"),
               money(gross - disc, other).alias("net_revenue_ex_reseller_ghs"),
               n(F.col("status") == "pending").alias("lines_pending")]

    def both(df, aggs):
        """Per category, plus an 'ALL' row per hour computed separately (distinct orders do not add up)."""
        return (df.where("category is not null").groupBy("hour", "category").agg(*aggs)
                .unionByName(df.groupBy("hour").agg(*aggs).withColumn("category", F.lit("ALL"))))

    # full_outer: keep hours that have events but no orders, and the reverse; missing counts become 0
    hourly = both(ev, ev_aggs).join(both(ol, ol_aggs), ["hour", "category"], "full_outer").na.fill(0)
    # written by month like the curated tables, so a one-month reprocess replaces only that month
    C.write(spark, hourly, "hourly_category",
            "(hour timestamp_ntz, category string, views bigint, cart_adds bigint, purchases bigint, "
            "orders bigint, orders_ex_reseller bigint, gross_ghs decimal(18,2), discount_ghs decimal(18,2), "
            "net_revenue_ghs decimal(18,2), gross_ex_reseller_ghs decimal(18,2), "
            "discount_ex_reseller_ghs decimal(18,2), net_revenue_ex_reseller_ghs decimal(18,2), "
            "lines_pending bigint) USING iceberg PARTITIONED BY (months(hour)) "
            "TBLPROPERTIES ('format-version'='2', 'write.parquet.compression-codec'='zstd')",
            ts="hour", month=month)

# ------------------------------------------------------------------ step 2: promotions vs ordinary days
# Each promotion's window is compared with the same clock hours on ordinary weeks (ADR-005).
with C.Timer("03_report", "promo_results"):
    h = C.table(spark, "hourly_category")
    # 'scope' = the category a promotion covers ('ALL' = store-wide)
    p = C.table(spark, "promotions").withColumnRenamed("category", "scope")
    # every metric column of the hourly table is summed the same way
    metrics = [c for c in h.columns if c not in ("hour", "category")]

    # Column prefixes below: b_ = a candidate baseline window (the same hours on another week);
    # o_ = an obstacle that can spoil it (another promotion, or the outage days).
    # candidate comparison weeks: the same hours 1-4 weeks either side
    # explode turns one promotion row into 8 rows, one per offset in days
    cand = (p.select("promo_code", "scope", "starts_at", "ends_at",
                     F.explode(F.array(*[F.lit(d) for d in (-28, -21, -14, -7, 7, 14, 21, 28)])).alias("offset"))
            # make_dt_interval(days) shifts the window by that many days, same weekday and hours
            .withColumn("b_start", F.col("starts_at") + F.make_dt_interval(F.col("offset")))
            .withColumn("b_end", F.col("ends_at") + F.make_dt_interval(F.col("offset"))))
    # a week is spoiled by any promotion touching the same category (or store-wide), or the outage
    # everything that can spoil a comparison week: every promotion, plus the two outage days
    block = p.select(F.col("scope").alias("o_scope"), F.col("starts_at").alias("o_start"), F.col("ends_at").alias("o_end"))
    # outage days block every category
    block = block.unionByName(spark.createDataFrame([(d,) for d in C.DARK_DAYS], "d string").select(
        F.lit("ALL").alias("o_scope"), F.to_timestamp_ntz("d").alias("o_start"),
        (F.to_timestamp_ntz("d") + F.expr("INTERVAL 1 DAY")).alias("o_end")))
    # left_semi keeps a candidate week if it overlaps ANY blocker in the same category or store-wide
    # (two time ranges overlap when each one starts before the other ends)
    spoiled = cand.join(F.broadcast(block), (F.col("b_start") < F.col("o_end")) & (F.col("o_start") < F.col("b_end"))
                        & ((F.col("scope") == "ALL") | (F.col("o_scope") == "ALL") | (F.col("o_scope") == F.col("scope"))),
                        "left_semi")
    # the comparison week must also sit fully inside the history
    inside = (F.col("b_start") >= F.lit(f"{C.HISTORY_FROM} 00:00:00").cast("timestamp_ntz")) & \
             (F.col("b_end") <= F.lit(f"{C.add_months(C.HISTORY_UNTIL[:7], 1)}-01").cast("timestamp_ntz"))
    # nearest first: 7 days away beats 14; a tie goes to the earlier week
    nearest = Window.partitionBy("promo_code").orderBy(F.abs("offset"), "offset")
    # left_anti removes the spoiled weeks; then the 4 nearest clean ones are kept
    chosen = (cand.join(spoiled.select("promo_code", "offset"), ["promo_code", "offset"], "left_anti").where(inside)
              .withColumn("rk", F.row_number().over(nearest)).where("rk <= 4"))

    def window_sums(frame, start, end):
        """Sum the hourly metrics over each window, for the window's category."""
        keys = [c for c in ("promo_code", "offset") if c in frame.columns]
        # join each window to its hourly rows
        return (frame.join(h, (h.category == frame.scope) & (h.hour >= frame[start]) & (h.hour < frame[end]), "left")
                .groupBy(*keys).agg(*[F.coalesce(F.sum(m), F.lit(0)).alias(m) for m in metrics]))

    # baseline = the average of the chosen weeks; baseline_weeks says how many were found
    base = (window_sums(chosen, "b_start", "b_end").groupBy("promo_code")
            .agg(F.count("*").alias("baseline_weeks"), *[F.avg(m).alias(f"base_{m}") for m in metrics]))
    # one row per promotion: its own window totals beside its baseline
    r = p.join(window_sums(p, "starts_at", "ends_at"), "promo_code").join(base, "promo_code", "left")

    def lift(m):
        """Window / baseline for metric m (try_divide: a zero baseline gives null instead of an error)."""
        return F.round(F.try_divide(F.col(m), F.col(f"base_{m}")), 2).alias(f"{m}_lift")

    def extra(m):
        """Window - baseline for metric m: what the promotion added on top of a normal week."""
        return F.round(F.col(m) - F.col(f"base_{m}"), 2)

    results = r.select(
        "promo_code", "promo_name", F.col("scope").alias("category"), "discount_pct", "starts_at", "ends_at",
        "baseline_weeks",
        # for each of the 4 counts: the window figure, its baseline and the lift, side by side
        *[x for m in ("views", "cart_adds", "purchases", "orders")
          for x in (F.col(m), F.round(f"base_{m}", 2).alias(f"{m}_baseline"), lift(m))],
        F.col("net_revenue_ghs"), F.round("base_net_revenue_ghs", 2).alias("net_revenue_baseline_ghs"),
        extra("net_revenue_ghs").alias("extra_net_revenue_ghs"), F.col("discount_ghs").alias("discount_given_ghs"),
        extra("net_revenue_ex_reseller_ghs").alias("extra_net_revenue_ex_reseller_ghs"),
        extra("gross_ex_reseller_ghs").alias("extra_gross_ex_reseller_ghs"),
        extra("discount_ex_reseller_ghs").alias("extra_discount_ex_reseller_ghs"),
        F.col("lines_pending").alias("pending_lines_in_window"))
    # the verdict is judged WITHOUT the reseller, so one bulk order cannot decide it
    results = results.withColumn("pays_for_itself", F.col("extra_net_revenue_ex_reseller_ghs") > 0).orderBy("starts_at")
    C.replace(spark, results, "promo_results")      # 74 rows: rebuilt whole every run

    # 74 rows: small enough to bring into pandas for the CSV and the summary
    pdf = results.toPandas()
    pdf.to_csv(C.report_path("promotions", "promo_results.csv"), index=False)
    # flash sales have codes starting with 'FS'
    flash = pdf[pdf.promo_code.str.startswith("FS")]
    summary = {"promotions": len(pdf), "with_4_clean_weeks": int((pdf.baseline_weeks == 4).sum()),
               "pay_for_themselves_ex_reseller": int(pdf.pays_for_itself.sum()),
               "flash_sales": len(flash), "flash_paying": int(flash.pays_for_itself.sum()),
               "median_orders_lift_flash": float(flash.orders_lift.median()),
               "extra_net_revenue_ex_reseller_ghs": float(pdf.extra_net_revenue_ex_reseller_ghs.sum()),
               "discount_given_ghs": float(pdf.discount_given_ghs.sum()),
               "pending_lines_in_windows": int(pdf.pending_lines_in_window.sum())}
    C.save_json(C.report_path("promotions", "promo_summary.json"), summary)   # headline figures for the memo
    print(json.dumps(summary, indent=1))
C.ui_evidence(spark, f"03_report_{month or 'full'}")   # Spark UI stage metrics -> reports/spark_ui/ui_03_report_<scope>.json
spark.stop()
