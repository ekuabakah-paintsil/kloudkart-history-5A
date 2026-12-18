"""
01_diagnose.py - Deliverable 1 (data_findings.md): every data problem, counted.

Run (full history):  docker compose exec spark spark-submit /home/jovyan/work/jobs/01_diagnose.py
Run (dev copy):      docker compose exec -e DATA_ROOT=/home/jovyan/data/dev spark spark-submit /home/jovyan/work/jobs/01_diagnose.py
Output:              work/reports/diagnosis/diagnosis_counts.md (to read) and .json (used by 02_build to cross-check)

Read-only profiling of the raw exports (they are evidence and are never changed).
Counts each data problem, then measures what each one would do to the promotion
numbers if it were not caught. Every figure in data_findings.md comes from here.

How it stays cheap: the raw files are read ONCE into a small cached copy holding
only the columns the checks need, and checks that read the same rows are grouped
into one aggregation, so the whole diagnosis is a handful of passes over memory.
"""
import glob
import os
import time

from pyspark.sql import functions as F

import common as C   # the shared schemas and cleaning rules (same ones the pipeline uses)

t0 = time.time()
spark = C.spark_session("05A-01-diagnose")
C.time_whole_job("01_diagnose")             # one line in runs.jsonl when the script ends, even if it fails
R = {"data_root": C.DATA_ROOT}            # every result is collected here, then saved


def put(name, value):
    """Print one result and keep it for the report."""
    R[name] = value
    print(f"{name:<48} {value}", flush=True)


def n(cond):
    """Count of rows where `cond` is true, for use inside one agg().
    Each row scores 1 if the condition holds and 0 if not; the sum is the count."""
    return F.sum(F.when(cond, 1).otherwise(0))


# --------------------------------------------------------------- read once, cache small
# Every source is read with its declared schema (no inference) and both storefronts
# are put into one shape with the pipeline's own rules. Before unifying, each side
# keeps two raw facts the checks need: its price as written, and whether the shopper
# was anonymous (null on the old storefront, 0 on the new one). The folder path is
# reduced to a date and a re-send flag. This is the only time the raw files are read.
parts = [df.withColumn("price_raw", F.col("price_ghs") if "price_ghs" in df.columns
                       else F.col("price_pesewas").cast("double"))
           .withColumn("anon", F.coalesce(F.col("customer_id"), F.lit(0)) == 0)    # null (old) or 0 (new)
         for df in C.read_events(spark)]
ev = (C.unify_events(parts, extra=["price_raw", "anon"])
      # date in the folder name (ingest_date=YYYY-MM-DD); old-storefront folders have none,
      # so try_to_date returns null for them instead of failing
      .withColumn("folder_day", F.expr("try_to_date(regexp_extract(_file, 'ingest_date=([0-9-]+)', 1))"))
      .withColumn("resend", F.col("_file").contains("resend"))        # true for rows from the re-sent file
      .select("event_id", "product_id", "event_type", "event_type_raw", "event_ts", "order_id",
              "source_era", "folder_day", "resend", "price_raw", "anon")
      # products is tiny (~1,200 rows): broadcast sends a copy to every task, so the
      # large events table is never shuffled to make this join
      .join(F.broadcast(C.read_products(spark).select("product_id", "category")), "product_id", "left")
      .cache())                                       # kept in memory after the first pass; later passes reuse it
orders = C.read_orders(spark).cache()                 # every export, both layouts (small: order lines only)
clean = C.clean_orders(orders).cache()                # one row per line (latest export), gateway hour removed
promos = C.read_promotions(spark)
corr = C.read_corrections(spark)

# --------------------------------------------------------------- pass 1: events by storefront and word
# Volumes, the two vocabularies (F-01), anonymous shoppers (F-10), searches without
# a product (looks like a problem, checked) and purchase clicks all come from this one grouping.
words = ev.groupBy("source_era", "event_type_raw").agg(
    F.count("*").alias("rows"), n(F.col("anon")).alias("anon"),
    n(F.col("product_id").isNull()).alias("no_product")).collect()
for era in ("legacy", "platform"):
    put(f"events_{era}_rows", sum(r.rows for r in words if r.source_era == era))
put("event_words_by_storefront", {f"{r.source_era}:{r.event_type_raw}": r.rows for r in words})
put("anonymous_legacy_null_vs_platform_zero",
    " vs ".join(str(sum(r.anon for r in words if r.source_era == e)) for e in ("legacy", "platform")))
put("searches_without_product", sum(r.no_product for r in words if r.event_type_raw == "search"))
total_events = R["events_legacy_rows"] + R["events_platform_rows"]   # reused below instead of recounting

# --------------------------------------------------------------- pass 2: events by day
# Near-empty days (the cut-over weekend, not lost data), events landing in a later folder
# (F-07: folders are by arrival date) and the days the re-sent batch covers (F-06).
lag = F.datediff("folder_day", F.to_date("event_ts"))
days = ev.groupBy(F.to_date("event_ts").alias("d")).agg(
    F.count("*").alias("rows"), n(lag > 0).alias("late"), F.max(lag).alias("max_lag"),
    n(F.col("resend")).alias("resent")).collect()
per_day = {str(r.d): r.rows for r in days}
every_day = [str(r.d) for r in spark.sql(
    f"SELECT explode(sequence(date'{C.HISTORY_FROM}', date'{C.HISTORY_UNTIL}')) AS d").collect()]
# sequence() lists every calendar day of the history, so days with NO events show up too
typical = sorted(per_day.values())[len(per_day) // 2]                    # the median day
empty = [d for d in every_day if per_day.get(d, 0) < typical * 0.05]    # missing, or under 5% of a normal day
put("near_empty_days", {d: per_day.get(d, 0) for d in empty})
put("platform_events_in_a_later_folder", sum(r.late for r in days))
put("platform_max_days_late", max((r.max_lag or 0) for r in days))
put("resent_event_days", sorted(str(r.d) for r in days if r.resent))

# --------------------------------------------------------------- pass 3: events by product
# The most-viewed product's share (popular, not a data error; the skew risk) and the price unit
# (F-09): the median price of each product on each storefront, compared.
# median() ignores nulls, so median(when(storefront = X, price)) is that storefront's
# middle price for the product; the ratio of the two shows the unit change
prod = ev.where("product_id is not null").groupBy("product_id").agg(
    F.count("*").alias("rows"),
    F.median(F.when(F.col("source_era") == "legacy", F.col("price_raw"))).alias("old"),
    F.median(F.when(F.col("source_era") == "platform", F.col("price_raw"))).alias("new")).cache()
top = prod.orderBy(F.desc("rows")).first()
put("top_product_share_of_events", f"{top.product_id}: {top.rows / total_events:.1%}")
put("platform_price_over_legacy_price",
    round(prod.where("old > 0 and new > 0").agg(F.median(F.col("new") / F.col("old"))).first()[0], 1))

# --------------------------------------------------------------- pass 4: re-sent events (F-06)
# event_id must be unique. This is the one check that has to compare every id with
# every other id, so it is the one full shuffle in the job.
# group by id; an id with count > 1 was sent more than once; count - 1 = its extra copies
put("duplicate_event_extra_rows",                                  # 02_build cross-checks this number
    ev.groupBy("event_id").count().where("count > 1").agg(F.sum(F.col("count") - 1)).first()[0] or 0)
put("resend_files", [os.path.relpath(p, C.DATA_ROOT) for p in
                     glob.glob(f"{C.DATA_ROOT}/clickstream/*/*resend*.parquet")])

# --------------------------------------------------------------- small files (F-08)
# Read from the file system: no Spark needed to measure file sizes.
files = glob.glob(f"{C.DATA_ROOT}/clickstream/**/*.parquet", recursive=True)
mb = [f for f in files if os.path.basename(f).startswith("mb-")]
put("clickstream_files", len(files))
put("tiny_mb_files", len(mb))
put("tiny_mb_files_avg_kb", round(sum(map(os.path.getsize, mb)) / max(len(mb), 1) / 1024, 1))

# --------------------------------------------------------------- pass 5: order lines (F-02, F-04, and look-alikes that are not errors)
# clean_orders kept one copy per order line and recorded how many copies there were.
# Status counts, lines exported twice and the free gifts come from one grouping.
st = clean.groupBy("status").agg(
    F.count("*").alias("rows"), n(F.col("export_copies") > 1).alias("twice"),
    n((F.col("promo_code") == "FREEGIFT") & (F.col("unit_price_ghs") == 0)).alias("gift")).collect()
put("order_line_rows_raw", orders.count())
put("order_lines_unique", sum(r.rows for r in st))
put("orders_unique", clean.select("order_id").distinct().count())
put("status_counts", {r.status: r.rows for r in st})
put("order_lines_exported_twice", sum(r.twice for r in st))
put("free_gift_lines_at_price_0", sum(r.gift for r in st))
put("purchase_events", sum(r.rows for r in words if r.event_type_raw == "purchase"))   # one per LINE, not per order
put("cities", sorted(r.city for r in clean.select("city").distinct().collect()))

# Which exports hold the second copies, and did the status change between them?
twice = (orders.groupBy("order_id", "line_no")
         .agg(F.count("*").alias("copies"), F.collect_set("export_date").alias("exports"),
              F.countDistinct("status").alias("statuses"))
         .where("copies > 1"))
# collect_list gathers each line's export dates, flatten joins them into one list,
# array_distinct removes repeats: the result is the set of exports holding copies
s = twice.agg(F.array_distinct(F.flatten(F.collect_list("exports"))).alias("exports"),
              n(F.col("statuses") > 1).alias("changed")).first()
put("re_export_dates", sorted(str(d) for d in s.exports))
put("re_exported_lines_status_changed", s.changed)

# The reseller (real buyer, not a data error): average quantity and share of gross revenue.
gross = F.col("quantity") * F.col("unit_price_ghs")
cust = clean.groupBy("customer_id").agg(F.avg("quantity").alias("q"), F.sum(gross).alias("rev")).cache()
b = cust.orderBy(F.desc("q")).first()
put("bulk_buyer", f"{b.customer_id}: avg qty {b.q:.0f}, "
                  f"{float(b.rev) / float(cust.agg(F.sum('rev')).first()[0]):.1%} of gross revenue")

# --------------------------------------------------------------- pass 6: app orders one hour late (F-03)
# Every order line has a 'purchase' click seconds before it. Compare click and order
# time per channel, as exported and after the pipeline's fix (late = at least C.LATE_GAP_SECONDS).
click = ev.where("event_type = 'purchase'").groupBy("order_id").agg(F.min("event_ts").alias("click"))
# unix_timestamp turns a time into seconds, so the subtraction is the gap in seconds
gap = clean.join(click, "order_id").select(
    "channel", "click", "order_ts_exported", "order_ts",
    (F.unix_timestamp("order_ts_exported") - F.unix_timestamp("click") >= C.LATE_GAP_SECONDS).alias("late"),
    (F.unix_timestamp("order_ts") - F.unix_timestamp("click") >= C.LATE_GAP_SECONDS).alias("late_after_fix"))
g = gap.groupBy("channel").agg(
    F.count("*").alias("rows"), n(F.col("late")).alias("late"), n(F.col("late_after_fix")).alias("still"),
    F.min(F.when(F.col("late"), F.col("click"))).alias("first"),    # earliest and latest late order
    F.max(F.when(F.col("late"), F.col("click"))).alias("last")).collect()
put("order_lines_1h_late_by_channel", {r.channel: f"{r.late}/{r.rows}" for r in g})
put("late_period_first_last", f"{min(r.first for r in g if r.first)} .. {max(r.last for r in g if r.last)}")
put("still_late_after_the_fix", sum(r.still for r in g))           # must be 0: proves the fix
put("order_lines_on_near_empty_days_as_exported_vs_fixed",
    f"{clean.where(F.to_date('order_ts_exported').isin(empty)).count()} vs "
    f"{clean.where(F.to_date('order_ts').isin(empty)).count()}")

# --------------------------------------------------------------- pass 7: Finance's correction list (F-05)
# Label every row before anything is applied: unreadable, pasted twice, or pointing
# at no real order line - the same labels 04_apply_corrections.py uses for its MERGE.
put("corrections_rows", corr.count())
put("corrections_unreadable_rows", corr.where("_corrupt is not null").count())
put("corrections_exact_duplicates", R["corrections_rows"] - corr.dropDuplicates().count())
cd = corr.dropDuplicates(["order_id", "line_no", "correct_discount_ghs"])
# left join keeps every correction; 'found' stays null where no order line matched
m = cd.join(clean.select("order_id", "line_no", "promo_code", "channel", F.lit(True).alias("found")),
            ["order_id", "line_no"], "left").cache()
put("corrections_matching_no_order_line", [r.order_id for r in m.where("found is null").collect()])
hit = m.where("found")
put("corrections_matched_by_promo_channel", {f"{r.promo_code}/{r.channel}": r["count"]
                                             for r in hit.groupBy("promo_code", "channel").count().collect()})

# --------------------------------------------------------------- IMPACT on the promotion numbers
# Each problem is measured INSIDE the promotion windows, the only rows Nana's
# question is about. Every window starts and ends on the same day, so the join
# matches on the day first: a cheap lookup on 74 promotions instead of comparing
# every row with every promotion.
p = F.broadcast(promos.select(F.col("promo_code").alias("promo"), F.col("category").alias("p_cat"),
                              "starts_at", "ends_at", F.to_date("starts_at").alias("d")))


def in_window(df, ts):
    """Rows of df whose time `ts` falls inside a promotion window of their category.
    Joins on the day first (equality), then keeps rows between start and end, for the
    promotion's category or for store-wide ('ALL') promotions."""
    return (df.withColumn("d", F.to_date(ts)).join(p, "d")
            .where((F.col(ts) >= F.col("starts_at")) & (F.col(ts) < F.col("ends_at"))
                   & ((F.col("p_cat") == "ALL") | (F.col("p_cat") == F.col("category")))))


cat = F.broadcast(C.read_products(spark).select("product_id", "category"))
o = clean.join(cat, "product_id").cache()          # clean order lines with their category, reused below
rev = F.col("quantity") * F.col("unit_price_ghs") - F.col("discount_ghs")

# F-01: views Adwoa's 'page_view' filter sees vs all views, and promotions left at zero
w = in_window(ev, "event_ts").groupBy("promo").agg(
    n(F.col("event_type_raw") == "page_view").alias("seen"), n(F.col("event_type") == "view").alias("all"))
s = w.agg(F.sum("seen"), F.sum("all"), n(F.col("seen") == 0), F.count("*")).first()
put("impact_F01_window_views_seen_vs_all", f"{s[0]} vs {s[1]}")
put("impact_F01_promotions_showing_zero_views", f"{s[2]} of {s[3]}")


# F-02: Black Friday revenue reading every export (as Adwoa does) vs one copy per line
def bf(df):
    """Black Friday revenue per year for a set of order lines (run on raw and on clean)."""
    return {r.promo: float(r.v) for r in in_window(df, "order_ts")
            .where("promo like 'BLACKFRI%'").groupBy("promo").agg(F.sum(rev).alias("v")).collect()}


raw_bf, cln_bf = bf(orders.join(cat, "product_id")), bf(o)
put("impact_F02_black_friday_revenue_raw_vs_clean",
    {k: f"{raw_bf[k]:,.2f} vs {cln_bf.get(k, 0):,.2f}" for k in raw_bf})

# F-03: window lines moved into or out of a window by the late hour
key = ["order_id", "line_no", "promo"]
# left_anti keeps rows of the first set that are NOT in the second set
as_exported = in_window(o, "order_ts_exported").select(*key)
fixed = in_window(o, "order_ts").select(*key).cache()
put("impact_F03_lines_wrongly_inside_a_window", as_exported.join(fixed, key, "left_anti").count())
put("impact_F03_lines_wrongly_outside_a_window", fixed.join(as_exported, key, "left_anti").count())
put("impact_F03_window_lines_after_fix", fixed.count())

# F-05: each corrected promotion's revenue, as recorded vs after Finance's fix
fix = {r.promo_code: float(r.v) for r in hit.groupBy("promo_code").agg(F.sum("correct_discount_ghs").alias("v")).collect()}
rec = {r.promo_code: float(r.v) for r in o.where(F.col("promo_code").isin(list(fix)))
       .groupBy("promo_code").agg(F.sum(rev).alias("v")).collect()}
for k, v in fix.items():
    put(f"impact_F05_{k}_revenue_recorded_vs_corrected", f"{rec[k]:,.2f} vs {rec[k] - v:,.2f}")

# The reseller's share of promotion-window revenue
# when() without otherwise() is null for other customers, and sum() skips nulls
s = in_window(o, "order_ts").agg(F.sum(F.when(F.col("customer_id") == C.RESELLER, rev)),
                                 F.sum(rev)).first()
put("impact_bulk_buyer_share_of_window_revenue", f"{float(s[0] or 0) / float(s[1]):.1%}")

# --------------------------------------------------------------- save
# The same results as a table (to read) and as JSON (read by 02_build).
R["seconds"] = round(time.time() - t0, 1)
C.save_json(C.report_path("diagnosis", "diagnosis_counts.json"), R)
with open(C.report_path("diagnosis", "diagnosis_counts.md"), "w") as f:
    f.write("| check | value |\n|---|---|\n" + "".join(f"| {k} | {v} |\n" for k, v in R.items()))
print(f"done in {R['seconds']}s")
spark.stop()
