"""
10_analyst_logic_on_spark.py - Adwoa's report, line for line, on Spark.

Run:  spark-submit /home/jovyan/work/jobs/10_analyst_logic_on_spark.py

A fair comparison needs the SAME logic on both engines, so this copies her script,
mistakes included: only 'page_view' and 'cart_add' are counted, every export is read
(November twice), order times are used as exported, and only 'cancelled' lines are
dropped. On a small copy her script runs and the two CSVs must match exactly; on the
full history her script is killed and this one finishes. Its output is also "what her
report would have told Nana", which the memo compares with the corrected numbers.
"""
from pyspark.sql import functions as F

import common as C

spark = C.spark_session("05A-10-analyst-logic")
with C.Timer("10_analyst_spark", "report"):
    # products: small, so broadcast (copied to every task) instead of shuffled
    cat = F.broadcast(C.read_products(spark).select("product_id", "category"))
    # both storefronts, only the 3 columns her script uses; her script does NOT map the new words
    ev = [df.select("product_id", "event_type", F.col("event_ts").cast("timestamp_ntz").alias("ts"))
          for df in C.read_events(spark)]
    # one event table with a category, as her script builds it
    ev = ev[0].unionByName(ev[1]).join(cat, "product_id", "left")
    # every order export, November's re-export included, times as exported, revenue = qty x price - discount
    od = (C.read_orders(spark).withColumn("revenue", F.col("quantity") * F.col("unit_price_ghs") - F.col("discount_ghs"))
          .withColumnRenamed("order_ts", "ts").join(cat, "product_id", "left"))
    promos = C.read_promotions(spark)
    # every window starts and ends on the same day: join on the day first, then on the hours
    p = F.broadcast(promos.select(F.col("promo_code").alias("promo"), F.col("category").alias("p_cat"),
                                  "starts_at", "ends_at", F.to_date("starts_at").alias("d")))

    def inside(df):
        """The rows that fall inside a promotion window, in its category or store-wide."""
        return (df.withColumn("d", F.to_date("ts")).join(p, "d")
                .where((F.col("ts") >= F.col("starts_at")) & (F.col("ts") < F.col("ends_at"))
                       & ((F.col("p_cat") == "ALL") | (F.col("category") == F.col("p_cat")))))

    def word(w):
        """How many events carry exactly the word w."""
        return F.sum((F.col("event_type") == w).cast("long"))

    # her counts: only the OLD words 'page_view' and 'cart_add' (this is why views drop to zero after July 2025)
    e = inside(ev).groupBy("promo").agg(word("page_view").alias("views"), word("cart_add").alias("cart_adds"),
                                        word("purchase").alias("purchases"))
    # her revenue: drops 'cancelled' lines only ('returned' lines still count)
    o = inside(od.where("status != 'cancelled'")).groupBy("promo").agg(
        F.countDistinct("order_id").alias("orders"), F.round(F.sum("revenue"), 2).alias("revenue_ghs"))
    # one row per promotion, 0 where nothing fell inside the window, as her CSV has
    rep = (promos.select(F.col("promo_code").alias("promo"), "category", "starts_at")
           .join(e, "promo", "left").join(o, "promo", "left").na.fill(0)
           # her conversion figure: purchases per view (try_divide: no views gives null, not an error)
           .withColumn("view_to_buy", F.round(F.try_divide("purchases", "views"), 4))
           .withColumnRenamed("promo", "promo_code").orderBy("starts_at"))
    # 74 rows: saved as CSV so it can be compared cell by cell with her script's output
    pdf = rep.toPandas()
    pdf.to_csv(C.report_path("single_machine", "analyst_logic_spark.csv"), index=False)
    print(f"promotions showing zero views under her logic: {(pdf.views == 0).sum()} of {len(pdf)}")
# Spark UI stage metrics -> reports/spark_ui/ui_10_analyst_spark.json
C.ui_evidence(spark, "10_analyst_spark")
spark.stop()
