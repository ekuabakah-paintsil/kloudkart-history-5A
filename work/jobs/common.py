"""
common.py - everything the jobs share: source schemas, checks on new exports,
readers, cleaning rules, table writes and run evidence. One definition of each
rule, so the diagnosis, the pipeline and the reports can never disagree.
"""
import atexit
import datetime as dt
import glob
import json
import os
import re
import sys
import time
import urllib.request

import pandas as pd
import pyarrow.parquet as pq

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

DATA_ROOT = os.environ.get("DATA_ROOT", "/home/jovyan/data/history")   # raw exports (read-only)
WORK = os.environ.get("WORK_DIR_IN", "/home/jovyan/work")
BASE_REPORTS = f"{WORK}/reports"
NS = os.environ.get("KK_NAMESPACE", "lake.kk")                       # Iceberg catalog "lake" (spark-defaults.conf)
COPIES = int(os.environ.get("KK_COPIES", "1"))                       # 3 = read every file 3 times (triple-volume test)
# a triple-volume run writes its evidence to reports/x3/, so it never overwrites the real (x1) results
REPORTS = BASE_REPORTS if COPIES == 1 else f"{BASE_REPORTS}/x{COPIES}"


def report_path(group, name):
    """Path of one evidence file, grouped by topic: reports/<group>/<name>
    (reports/x3/<group>/<name> in a triple-volume run). Creates the folder if needed."""
    folder = f"{REPORTS}/{group}"
    os.makedirs(folder, exist_ok=True)
    return f"{folder}/{name}"


# Facts found by 01_diagnose.py (data_findings.md), used as rules here.
PLATFORM_ORDER_EXPORTS_FROM = "2025-08-02"     # first order export with customer ids written 'C0000123'
GATEWAY_FROM, GATEWAY_UNTIL = "2025-03-01", "2026-04-30"   # app orders stamped one hour late (F-03)
LATE_GAP_SECONDS = 3000                         # 50 min: an order this long after its purchase click was stamped an hour late
HISTORY_FROM, HISTORY_UNTIL = "2024-10-01", "2026-09-30"
DARK_DAYS = ["2025-07-12", "2025-07-13"]       # platform cut-over weekend: real outage, never filled in
RESELLER = "C0100001"                          # bulk buyer: kept, but results are also shown without it
REVENUE_STATUSES = ["delivered", "pending"]    # cancelled and returned lines earn nothing
ORDER_STATUSES = REVENUE_STATUSES + ["cancelled", "returned"]   # every status the history uses
# value check on new order exports: a unit change such as cedis -> pesewas moves prices 100x
PRICE_BAND = (0.2, 5.0)                        # an export's median price must be within 1/5 to 5x of the typical one
MAX_BAD_DISCOUNT_SHARE = 0.001                 # at most 0.1% of lines may have a discount above the line value
EVENT_WORDS = {"page_view": "view", "view": "view", "cart_add": "cart_add", "add_to_cart": "cart_add",
               "search": "search", "wishlist": "wishlist", "purchase": "purchase"}   # F-01: two vocabularies

# ------------------------------------------------------------------ explicit source schemas
# Every source is read with a declared schema: no inference, no schema merging.
_EV = ("event_id string, session_id string, customer_id bigint, product_id int, event_type string, "
       "event_ts {ts}, {price}, device string, city string, referrer string, order_id string")
LEGACY_EVENTS = _EV.format(ts="timestamp_ntz", price="price_ghs double")              # old storefront
PLATFORM_EVENTS = _EV.format(ts="timestamp", price="price_pesewas bigint") + ", app_version string"  # UTC, pesewas
_OD = ("order_id string, line_no int, customer_id {cust}, product_id int, quantity int, "
       "unit_price_ghs decimal(12,2), discount_ghs decimal(12,2), promo_code string, "
       "order_ts timestamp_ntz, channel string, city string, status string, exported_at timestamp_ntz")
LEGACY_ORDERS, PLATFORM_ORDERS = _OD.format(cust="bigint"), _OD.format(cust="string")
PRODUCTS = ("product_id int, product_name string, category string, subcategory string, brand string, "
            "list_price_ghs decimal(12,2), launched_on date")
PROMOTIONS = ("promo_code string, promo_name string, category string, hero_product_id int, "
              "discount_pct int, starts_at_local string, ends_at_local string")
CORRECTIONS = ("order_id string, line_no int, correct_discount_ghs decimal(12,2), reason string, "
               "raised_on date, _corrupt string")


# ------------------------------------------------------------------ checks on every new export
class ExportChanged(RuntimeError):
    """Raised before anything is written when an export does not look like the history."""


# Spark DDL type -> the type name pyarrow prints for the same column in a Parquet footer
_ARROW = {"string": "string", "bigint": "int64", "int": "int32", "double": "double",
          "decimal(12,2)": "decimal128(12, 2)", "timestamp_ntz": "timestamp[us]",
          "timestamp": "timestamp[us, tz=UTC]"}


def save_json(path, obj):
    """Write a JSON report atomically: to a temporary file first, then renamed over the old one,
    so a run stopped part-way never leaves a half-written report behind."""
    with open(path + ".tmp", "w") as f:
        json.dump(obj, f, indent=1, default=str)
        f.write("\n")   # end with a newline, like every other text file
    os.replace(path + ".tmp", path)


def load_json(path, default=None):
    """Read a JSON file, or return `default` if it does not exist yet."""
    if not os.path.exists(path):
        return default
    with open(path) as f:
        return json.load(f)


def _expected(ddl):
    """Column -> Parquet type, derived from the same DDL Spark reads with (one source of truth)."""
    # 'event_id string, product_id int' -> {'event_id': 'string', 'product_id': 'int32'}
    return dict((c.split()[0], _ARROW[c.split()[1]]) for c in ddl.split(", "))


# Which schema a raw file must match, decided by the folder it sits in.
def _layout(path):
    # old storefront: monthly folders
    if "/clickstream/year=" in path:
        return LEGACY_EVENTS
    # new platform: daily folders, named by arrival date
    if "/clickstream/ingest_date=" in path:
        return PLATFORM_EVENTS
    # order exports changed layout on PLATFORM_ORDER_EXPORTS_FROM (customer id became text)
    if "/orders/export_date=" in path:
        return PLATFORM_ORDERS if path.split("export_date=")[1][:10] >= PLATFORM_ORDER_EXPORTS_FROM else LEGACY_ORDERS
    return None


def check_exports():
    """Compare every raw file's column names and types with its expected layout, using
    only the Parquet footer (no data is read). A renamed or retyped column would
    otherwise read as nulls without any error. New clickstream files also have their
    event words checked (one column read). Returns raw row counts per source,
    also taken from the footers, for the reconciliation. Files already checked are
    remembered by size and modification time, so later runs only open new files."""
    # cache: file -> its size/time signature and row count, so unchanged files are not opened again
    cache_path = report_path("data_quality", "export_check_cache.json")
    cache = load_json(cache_path, {})
    rows, problems = {"legacy_events": 0, "platform_events": 0, "orders": 0}, []
    # schema report: per declared layout, how many files and rows passed the check (built from what
    # this loop already knows, so it costs no extra reading)
    layouts = {LEGACY_EVENTS: "legacy_events", PLATFORM_EVENTS: "platform_events",
               LEGACY_ORDERS: "legacy_orders", PLATFORM_ORDERS: "platform_orders"}
    report = {name: {"declared_columns": _expected(ddl), "files": 0, "rows": 0, "first_folder": None,
                     "last_folder": None} for ddl, name in layouts.items()}
    # every file under the two raw folders, sub-folders included
    for p in sorted(glob.glob(f"{DATA_ROOT}/clickstream/**/*", recursive=True)
                    + glob.glob(f"{DATA_ROOT}/orders/**/*", recursive=True)):
        if os.path.isdir(p):
            continue
        # sig changes whenever a file is replaced or edited
        ddl, sig = _layout(p), f"{os.path.getsize(p)}:{int(os.path.getmtime(p))}"
        # anything that is not a Parquet file in a known place is reported, never ignored
        if ddl is None or not p.endswith(".parquet"):
            problems.append(f"{p}: not a Parquet file in a known folder layout")
            continue
        # only new or changed files have their footer opened
        if sig != cache.get(p, {}).get("sig"):
            # the footer: column names, types and row count, without reading any data
            meta = pq.read_metadata(p)
            found = {f.name: str(f.type) for f in meta.schema.to_arrow_schema()}
            want = _expected(ddl)
            # any missing, extra, renamed or retyped column -> list exactly which ones
            if found != want:
                diff = [f"{c}: expected {want.get(c, 'no such column')}, found {found.get(c, 'missing')}"
                        for c in sorted(set(want) | set(found)) if want.get(c) != found.get(c)]
                problems.append(f"{os.path.relpath(p, DATA_ROOT)}: " + "; ".join(diff))
                continue
            # same name and type can still change meaning: a new event word (say 'basket_add' for
            # 'cart_add') would be left out as unknown and silently lower cart adds. Read only that
            # one column of a NEW clickstream file and stop on any word the pipeline does not know.
            if "/clickstream/" in p:
                words = set(pq.read_table(p, columns=["event_type"]).column(0).unique().to_pylist())
                unknown = sorted(str(w) for w in words - set(EVENT_WORDS))
                if unknown:
                    problems.append(f"{os.path.relpath(p, DATA_ROOT)}: event_type has words the pipeline "
                                    f"does not know: {unknown} (known: {sorted(EVENT_WORDS)})")
                    continue
            cache[p] = {"sig": sig, "rows": meta.num_rows}
        # add this file's rows to its source's raw total (for the reconciliation)
        key = "orders" if "/orders/" in p else ("legacy_events" if "year=" in p else "platform_events")
        rows[key] += cache[p]["rows"]
        # ...and to its layout's line in the schema report
        entry, folder = report[layouts[ddl]], os.path.relpath(os.path.dirname(p), DATA_ROOT)
        entry["files"] += 1
        entry["rows"] += cache[p]["rows"]
        entry["first_folder"] = min(filter(None, [entry["first_folder"], folder]))
        entry["last_folder"] = max(filter(None, [entry["last_folder"], folder]))
    # one error that lists every problem file, raised before anything is written
    if problems:
        raise ExportChanged("STOPPED before writing anything: these exports do not match the history.\n  "
                            + "\n  ".join(problems) + "\nDecide what the change means, map it in common.py, "
                            "record the decision in an ADR, then re-run.")
    # only a clean check is saved to the cache
    save_json(cache_path, cache)
    # every file of every layout matched its declared schema (otherwise the run stopped above)
    save_json(report_path("data_quality", "schema_report.json"),
              {"checked_at": time.strftime("%Y-%m-%d %H:%M:%S"),
               "changes_every_run": ["checked_at"],      # everything else is the same on every clean run
               "data_root": DATA_ROOT,
               "files_checked": sum(e["files"] for e in report.values()),
               "all_match_declared_schema": True, "layouts": report})
    # x COPIES so the triple-volume test reconciles too
    return {k: v * COPIES for k, v in rows.items()}


def check_order_values(orders):
    """A column can keep its name and type but change meaning (cedis -> pesewas). Each
    export's typical price and its share of impossible discounts are compared with
    the rest of the history; anything unusual stops the job. One small pass over orders."""
    # one row per export date: its median price, share of impossible discounts, share of unknown statuses
    s = orders.groupBy("export_date").agg(
        F.percentile_approx("unit_price_ghs", 0.5).alias("price"),
        # coalesce(..., True): a missing discount or status counts as wrong, the same null policy as order_problem()
        F.avg(F.coalesce(F.col("discount_ghs") > F.col("quantity") * F.col("unit_price_ghs"), F.lit(True))
              .cast("double")).alias("bad_disc"),
        F.avg(F.coalesce(~F.col("status").isin(ORDER_STATUSES), F.lit(True)).cast("double")).alias("bad_status"),
    ).collect()
    # the median export's median price = what 'normal' looks like
    typical = sorted(float(r.price) for r in s)[len(s) // 2]
    # an export is odd if its median price is outside PRICE_BAND of normal, or it has
    # impossible discounts or unknown statuses
    odd = [f"export {r.export_date}: median price {r.price} (typical {typical:.2f}), "
           f"{r.bad_disc:.1%} discounts above the line, {r.bad_status:.1%} unknown statuses"
           for r in s if not PRICE_BAND[0] * typical <= float(r.price) <= PRICE_BAND[1] * typical
           or r.bad_disc > MAX_BAD_DISCOUNT_SHARE or r.bad_status > 0]
    if odd:
        raise ExportChanged("STOPPED before writing anything: values in an order export changed meaning.\n  "
                            + "\n  ".join(odd))


# ------------------------------------------------------------------ session and readers
def spark_session(name):
    """Tuning comes from spark-submit --conf (tools/profiles), so each before/after is one flag."""
    spark = (SparkSession.builder.appName(name)
             .config("spark.sql.session.timeZone", "UTC")   # Accra is UTC+0 all year: local time = UTC
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")                  # cache spills are expected; keep the log readable
    # when several jobs share one session (tools/run_steps.py), each job's UI evidence must only
    # count its own stages: remember the newest stage that existed when this job started
    # (read from Spark's own status tracker, inside the JVM: no web request at start-up)
    global _UI_FLOOR
    st = spark.sparkContext.statusTracker()
    _UI_FLOOR = max([sid for j in st.getJobIdsForGroup(None) if st.getJobInfo(j)
                     for sid in st.getJobInfo(j).stageIds] or [-1])
    return spark


_UI_FLOOR = -1


def add_months(ym, k):
    # '2025-11' + 2 -> '2026-01' (counts months from year 0, then splits back into year and month)
    y, m = divmod(int(ym[:4]) * 12 + int(ym[5:7]) - 1 + k, 12)
    return f"{y:04d}-{m + 1:02d}"


def _paths(pattern, lo=None, hi=None, key=None):
    """Folders matching `pattern`, optionally limited to folder dates in [lo, hi)."""
    # key(p) turns a folder path into its date, so folders can be compared with lo/hi
    out = sorted(glob.glob(f"{DATA_ROOT}/{pattern}"))
    return [p for p in out if lo is None or lo <= key(p) < hi]


def _read(spark, ddl, paths):
    # explicit schema: only these columns are read; _metadata.file_path records which file each row came from
    df = spark.read.schema(ddl).parquet(*paths).withColumn("_file", F.col("_metadata.file_path"))
    if COPIES == 1:
        return df

    # Triple-volume test: the same files read again, with ids made unique per copy.
    def copy(k):
        """Copy k of the rows, with event and order ids suffixed '~k' so they stay unique."""
        return df.select(*[F.concat(c, F.lit(f"~{k}")).alias(c) if c in ("event_id", "order_id")
                           else c for c in df.columns])

    out = df
    for k in range(1, COPIES):
        out = out.unionByName(copy(k))
    return out


def read_events(spark, month=None):
    """Both storefronts. Folders are named by ARRIVAL date, and events arrive up to 7 days
    late (F-07), so one month's events may sit in the next month's old-storefront folder
    or in new-platform folders up to 10 days after the month ends."""
    lo = hi = None
    # month mode: only the folders that can hold this month's events
    if month:
        # platform folders from the month's 1st up to (not including) the 11th of the next month
        lo, hi = f"{month}-01", f"{add_months(month, 1)}-11"
    # legacy folders for this month and the next (hi = month + 2, not included)
    leg = _paths("clickstream/year=*/month=*", lo and lo[:7], hi and add_months(month, 2),
                 key=lambda p: f"{p.split('year=')[1][:4]}-{p.split('month=')[1][:2]}")
    plat = _paths("clickstream/ingest_date=*", lo, hi, key=lambda p: p.split("ingest_date=")[1])
    # one DataFrame per storefront; unify_events puts them into one shape
    parts = []
    if leg:
        parts.append(_read(spark, LEGACY_EVENTS, leg).withColumn("source_era", F.lit("legacy")))
    if plat:
        parts.append(_read(spark, PLATFORM_EVENTS, plat).withColumn("source_era", F.lit("platform")))
    return parts


def read_orders(spark, month=None):
    """Every order export, both layouts, customer ids written one way ('C0000123').
    A month's lines are exported on the 2nd of the next month, and November 2025 was
    exported again in January (F-02), so a month can sit in exports up to 2 months later."""
    lo = hi = None
    # month mode: exports dated from the 1st of next month up to (not including) month + 3
    if month:
        lo, hi = f"{add_months(month, 1)}-01", f"{add_months(month, 3)}-01"
    paths = _paths("orders/export_date=*", lo, hi, key=lambda p: p.split("export_date=")[1])
    # old exports write customer ids as numbers; new ones as 'C0000123'
    old = [p for p in paths if p.split("export_date=")[1] < PLATFORM_ORDER_EXPORTS_FROM]
    new = [p for p in paths if p not in old]
    parts = [_read(spark, PLATFORM_ORDERS, new)] if new else []
    if old:
        # old ids -> the new format: 120818 -> 'C0120818'
        parts.append(_read(spark, LEGACY_ORDERS, old).withColumn("customer_id", _customer_code(F.col("customer_id"))))
    df = parts[0] if len(parts) == 1 else parts[0].unionByName(parts[1])
    # the export date, taken from the folder name (needed for 'latest export wins' and the value check)
    return df.withColumn("export_date", F.to_date(F.regexp_extract("_file", r"export_date=([0-9-]+)", 1)))


def read_products(spark):
    return spark.read.schema(PRODUCTS).parquet(f"{DATA_ROOT}/reference/products.parquet")


def read_promotions(spark):
    # FAILFAST: a broken promotions file stops the job instead of losing a promotion
    return (spark.read.schema(PROMOTIONS).option("header", True).option("mode", "FAILFAST")
            .csv(f"{DATA_ROOT}/reference/promotions.csv")
            .select("promo_code", "promo_name", "category", "hero_product_id", "discount_pct",
                    F.to_timestamp_ntz("starts_at_local").alias("starts_at"),
                    F.to_timestamp_ntz("ends_at_local").alias("ends_at")))


def read_corrections(spark):
    """PERMISSIVE keeps a malformed row in _corrupt instead of dropping it silently."""
    return (spark.read.schema(CORRECTIONS).option("header", True).option("mode", "PERMISSIVE")
            .option("columnNameOfCorruptRecord", "_corrupt")
            .csv(f"{DATA_ROOT}/corrections/finance_corrections.csv").cache())   # cache: required to query _corrupt


# ------------------------------------------------------------------ cleaning rules (built-in functions only)
def _customer_code(col):
    """A numeric id in the new format: 120818 -> 'C0120818'; null stays null.
    %07d pads to 7 digits but never cuts a longer id (lpad would cut it to 7 characters)."""
    return F.when(col.isNotNull(), F.format_string("C%07d", col))


def _customer(col):
    """Old storefront: null = anonymous; new platform: 0 = anonymous. Both become null."""
    # 120818 -> 'C0120818'; null or 0 -> null (not logged in)
    return F.when(col.isNull() | (col == 0), None).otherwise(_customer_code(col))


def unify_events(parts, extra=()):
    """One shape for both storefronts: one vocabulary (F-01), one clock (UTC, = Accra time),
    prices in cedis (F-09: the platform writes pesewas), one customer id format (F-10).
    The original word is kept in event_type_raw; an unknown word becomes event_type null."""
    # a lookup map from EVENT_WORDS: old and new words -> one word; a word not in the map -> null
    words = F.create_map(*[F.lit(x) for kv in EVENT_WORDS.items() for x in kv])
    out = []
    for df in parts:
        # the platform file is recognised by its price column
        platform = "price_pesewas" in df.columns
        out.append(df.select(
            "event_id", "session_id", _customer(F.col("customer_id")).alias("customer_id"), "product_id",
            words[F.col("event_type")].alias("event_type"), F.col("event_type").alias("event_type_raw"),
            # platform times are UTC with a zone, legacy times have none; both become plain timestamps
            F.col("event_ts").cast("timestamp_ntz").alias("event_ts"),
            # pesewas / 100 = cedis
            ((F.col("price_pesewas") / 100) if platform else F.col("price_ghs")).cast("decimal(12,2)").alias("price_ghs"),
            "device", "city", "referrer", "order_id",
            # only the platform has an app version; legacy rows get null so the two shapes match
            (F.col("app_version") if platform else F.lit(None).cast("string")).alias("app_version"),
            "source_era", "_file", *extra))
    return out[0] if len(out) == 1 else out[0].unionByName(out[1])


def clean_orders(orders):
    """One row per order line: the LATEST export wins, because it carries the final status
    (F-02). App orders stamped an hour late are moved back (F-03); the time as exported
    is kept beside it. The test uses the corrected time, so an order at 23:30 on the last
    day (stamped 00:30 the next day) is still caught."""
    # all copies of one order line, across exports
    key = Window.partitionBy("order_id", "line_no")
    # the gateway hour: app orders whose CORRECTED date is in the gateway period
    # (coalesce: a line with no channel is not an app order, so it is never shifted and the flag is never null)
    shifted = F.coalesce((F.col("channel") == "app") & F.to_date(F.col("order_ts") - F.expr("INTERVAL 1 HOUR"))
                         .between(F.lit(GATEWAY_FROM), F.lit(GATEWAY_UNTIL)), F.lit(False))
    # rank 1 = the copy from the newest export. Ties on exported_at are broken by the export folder's
    # date and then the file name, so the same copy wins in a full rebuild and a one-month reprocess
    newest_first = key.orderBy(F.col("exported_at").desc(), F.col("export_date").desc(), F.col("_file").desc())
    return (orders.withColumn("_rank", F.row_number().over(newest_first))
            # how many exports contained this line (2 = November's re-export)
            .withColumn("export_copies", F.count("*").over(key))
            .where("_rank = 1").drop("_rank")
            .withColumn("ts_corrected", shifted)
            # keep the time as exported beside the corrected one
            .withColumn("order_ts_exported", F.col("order_ts"))
            .withColumn("order_ts", F.when(shifted, F.col("order_ts") - F.expr("INTERVAL 1 HOUR"))
                        .otherwise(F.col("order_ts"))))


# ------------------------------------------------------------------ row validation and quarantine
# Every curated row must pass these rules (data_contract.md). A row that fails is NOT written to the
# curated table: it goes to lake.kk.quarantine with the first rule it broke, its key, its time, its
# source file and the whole row as JSON, so anyone can see exactly which rows were left out and why.
# Duplicates and superseded export copies are not quarantined: they are copies of rows that ARE in
# the table (and still in the raw exports), so the reconciliation counts them instead (ADR-004).
QUARANTINE_DDL = ("(run_at string, scope string, source string, reason string, record_key string, "
                  "record_time timestamp_ntz, source_file string, record string) USING iceberg")


def _in_history(col):
    """True when the timestamp is inside the brief's history (HISTORY_FROM to HISTORY_UNTIL, whole days)."""
    return (F.col(col) >= F.lit(f"{HISTORY_FROM} 00:00:00").cast("timestamp_ntz")) & \
        (F.col(col) < F.lit(f"{add_day(HISTORY_UNTIL)} 00:00:00").cast("timestamp_ntz"))


def add_day(day):
    """'2026-09-30' -> '2026-10-01'."""
    return (dt.date.fromisoformat(day) + dt.timedelta(days=1)).isoformat()


def event_problem():
    """The first rule an event breaks, or null if it passes them all."""
    return (F.when(F.col("event_id").isNull(), "missing event_id")
            .when(F.col("event_type").isNull(), "unknown event word")
            .when(F.col("event_ts").isNull() | ~_in_history("event_ts"), "time outside the history"))


def order_problem():
    """The first rule an order line breaks, or null if it passes them all."""
    line_value = F.col("quantity") * F.col("unit_price_ghs")
    return (F.when(F.col("order_id").isNull() | F.col("line_no").isNull(), "missing order key")
            .when(~F.col("status").isin(ORDER_STATUSES) | F.col("status").isNull(), "unknown status")
            # coalesce(..., False): a missing value fails the rule instead of slipping through as null
            .when(~F.coalesce(F.col("quantity") > 0, F.lit(False)), "quantity not positive or missing")
            .when(~F.coalesce(F.col("unit_price_ghs") >= 0, F.lit(False)), "price negative or missing")
            .when(~F.coalesce(F.col("discount_ghs").between(0, line_value), F.lit(False)),
                  "discount outside 0 to the line value")
            .when(F.col("order_ts").isNull() | ~_in_history("order_ts"), "time outside the history"))


def quarantine(spark, bad, source, scope, keys, time_col):
    """Append the failed rows of `bad` (which has a _problem column, and _file) to lake.kk.quarantine,
    save them as reports/data_quality/quarantine_<source>_<scope>.csv, and return how many there were."""
    record = F.to_json(F.struct(*[c for c in bad.columns if c not in ("_problem", "_file")]))
    rows = bad.select(F.lit(time.strftime("%Y-%m-%d %H:%M:%S")).alias("run_at"), F.lit(scope).alias("scope"),
                      F.lit(source).alias("source"), F.col("_problem").alias("reason"),
                      F.concat_ws("|", *[F.col(k).cast("string") for k in keys]).alias("record_key"),
                      F.col(time_col).cast("timestamp_ntz").alias("record_time"),
                      F.col("_file").alias("source_file"), record.alias("record"))
    # collected once (only rows that broke a rule, so few), then written twice from that one copy:
    # to the table, and as a CSV next to the other reports, readable without Spark and in the repo
    # (the lake itself lives in a Docker volume)
    collected = rows.collect()
    append(spark, spark.createDataFrame(collected, rows.schema), "quarantine", QUARANTINE_DDL)
    pd.DataFrame([r.asDict() for r in collected], columns=rows.columns) \
        .to_csv(report_path("data_quality", f"quarantine_{source}_{scope}.csv"), index=False)
    return len(collected)


def in_month(col, month):
    """Rows whose time falls inside the calendar month 'YYYY-MM'."""
    # from the 1st of the month (included) to the 1st of the next month (not included)
    return (F.col(col) >= F.lit(f"{month}-01").cast("timestamp_ntz")) & \
           (F.col(col) < F.lit(f"{add_months(month, 1)}-01").cast("timestamp_ntz"))


# ------------------------------------------------------------------ Iceberg tables
def t(name):
    return f"{NS}.{name}"


def table(spark, name):
    return spark.table(t(name))


def write(spark, df, name, ddl, ts=None, month=None, tblprops=None):
    """Create the table once from explicit DDL, then only OVERWRITE rows: all of them for a
    full rebuild, or one month's for a reprocess. The table is never dropped, so its
    history, its later schema changes and its partition layout survive. Each overwrite
    is one atomic commit: readers see the old table or the new one, never half."""
    # the first run creates the namespace and the table from the explicit DDL; later runs skip this
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {NS}")
    spark.sql(f"CREATE TABLE IF NOT EXISTS {t(name)} {ddl}")
    if tblprops:      # write settings that must also reach tables created before they existed
        spark.sql(f"ALTER TABLE {t(name)} SET TBLPROPERTIES ("
                  + ", ".join(f"'{k}'='{v}'" for k, v in tblprops.items()) + ")")
    cols = spark.table(t(name)).schema
    # a column added later (correction_reason) is filled with null instead of failing the write
    df = df.select([F.col(f.name) if f.name in df.columns else F.lit(None).cast(f.dataType).alias(f.name)
                    for f in cols])
    # overwrite(filter) replaces only rows matching the filter, in one atomic commit:
    w = df.writeTo(t(name))
    # one month for a reprocess, every row (lit(True)) for a full rebuild
    w.overwrite(in_month(ts, month)) if month else w.overwrite(F.lit(True))


def replace(spark, df, name):
    """Small derived tables (one row per promotion) are rebuilt whole; Iceberg keeps the history."""
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {NS}")
    # createOrReplace keeps the table's history as a new version, unlike DROP + CREATE
    df.writeTo(t(name)).using("iceberg").createOrReplace()


def append(spark, df, name, ddl):
    """Add rows to a log-style table (the reconciliation history)."""
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {NS}")
    spark.sql(f"CREATE TABLE IF NOT EXISTS {t(name)} {ddl}")
    # append adds rows and never touches existing ones
    df.writeTo(t(name)).append()


def snapshot_id(spark, name):
    # the newest version of the table (used to tag Finance's before and after)
    return spark.sql(f"SELECT snapshot_id FROM {t(name)}.snapshots ORDER BY committed_at DESC LIMIT 1").first()[0]


# ------------------------------------------------------------------ run evidence
def log_run(job, step, seconds, **detail):
    """Append one line to reports/runs.jsonl. A plain file survives a killed Spark session."""
    # one JSON line per timed step: when, which job and step, seconds, data, tuning profile, copies
    os.makedirs(REPORTS, exist_ok=True)
    rec = dict(at=time.strftime("%Y-%m-%d %H:%M:%S"), job=job, step=step, seconds=round(seconds, 1),
               data_root=DATA_ROOT, profile=os.environ.get("KK_PROFILE", "p0_defaults"), copies=COPIES, **detail)
    with open(f"{REPORTS}/runs.jsonl", "a") as f:
        f.write(json.dumps(rec, default=str) + "\n")
    # the same line printed, so the terminal shows progress
    print(f"{job}.{step}: {rec['seconds']} s {detail or ''}", flush=True)


class Timer:
    """with Timer('02_build', 'events'): ...  ->  one timed line in runs.jsonl, even on failure."""

    def __init__(self, job, step, **detail):
        self.job, self.step, self.detail = job, step, detail

    def __enter__(self):
        self.t0 = time.time()

    # runs at the end of the 'with' block, even if it failed, so a failure is timed too
    def __exit__(self, kind, *_):
        log_run(self.job, self.step, time.time() - self.t0, status="ok" if kind is None else f"failed: {kind.__name__}",
                **self.detail)


def time_whole_job(job, step="all", **detail):
    """For a script with no single block to wrap in a Timer: times everything from this call
    to the end of the script and writes one line to runs.jsonl, marked failed if it crashed."""
    t0, failure = time.time(), []
    previous_hook = sys.excepthook

    def remember_failure(kind, value, tb):
        failure.append(kind.__name__)
        previous_hook(kind, value, tb)

    def write_line():
        log_run(job, step, time.time() - t0, status=f"failed: {failure[0]}" if failure else "ok", **detail)

    sys.excepthook = remember_failure          # an uncaught error is seen here first...
    atexit.register(write_line)                # ...and the line is written when the script ends


# Ask the running Spark UI's REST API for one of its pages, as JSON.
def _ui(spark, path):
    base = spark.sparkContext.uiWebUrl.rstrip("/")
    return json.load(urllib.request.urlopen(f"{base}/api/v1/applications/{spark.sparkContext.applicationId}/{path}",
                                            timeout=30))   # seconds; the UI answers at once while Spark runs


def ui_evidence(spark, label):
    """Save the Spark UI's own numbers for this job: per stage input, shuffle, spill, and
    median vs slowest task (skew). Claims about speed point at these, not at opinion."""
    stages = []
    # every finished stage of this job
    for s in _ui(spark, "stages"):
        if s.get("status") != "COMPLETE" or s["stageId"] <= _UI_FLOOR:   # finished, and this job's own
            continue
        # task time at the median (0.5) and the slowest task (1.0): a big gap means skew
        q = _ui(spark, f"stages/{s['stageId']}/{s['attemptId']}/taskSummary?quantiles=0.5,1.0")
        # the stage's work: tasks, run time, bytes read, shuffled and spilled
        stages.append({k: s.get(k) for k in ("stageId", "name", "numTasks", "executorRunTime", "inputBytes",
                                             "shuffleReadBytes", "shuffleWriteBytes", "memoryBytesSpilled",
                                             "diskBytesSpilled")} | {"task_ms_median_max": q["executorRunTime"]})
    save_json(report_path("spark_ui", f"ui_{label}.json"), stages)


def _number(text):
    """'1,234' -> 1234; '57.6 MiB' -> bytes; a task summary 'total (min, med, max)\n57.6 MiB (...)' -> its total."""
    m = re.search(r"([\d][\d,]*\.?\d*)\s*(B|KiB|MiB|GiB|TiB)?\b", text.split("\n")[-1] if "\n" in text else text)
    if not m:
        return None
    unit = {"B": 1, "KiB": 2**10, "MiB": 2**20, "GiB": 2**30, "TiB": 2**40}.get(m.group(2) or "", 1)
    return round(float(m.group(1).replace(",", "")) * unit)


def _scan_metrics(spark):
    """The newest SQL query's scan metrics, as the Spark UI's SQL tab shows them: files and bytes
    the scan actually read after partition and file skipping (Iceberg: result / skipped data files,
    total data file size; plain Parquet: number and size of files read)."""
    # length: far more than any run here has, so every query of this session is listed
    ids = [q["id"] for q in _ui(spark, "sql?details=false&offset=0&length=100000")]
    if not ids:
        return {}
    q = _ui(spark, f"sql/{max(ids)}?details=true&planDescription=false")
    out = {}
    for node in q.get("nodes", []):
        if "Scan" in node.get("nodeName", ""):
            for m in node.get("metrics", []):
                v = _number(str(m.get("value", "")))
                if v is not None:
                    out[m["name"]] = out.get(m["name"], 0) + v
    return out


def measure(spark, label, build, runs=3):
    """Time a query `runs` times (first = cold, rest = warm) and record what its scan read.
    build() makes a NEW DataFrame each time: re-running the same DataFrame object would reuse
    its earlier shuffle output and time almost nothing (seen in the first layout run: 0.05 s)."""
    times, scan = [], {}
    for _ in range(runs):
        df = build()
        t0 = time.time()
        df.collect()                                               # only actions are timed: the rest is lazy
        times.append(round(time.time() - t0, 2))
        time.sleep(1)                                              # let the UI record the query
        scan = _scan_metrics(spark)

    def pick(*keys):
        """The first scan metric whose name contains any of `keys` (Iceberg and Parquet name them differently)."""
        return next((v for k, v in scan.items() if any(x in k.lower() for x in keys)), None)

    # run 1 is cold; the median of the rest is the warm figure
    warm = sorted(times[1:]) or times
    return {"label": label, "first_s": times[0], "warm_median_s": warm[len(warm) // 2],
            "files_read": pick("scanned data files", "result data files", "number of files read"),
            "files_skipped": pick("skipped data files"),
            "bytes_read": pick("total data file size", "size of files read"),
            "scan_metrics": scan}
