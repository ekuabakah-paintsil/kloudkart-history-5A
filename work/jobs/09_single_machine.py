"""
09_single_machine.py - the single-machine alternative, actually run on the 2 GB "laptop".

Run (PowerShell, from the lab folder):
  docker compose --profile baseline run --rm pandas /home/jovyan/work/jobs/09_single_machine.py
  ... add --copies 3 for triple today's volume

Adwoa's script dies because it loads two years into memory, then filters it 74 times.
The question for Nana is whether a better single-machine job would do, so this is that
job, written to keep memory tied to ONE DAY of data instead of the whole history:
  pass 1  read each raw folder (4 columns only), apply the same cleaning rules, and write
          the rows back out split by event day (late events land in the right day);
  pass 2  for each day: remove re-sent duplicates, count by hour and category;
  orders  one month at a time, with the exports that can hold it, same rules.
It writes each promotion's in-window numbers, which tools/compare_engines.py checks
against Spark's promo_results. The run prints its own peak memory.
The rules are repeated here in pandas because this container has no Spark.
"""
import argparse
import glob
import json
import os
import resource
import shutil
import time

import pandas as pd
import pyarrow.parquet as pq

# the same values as common.py (HISTORY_FROM/UNTIL, GATEWAY_FROM/UNTIL); repeated here because this
# container has no Spark, so it cannot import common.py
HISTORY_MONTHS = ("2024-10", "2026-09")             # first and last month of the history
GATEWAY_FROM, GATEWAY_UNTIL = "2025-03-01", "2026-04-30"   # app orders stamped one hour late (F-03)

# --data: the raw history; --out: where results go; --tmp: scratch space for pass 1; --copies 3 = triple volume
ap = argparse.ArgumentParser()
ap.add_argument("--data", default="/home/jovyan/data/history")
ap.add_argument("--out", default="/home/jovyan/work/reports/single_machine")
ap.add_argument("--tmp", default="/tmp/kk_single")
ap.add_argument("--copies", type=int, default=1)
a = ap.parse_args()
# the same word mapping as the Spark pipeline (F-01)
WORDS = {"page_view": "view", "view": "view", "cart_add": "cart_add", "add_to_cart": "cart_add",
         "search": "search", "wishlist": "wishlist", "purchase": "purchase"}
# start of the timed run
t0 = time.time()


def peak_mb():
    """The most memory this process ever held, in MB (ru_maxrss is in KB on Linux)."""
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024


# products: only 2 columns, turned into a small dictionary
cat = dict(zip(*pq.read_table(f"{a.data}/reference/products.parquet", columns=["product_id", "category"])
               .to_pydict().values(), strict=True))                                # product -> category
promos = pd.read_csv(f"{a.data}/reference/promotions.csv", parse_dates=["starts_at_local", "ends_at_local"])

# ---------------------------------------------------------------- pass 1: split events by day
# Read every raw folder (4 columns only), clean it, and write it back out split by the
# event's own day. Memory holds one input file at a time, never the history.
shutil.rmtree(a.tmp, ignore_errors=True)
os.makedirs(a.tmp)
# old-storefront monthly folders first, then the new platform's daily folders
folders = sorted(glob.glob(f"{a.data}/clickstream/year=*/month=*")) + sorted(glob.glob(f"{a.data}/clickstream/ingest_date=*"))
rows_read = 0
for i, folder in enumerate(folders):
    units = sorted(glob.glob(f"{folder}/*.parquet")) if "year=" in folder else [folder]   # big old files one at a time
    for j, u in enumerate(units):
        df = pd.read_parquet(u, columns=["event_id", "product_id", "event_type", "event_ts"])
        # new-platform times carry a time zone (UTC): convert, then drop the zone so both clocks match
        if df.event_ts.dt.tz is not None:
            df["event_ts"] = df.event_ts.dt.tz_convert("UTC").dt.tz_localize(None)       # one clock (UTC = Accra)
        df["event_type"] = df.event_type.map(WORDS)                                        # one vocabulary
        # triple-volume test: the same rows again with event ids made unique per copy
        for k in range(a.copies):
            part = df.assign(event_id=df.event_id + f"~{k}") if k else df
            rows_read += len(part)
            # one small file per (event day, input file, copy): late events land in their real day
            for d, g in part.groupby(part.event_ts.dt.strftime("%Y-%m-%d")):
                g.to_parquet(f"{a.tmp}/{d}__{i:05d}_{j:03d}_{k}.parquet", index=False)

# ---------------------------------------------------------------- pass 2: one day at a time
# One day's events at a time: duplicates removed, then counted by hour, category and event type.
hourly = []
# every event day that pass 1 produced, in order
for d in sorted({os.path.basename(p).split("__")[0] for p in glob.glob(f"{a.tmp}/*.parquet")}):
    # all pieces of this day, from every input file they came from
    day = pd.concat(pd.read_parquet(p) for p in glob.glob(f"{a.tmp}/{d}__*.parquet"))
    day = day[day.event_type.notna()].drop_duplicates("event_id")                       # re-sent copies removed
    # category from the products dictionary; hour = the event time rounded down to the hour
    day["category"], day["hour"] = day.product_id.map(cat), day.event_ts.dt.floor("h")
    # once per category, and once as store-wide 'ALL' (the same as the Spark hourly table)
    for g in (day[day.category.notna()], day.assign(category="ALL")):
        hourly.append(g.groupby(["hour", "category", "event_type"]).size().unstack(fill_value=0))
# stack all days into one hourly table (small: hours x categories)
ev_h = pd.concat(hourly).groupby(level=[0, 1]).sum()
# scratch files deleted
shutil.rmtree(a.tmp, ignore_errors=True)

# ---------------------------------------------------------------- orders: one month at a time
# Order lines one calendar month at a time, using only the exports that can contain that month.
exports = sorted(glob.glob(f"{a.data}/orders/export_date=*"))
# Finance corrections: exact copies removed, and lines with two different amounts left out,
# the same outcomes as 04_apply_corrections.py
corr = pd.read_csv(f"{a.data}/corrections/finance_corrections.csv").drop_duplicates()
corr = corr[corr.groupby(["order_id", "line_no"]).correct_discount_ghs.transform("nunique") == 1]
# only the columns needed
cols = ["order_id", "line_no", "product_id", "quantity", "unit_price_ghs", "discount_ghs",
        "order_ts", "channel", "status", "exported_at"]
od_h, lines = [], 0
# every month of the history
for m in pd.period_range(*HISTORY_MONTHS, freq="M"):
    near = [e for e in exports if str(m + 1) <= e.split("=")[1][:7] <= str(m + 2)]      # exports that can hold month m
    # read only those exports, then the triple-volume copies if asked for
    o = pd.concat([pd.read_parquet(f, columns=cols) for e in near for f in glob.glob(f"{e}/*.parquet")])
    o = pd.concat([o.assign(order_id=o.order_id + f"~{k}") if k else o for k in range(a.copies)])
    o = o.sort_values("exported_at").drop_duplicates(["order_id", "line_no"], keep="last")   # latest export wins
    # app orders in the gateway period, tested on the corrected time (same rule as the pipeline)
    late = (o.channel == "app") & (o.order_ts - pd.Timedelta(hours=1)).dt.normalize().between(GATEWAY_FROM, GATEWAY_UNTIL)
    o.loc[late, "order_ts"] -= pd.Timedelta(hours=1)                                     # gateway hour removed
    # keep only this month's lines, then attach Finance's corrected discount where there is one
    o = o[o.order_ts.dt.to_period("M") == m].merge(corr[["order_id", "line_no", "correct_discount_ghs"]],
                                                   on=["order_id", "line_no"], how="left")
    # the corrected discount if there is one, otherwise the exported one
    disc = o.correct_discount_ghs.fillna(o.discount_ghs.astype(float)).astype(float)
    # revenue rules: only delivered/pending lines earn money
    kept = o.status.isin(["delivered", "pending"])
    # net revenue, discount and the order id, each zeroed (or emptied) for lines that earn nothing
    o = o.assign(net=(o.quantity * o.unit_price_ghs.astype(float) - disc).where(kept, 0.0),
                 disc=disc.where(kept, 0.0), kept_order=o.order_id.where(kept),
                 category=o.product_id.map(cat), hour=o.order_ts.dt.floor("h"))
    lines += len(o)
    # per category and store-wide, as for the events
    for g in (o, o.assign(category="ALL")):
        od_h.append(g.groupby(["hour", "category"]).agg(orders=("kept_order", "nunique"),
                                                        net_revenue_ghs=("net", "sum"), discount_ghs=("disc", "sum")))
# events and orders side by side, one row per hour and category
h = ev_h.join(pd.concat(od_h).groupby(level=[0, 1]).sum(), how="outer").fillna(0).reset_index()

# ---------------------------------------------------------------- each promotion's window
# For each promotion, the totals inside its window; compare_engines.py checks them against Spark.
res = []
for p in promos.itertuples():
    w = h[(h.hour >= p.starts_at_local) & (h.hour < p.ends_at_local) & (h.category == p.category)]
    # w.get('view', 0): a window with no views has no 'view' column at all
    res.append({"promo_code": p.promo_code, "views": int(w.get("view", 0).sum()), "cart_adds": int(w.get("cart_add", 0).sum()),
                "orders": int(w.orders.sum()), "net_revenue_ghs": round(float(w.net_revenue_ghs.sum()), 2),
                "discount_given_ghs": round(float(w.discount_ghs.sum()), 2)})
# the results and the run's own measurements (time, peak memory)
os.makedirs(a.out, exist_ok=True)
pd.DataFrame(res).to_csv(f"{a.out}/single_machine_windows_x{a.copies}.csv", index=False)
run = {"copies": a.copies, "event_rows_read": rows_read, "order_lines": lines,
       "seconds": round(time.time() - t0), "peak_memory_mb": round(peak_mb())}
with open(f"{a.out}/single_machine_x{a.copies}.json", "w") as f:
    json.dump(run, f, indent=1)
    f.write("\n")
print(run)
