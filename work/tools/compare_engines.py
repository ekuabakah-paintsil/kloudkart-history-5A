"""
compare_engines.py - do Spark (promo_results.csv) and the single-machine job agree, promotion by promotion?

Run:  docker compose exec spark python /home/jovyan/work/tools/compare_engines.py
Two engines written separately reaching the same numbers is the strongest check that
neither has a bug, and it makes the speed and memory comparison a fair one.
Compared in both directions: a promotion missing from either side is reported, never dropped.
The five measures compared are the ones the single-machine job computes (it does not count purchases).
"""
import json
import os

import pandas as pd

# the reports folder, found relative to this script so it works from anywhere
R = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "reports")
MEASURES = ("views", "cart_adds", "orders", "net_revenue_ghs", "discount_given_ghs")
# two amounts closer than this are the same: money is rounded to the pesewa (0.01), plus float noise
PESEWA_TOLERANCE = 0.011
spark_side = pd.read_csv(f"{R}/promotions/promo_results.csv")
single_side = pd.read_csv(f"{R}/single_machine/single_machine_windows_x1.csv")
# one row per promotion from EITHER side (outer join): Spark's figures beside the single machine's
both = spark_side.merge(single_side, on="promo_code", how="outer", suffixes=("_spark", "_single"), indicator=True)
missing = {"only_in_spark": sorted(both.loc[both._merge == "left_only", "promo_code"]),
           "only_in_single_machine": sorted(both.loc[both._merge == "right_only", "promo_code"])}
matched = both[both._merge == "both"]
# per measure: how many promotions differ by more than 1 pesewa (rounding is not a difference)
differ = {c: int(((matched[f"{c}_spark"] - matched[f"{c}_single"]).abs() > PESEWA_TOLERANCE).sum()) for c in MEASURES}
# IDENTICAL only if both sides hold the same promotions and no measure differs for any of them
out = {"promotions_spark": len(spark_side), "promotions_single_machine": len(single_side),
       "promotions_compared": len(matched), "measures_compared": list(MEASURES),
       "not_compared": {"purchases": "the single-machine job does not compute it"},
       **missing, "promotions_that_differ": differ,
       "verdict": "IDENTICAL" if not any(differ.values()) and not any(missing.values()) else "DIFFERENT"}
with open(f"{R}/single_machine/engine_comparison.json", "w") as f:
    json.dump(out, f, indent=1)
    f.write("\n")
print(json.dumps(out, indent=1))
