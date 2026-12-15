"""
compare_engines.py - do Spark (promo_results.csv) and the single-machine job agree, promotion by promotion?

Run:  docker compose exec spark python /home/jovyan/work/tools/compare_engines.py
Two engines written separately reaching the same numbers is the strongest check that
neither has a bug, and it makes the speed and memory comparison a fair one.
"""
import json
import os

import pandas as pd

# the reports folder, found relative to this script so it works from anywhere
R = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "reports")
# one row per promotion: Spark's figures beside the single-machine figures (_spark / _single)
j = pd.read_csv(f"{R}/promotions/promo_results.csv").merge(pd.read_csv(f"{R}/single_machine/single_machine_windows_x1.csv"),
                                                on="promo_code", suffixes=("_spark", "_single"))
# per metric: how many promotions differ by more than 1 pesewa (rounding is not a difference)
out = {c: int(((j[f"{c}_spark"] - j[f"{c}_single"]).abs() > 0.011).sum())
       for c in ("views", "cart_adds", "orders", "net_revenue_ghs", "discount_given_ghs")}
# IDENTICAL only if no metric differs for any promotion
out = {"promotions_compared": len(j), "promotions_that_differ": out,
       "verdict": "IDENTICAL" if not any(out.values()) else "DIFFERENT"}
with open(f"{R}/single_machine/engine_comparison.json", "w") as f:
    json.dump(out, f, indent=1)
print(json.dumps(out, indent=1))
