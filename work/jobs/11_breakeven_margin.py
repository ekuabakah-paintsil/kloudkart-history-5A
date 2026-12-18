"""
11_breakeven_margin.py - the improvement beyond the brief: turn "did it pay?" into one number per promotion.

Run:  docker compose exec spark python /home/jovyan/work/jobs/11_breakeven_margin.py
      ... --margins "Phones and Accessories=0.12,Appliances=0.18,Fashion=0.35,Groceries=0.08"

The pipeline proves what each promotion did to sales after discount. Whether it made a
PROFIT depends on the share of each cedi Kloud Kart keeps (its margin), which is not in
any export. For each promotion (against comparable ordinary hours, without the reseller):

    break-even margin = extra discount given / extra sales before discount

A promotion made a profit if the category's real margin is above that figure. Finance can
pass its margins with --margins and get a yes/no and the extra profit per promotion.
Reads reports/promotions/promo_results.csv (written by 03); writes reports/promotions/promo_breakeven.csv.
"""
import argparse
import os

import pandas as pd

# --reports: the folder holding promo_results.csv; --margins: optional, Finance's margin per category
ap = argparse.ArgumentParser()
ap.add_argument("--reports", default=os.environ.get("WORK_DIR_IN", "/home/jovyan/work") + "/reports/promotions")
ap.add_argument("--margins", default="", help='"Category=0.15,Other=0.20" (share of the price kept)')
a = ap.parse_args()
# the 74 promotion results written by 03_marts_and_report.py
p = pd.read_csv(f"{a.reports}/promo_results.csv")
# extra sales before discount, and extra discount given, both without the reseller
sales, disc = p.extra_gross_ex_reseller_ghs, p.extra_discount_ex_reseller_ghs
# break-even margin: the share of the price Kloud Kart must keep for the sale to break even
p["breakeven_margin_pct"] = (100 * disc / sales).where(sales > 0).round(1)    # no extra sales: no break-even
# the columns written to the CSV
cols = ["promo_code", "category", "discount_pct", "extra_gross_ex_reseller_ghs",
        "extra_discount_ex_reseller_ghs", "breakeven_margin_pct"]
# 'Fashion=0.35,Groceries=0.08' -> {'Fashion': 0.35, 'Groceries': 0.08}
margins = {k: float(v) for k, v in (kv.split("=") for kv in a.margins.split(",") if "=" in kv)}
# only when Finance supplies margins: a yes/no and the extra profit per promotion
if margins:
    # each promotion's category margin (blank if Finance gave none for that category)
    m = p.category.map(margins)
    # blank (not False) when Finance gave no margin for the category, or the sale added no sales to judge
    p["made_profit"] = (100 * m > p.breakeven_margin_pct).where(m.notna() & p.breakeven_margin_pct.notna())
    # extra profit = margin x extra sales - extra discount
    p["extra_profit_ghs"] = (m * sales - disc).round(2)
    cols += ["made_profit", "extra_profit_ghs"]
p[cols].to_csv(f"{a.reports}/promo_breakeven.csv", index=False)
# summary for the improvement write-up: break-even margins of flash sales, by discount level
print(p[p.promo_code.str.startswith("FS")].groupby("discount_pct").breakeven_margin_pct
      .describe()[["count", "min", "50%", "max"]].rename(columns={"50%": "median"}))
