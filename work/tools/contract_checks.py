"""
contract_checks.py - checks that the curated tables keep the promises in data_contract.md.

Run:  docker compose exec spark spark-submit /home/jovyan/work/tools/contract_checks.py
      (after a full rebuild; reads only, changes nothing; about 2 minutes)

Each rule is one query that counts the rows breaking it. Every count must be 0.
Writes reports/data_quality/contract_checks.json and exits with an error if any rule is broken.
"""
import os
import sys

# the jobs folder next to this tools folder, wherever the project sits
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "jobs"))
import common as C  # noqa: E402

spark = C.spark_session("05A-contract-checks")
ev, ol, hc, pr = (C.t(n) for n in ("events", "order_lines", "hourly_category", "promo_results"))
words = ", ".join(f"'{w}'" for w in sorted(set(C.EVENT_WORDS.values())))
statuses = ", ".join(f"'{s}'" for s in C.ORDER_STATUSES)
start, end = f"TIMESTAMP_NTZ '{C.HISTORY_FROM} 00:00:00'", f"TIMESTAMP_NTZ '{C.add_day(C.HISTORY_UNTIL)} 00:00:00'"

# rule name -> SQL that counts the rows breaking it.
# In SQL a comparison with null is neither true nor false, so `x NOT IN (...)` or `NOT (range)` would let a
# missing value pass. Every rule therefore counts IS NULL as breaking it: the same policy as the pipeline's
# rules (common.event_problem / order_problem), where a missing value is a failure.
RULES = {
    # keys
    "events: event_id is never empty": f"SELECT COUNT(*) FROM {ev} WHERE event_id IS NULL",
    "events: one row per event_id": f"SELECT COUNT(*) - COUNT(DISTINCT event_id) FROM {ev}",
    "order_lines: order_id and line_no are never empty":
        f"SELECT COUNT(*) FROM {ol} WHERE order_id IS NULL OR line_no IS NULL",
    "order_lines: one row per order_id + line_no":
        f"SELECT COUNT(*) FROM (SELECT 1 FROM {ol} GROUP BY order_id, line_no HAVING COUNT(*) > 1)",
    # allowed values
    "events: event_type is one of the known words":
        f"SELECT COUNT(*) FROM {ev} WHERE event_type IS NULL OR event_type NOT IN ({words})",
    "order_lines: status is one of the known statuses":
        f"SELECT COUNT(*) FROM {ol} WHERE status IS NULL OR status NOT IN ({statuses})",
    # ranges
    "events: event_ts inside the history":
        f"SELECT COUNT(*) FROM {ev} WHERE event_ts IS NULL OR NOT (event_ts >= {start} AND event_ts < {end})",
    "order_lines: order_ts inside the history":
        f"SELECT COUNT(*) FROM {ol} WHERE order_ts IS NULL OR NOT (order_ts >= {start} AND order_ts < {end})",
    # price 0.00 is allowed: FREEGIFT lines are real items given away (data_findings, "looks wrong, is not")
    "order_lines: quantity positive, price not negative":
        f"SELECT COUNT(*) FROM {ol} WHERE quantity IS NULL OR quantity <= 0 OR unit_price_ghs IS NULL OR unit_price_ghs < 0",
    "order_lines: discount between 0 and the line value":
        f"SELECT COUNT(*) FROM {ol} WHERE discount_ghs IS NULL OR discount_ghs < 0 OR discount_ghs > quantity * unit_price_ghs",
    # rules that tie columns together
    "order_lines: ts_corrected only on app orders":
        f"SELECT COUNT(*) FROM {ol} WHERE ts_corrected IS NULL OR (ts_corrected AND (channel IS NULL OR channel <> 'app'))",
    "order_lines: corrected time is exactly 1 hour before the exported one":
        f"SELECT COUNT(*) FROM {ol} WHERE ts_corrected AND (order_ts_exported IS NULL "
        f"OR order_ts <> order_ts_exported - INTERVAL 1 HOUR)",
    # outputs
    "hourly_category: one row per hour and category":
        f"SELECT COUNT(*) FROM (SELECT 1 FROM {hc} GROUP BY hour, category HAVING COUNT(*) > 1)",
    "promo_results: one row per promotion":
        f"SELECT COUNT(*) - COUNT(DISTINCT promo_code) FROM {pr}",   # a null promo_code is counted as a repeat
}

with C.Timer("contract_checks", "all"):
    broken = {name: spark.sql(sql).first()[0] for name, sql in RULES.items()}
for name, n in broken.items():
    print(f"  {'PASS' if n == 0 else 'FAIL'}  {name}" + ("" if n == 0 else f"  ({n:,} rows)"))
C.save_json(C.report_path("data_quality", "contract_checks.json"), broken)
spark.stop()
if any(broken.values()):
    raise SystemExit("CONTRACT BROKEN: see the FAIL lines above and data_contract.md")
print(f"all {len(RULES)} rules hold")
