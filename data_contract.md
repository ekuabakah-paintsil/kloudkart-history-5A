# Data contract: Kloud Kart curated history

What every source must look like, what every curated table promises, and what happens when either is broken. The schemas are the ones declared in `work/jobs/common.py`; nothing is inferred.

## 1. Sources (the generator's exports, read-only evidence)

| Source | Folder | Declared schema (`common.py`) | Checked before every run | On a break |
|---|---|---|---|---|
| Old storefront events | `clickstream/year=…/month=…` | `LEGACY_EVENTS` | column names and types (file footer) | run stops before writing, naming file and column |
| New platform events | `clickstream/ingest_date=…` | `PLATFORM_EVENTS` (UTC, price in pesewas) | names and types; every **new** file's `event_type` words against `EVENT_WORDS` | run stops |
| Order exports (both shapes) | `orders/export_date=…` | `LEGACY_ORDERS` / `PLATFORM_ORDERS` | names and types; per export: median price within `PRICE_BAND` of normal, at most `MAX_BAD_DISCOUNT_SHARE` discounts above the line, only `ORDER_STATUSES` | run stops |
| Product catalogue | `reference/products.parquet` | `PRODUCTS` | read with the schema | read error |
| Promotion calendar | `reference/promotions.csv` | `PROMOTIONS` | read with the schema | read error |
| Finance corrections | `corrections/finance_corrections.csv` | `CORRECTIONS` (PERMISSIVE, `_corrupt`) | every row labelled with one outcome; outcomes must add up to the file | the job fails if they do not; rows not applied go to `reports/corrections/corrections_audit.csv` |

Unchanged files are remembered in `reports/data_quality/export_check_cache.json`, so only new or changed files are opened. Each clean check writes `reports/data_quality/schema_report.json`: for each of the four file layouts, its declared columns and types, how many files and rows passed, and the first and last folder, so the schema check leaves visible evidence even when nothing is wrong. A file in an unknown folder layout also stops the run. Rehearsed in drill 2 (PM-02).

## 2. Curated tables (catalog `lake`, namespace `kk`, Iceberg format v2, zstd)

| Table | One row per | Key (never empty, never repeated) | Partitioned by | Written by |
|---|---|---|---|---|
| `events` | shopper event | `event_id` | `days(event_ts)` (was months; ADR-006) | 02, overwrite of the scope |
| `order_lines` | order line, newest export | `order_id` + `line_no` | `days(order_ts)` | 02, then 04 (MERGE) |
| `hourly_category` | hour × category (+ `ALL`) | `hour` + `category` | `months(hour)` | 03 |
| `promo_results` | promotion | `promo_code` | none (74 rows) | 03, rebuilt whole |
| `products`, `promotions` | product / promotion | `product_id` / `promo_code` | none | 02, rebuilt whole |
| `reconciliation` | build × stage | `run_at` + `scope` + `stage` | none | 02, appended |

### Rules the curated tables keep
Checked by `work/tools/contract_checks.py` (each rule counts the rows breaking it; all must be 0). A missing value always counts as breaking a rule, as it does in the pipeline's own rules: in SQL a comparison with null is neither true nor false, so every rule tests `IS NULL` explicitly.

| Rule | Why |
|---|---|
| Keys above are never empty and never repeated | duplicates would inflate views and revenue (F-02, F-06) |
| `events.event_type` is one of `view, cart_add, search, wishlist, purchase` | the two storefront vocabularies are mapped to one (F-01) |
| `order_lines.status` is one of `delivered, pending, cancelled, returned` | revenue counts only `delivered` and `pending` |
| `event_ts` and `order_ts` inside 1 Oct 2024 – 30 Sep 2026 | the brief's history |
| quantity > 0; price ≥ 0 (0.00 is a real free gift, not a bug); 0 ≤ discount ≤ line value | Finance corrections larger than the line are refused (`exceeds_line`) |
| `ts_corrected` only on app orders, and the stored time is exactly 1 hour before `order_ts_exported` | the gateway-hour fix (F-03) changes nothing else |
| one row per hour and category; one row per promotion | the report reads them as unique |

### Rows that break a rule: the quarantine
The same rules are applied during the build (`common.event_problem`, `common.order_problem`). A row that breaks one is not written to the curated table; it is appended to **`lake.kk.quarantine`** with `run_at`, `scope`, `source` (`events`, `order_lines` or `finance_corrections`), `reason` (the first rule it broke), `record_key`, `record_time`, `source_file` and `record` (the whole row as JSON). The same rows are also saved as `work/reports/data_quality/quarantine_<source>_<scope>.csv` (for example `quarantine_events_full.csv`), readable without Spark and committed with the other evidence; the table keeps every run, the CSV the latest. The reconciliation counts these rows, and the build fails unless the quarantine received the same number. To look at them in the table:
```sql
SELECT source, reason, COUNT(*) FROM lake.kk.quarantine WHERE run_at = (SELECT max(run_at) FROM lake.kk.quarantine) GROUP BY 1, 2;
```

### Rules checked on every build (the build fails if broken)
- **Reconciliation:** raw rows (from the file footers) = rows written + every row left out, with its reason, for events and for order lines. Stored in `lake.kk.reconciliation` and `reports/reconciliation/reconciliation_<scope>.json`.
- **Duplicates:** on a full build, the events removed as duplicates must equal the diagnosis's independent count (429,495).
- **Corrections:** each of Finance's rows gets exactly one outcome, and the outcomes add up to the file; a second run changes 0 rows.
- **One month = full rebuild:** `08_verify_month.py` compares a reprocessed month's fingerprint with the full rebuild's (MATCH for 2025-11 and 2026-03).
- **Other months untouched:** `check_other_months.py` fingerprints every other month of `events`, `order_lines` and `hourly_category` before and after a one-month reprocess (2026-03: UNCHANGED, 23 months in each table, `reports/verification/other_months_2026-03.json`).

## 3. Changing the contract
A new column, a new event word or a new status is a decision, not an accident: map it in `common.py`, record it in an ADR and in `decisions/DECISIONS-AND-ASSUMPTIONS.md`, then re-run (runbook §5). Partition changes are metadata-only on the existing tables (ADR-006); no history is rewritten.
