# ADR-002: Curated tables: Iceberg, overwrite by month, stop loudly

**Status:** Accepted · **Author:** Ekua Micah Abakah-Paintsil

## Context
- **The brief** requires the curated history to be Iceberg tables, a single-month reprocess, and every raw row reconciled. Raw exports must never be changed.
- **Readers and writers overlap:** Adwoa queries while the pipeline writes. A killed write must never show a half result (drill 1).
- **Exports can change shape** without warning (drill 2).

## Decision
1. **Tables** in catalog `lake`, namespace `kk`:
   - `events`: one row per real event, partitioned by `months(event_ts)` and later by days (ADR-006).
   - `order_lines`: one row per order line, latest export kept, partitioned by `months(order_ts)`.
   - `products`, `promotions`: small reference tables, rebuilt whole.
   - `hourly_category`: hour × category totals, partitioned by month.
   - `promo_results`: 74 rows, rebuilt whole.
   - `reconciliation`: appended on every build.

   Format version 2, zstd, 128 MB target files.
2. **Write = overwrite exactly the scope.** A full rebuild overwrites all rows. `--month` overwrites only rows whose own timestamp is in that month (`writeTo(...).overwrite(month filter)`), so re-running is idempotent and other months are not rewritten.
3. **Partition by the event's time, never by folder date.** Folders are named by arrival, and late events sit in later folders (F-07). Month mode therefore reads every folder that can hold the month (legacy: that month and the next; platform: month start to the 11th of the next month), then keeps only the month's own rows.
4. **Stop before writing anything if an export changed** (`check_exports`). Column names and types are compared against the explicit schemas from the Parquet footers, without reading the data. Then `check_order_values` compares median price per export with the history, looks for impossible discounts, and looks for unknown statuses. Any mismatch raises `ExportChanged` naming the file and the column.
5. **Reconciliation on every build.** Raw rows come from the footers, and the kept and removed rows come from Spark observations collected during the write. The counts are saved in `lake.kk.reconciliation` and `reports/reconciliation/reconciliation_<scope>.json`. A full build that does not balance fails.

## Cost if wrong
- **If Iceberg were the wrong table format:** the data is still ordinary Parquet files underneath; moving to another format means rewriting about 1.8 GB of curated data once, a single full rebuild (16 min). What would be lost is the version history, tags and time travel Finance relies on for before/after.
- **If "overwrite exactly the scope" picked the wrong rows** (for example rows near a month edge): a month reprocess would delete or duplicate rows of the neighbouring month. Guarded: `08_verify_month.py` fingerprints both months against a full rebuild (MATCH for 2025-11 and 2026-03), and the reconciliation fails the build if counts do not balance.
- **If the export check is too strict:** a harmless new column stops the run and a person has to make a mapping decision (runbook §5). Cost: a delay of hours to the newest data, never wrong numbers. Chosen deliberately over the opposite mistake, which is silently wrong numbers.

## Alternatives rejected
- **Plain Parquet folders.** A killed write leaves a half-written folder that readers see; there is no time travel for Finance's before/after, and no metadata-only schema change.
- **Partition by ingest folder.** Simple, but a month's events would be split across folders, and "reprocess March" would silently miss late March events.
- **Daily partitions from the start.** At about 140k events per day, each day's file is small (thousands of small files). Monthly partitions were the start; days were added only when the query pattern changed (ADR-006).
- **Fixing bad exports silently** (casting or coercing). That hides drill 2. A loud stop keeps the last good data and makes a person decide what the new column means.

## Consequences
- A crash leaves orphan files but never a half table (runbook section 4); maintenance cleans the orphans.
- In month mode, the raw-row line in the reconciliation is the whole history's footer total. The month check is the fingerprint comparison in `08_verify_month.py`, not the balance line.
- The check cache (`reports/data_quality/export_check_cache.json`) is keyed by file size and modified time. A replaced file is always re-checked.
