# ADR-002: Store the curated history as Iceberg tables, overwrite exactly the scope, and stop loudly on a changed export

- **Status:** Accepted
- **Date:** 2026-12-13
- **Decision owner:** Ekua Micah Abakah-Paintsil

## Context
- **The brief** requires the curated history to be Iceberg tables, a single-month reprocess, and every raw row reconciled. Raw exports must never be changed.
- **Readers and writers overlap:** Adwoa queries while the pipeline writes. A killed write must never show a half result (drill 1).
- **Exports can change shape** without warning (drill 2).
- **Folders are named by arrival date, not event date:** late events sit in later folders (F-07), so "a month" cannot be read from one folder.

## Decision
I store the curated history as Iceberg tables partitioned by the event's own time, write each run by **overwriting exactly its scope** (the whole history, or one month's rows), and **stop before writing anything** when an export's columns or values do not match the declared contract.

### Details
1. **Tables** in catalog `lake`, namespace `kk`:
   - `events`: one row per real event, partitioned by `months(event_ts)` and later by days (ADR-006).
   - `order_lines`: one row per order line, latest export kept, partitioned by `months(order_ts)`.
   - `products`, `promotions`: small reference tables, rebuilt whole.
   - `hourly_category`: hour × category totals, partitioned by month.
   - `promo_results`: 74 rows, rebuilt whole.
   - `reconciliation`: appended on every build.

   Format version 2, zstd, 128 MB target files.
2. **Write = overwrite exactly the scope.** A full rebuild overwrites all rows. `--month` overwrites only rows whose own timestamp is in that month (`writeTo(...).overwrite(month filter)`), so re-running is idempotent and other months are not rewritten.
3. **Partition by the event's time, never by folder date.** Month mode reads every folder that can hold the month (legacy: that month and the next; platform: month start to the 11th of the next month), then keeps only the month's own rows.
4. **Stop before writing anything if an export changed** (`check_exports`). Column names and types are compared against the explicit schemas from the Parquet footers, without reading the data. Then `check_order_values` compares median price per export with the history, looks for impossible discounts, and looks for unknown statuses. Any mismatch raises `ExportChanged` naming the file and the column.
5. **Reconciliation on every build.** Raw rows come from the footers, and the kept and removed rows come from Spark observations collected during the write. The counts are saved in `lake.kk.reconciliation` and `reports/reconciliation/reconciliation_<scope>.json`. A full build that does not balance fails.

## Alternatives considered

### Alternative A: Plain Parquet folders
- **How it would work:** each job writes Parquet files into a folder per table and month; readers read the folders.
- **Why it is attractive:** the simplest format, readable by any tool, no catalog to run.
- **Why rejected:** a killed write leaves a half-written folder that readers see; there is no time travel for Finance's before/after, and no metadata-only schema or partition change. The brief also allows plain Parquet only for experiments, not for what Adwoa queries.

### Alternative B: Partition by the ingest folder
- **How it would work:** copy the exports' own folder layout (`ingest_date=…`) into the curated tables.
- **Why it is attractive:** no date logic at all; each folder maps to one partition.
- **Why rejected:** a month's events would be split across folders, and "reprocess March" would silently miss late March events (9.7M events arrive up to 7 days late, F-07).

### Alternative C: Daily partitions from the start
- **How it would work:** partition `events` by day of `event_ts` from the first build.
- **Why it is attractive:** the finest pruning for day-level questions.
- **Why rejected:** at about 140k events per day, each day's file is small (thousands of small files). Monthly partitions were the start; days were added only when the query pattern changed, with no rewrite (ADR-006).

### Alternative D: Fix a changed export silently (cast or coerce)
- **How it would work:** when a column's type or name changes, cast it back to the expected shape and carry on.
- **Why it is attractive:** the pipeline never stops at night.
- **Why rejected:** it hides exactly what drill 2 tests. A cast can turn values into nulls or a renamed event word into "unknown", and the run would still finish with wrong numbers. A loud stop keeps the last good data and makes a person decide what the new column means.

## Consequences
- **What this buys:** a killed write is never visible (Iceberg commits all or nothing); every month can be redone alone and safely; Finance's before/after is kept as tagged versions; a changed export cannot reach the numbers.
- **What this costs:** a crash leaves orphan files (never a half table), which maintenance cleans (runbook section 4). In month mode the reconciliation's raw-row line is the whole history's footer total, so the month check is the fingerprint comparison in `08_verify_month.py`, not the balance line. The check cache (`reports/data_quality/export_check_cache.json`) is keyed by file size and modified time; a replaced file is always re-checked. The `lake` catalog is a Hadoop catalog: it commits by renaming files and has no locks, so it is safe for one writer at a time. Today that holds: the build, the monthly run and the weekly maintenance never overlap (the schedule gives them different days and hours, and the runbook checks that nothing is running before any manual run or clean-up, sections 2 and 4.1). Since 18 Dec the rule is also enforced: `run_pipeline.sh` and the scheduled maintenance take one writer lock, so a second writer is refused instead of relying on the timetable (decisions log entry 107).
- **What it costs the client if I am wrong:**
  - *If Iceberg were the wrong table format:* the data is still ordinary Parquet files underneath; moving to another format means rewriting about 1.8 GB of curated data once, a single full rebuild (about 15 min). What would be lost is the version history, tags and time travel Finance relies on for before/after.
  - *If "overwrite exactly the scope" picked the wrong rows* (for example rows near a month edge): a month reprocess would delete or duplicate rows of a neighbouring month. Guarded twice: `08_verify_month.py` fingerprints the month against a full rebuild (MATCH for 2025-11 and 2026-03), and `check_other_months.py` shows the other 23 months unchanged.
  - *If the export check is too strict:* a harmless new column stops the run and a person has to make a mapping decision (runbook §5). Cost: a delay of hours to the newest data, never wrong numbers. Chosen deliberately over the opposite mistake.
- **What would make me revisit this:** a second writer running at the same time as the batch jobs, such as a live feed appended to this history; then the catalog should move to one with proper locking (a database-backed or REST catalog), with the same tables and no data rewritten. Also: another reader that needs a different table format, or exports that change shape often enough that loud stops become routine; then the contract would move to a mapping table maintained with the source team.

## What this survives
- **A job killed part-way through a write** (drill 1, PM-01): the table's history showed only complete commits, so Adwoa could not have seen a half result; one re-run restored the correct numbers. A full rebuild killed during its write (14 Dec) left 719 orphan files; the clean-up removed them and the live table was unchanged.
- **A changed column in a new export** (drill 2, PM-02): each of the three changes was stopped by the export check before Spark read a row, with a message naming the file and the column.
- **The mid-lab change request** (ADR-006): the new partitioning and the `correction_reason` column landed on the existing tables with 0 data files rewritten.
- **Reprocessing one month:** MATCH against the full rebuild, and UNCHANGED for the other 23 months of every table it rewrites.
