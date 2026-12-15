# Decisions and assumptions log

**Author:** Ekua Micah Abakah-Paintsil

The six ADRs cover the big choices. This file lists **every smaller decision and every assumption** in the code, with where it lives, so each one can be checked and challenged. "D" means a decision I made; "A" means an assumption about the data or the business. Each assumption says what would break if it is wrong.

## Environment and rules

| # | Type | What | Where | Why / what breaks if wrong |
|---|---|---|---|---|
| 1 | D | All jobs run in the pinned `spark` container (4 CPU / 6 GB), or the `pandas` container (2 CPU / 2 GB) for the laptop jobs. Limits are never changed. | `docker-compose.yml` (bundle) | Brief: numbers taken with raised limits don't count. |
| 2 | D | Session time zone is UTC; Spark log level is ERROR. | `common.spark_session` | One clock for both storefronts; quiet logs make the reconciliation lines readable. |
| 3 | A | Accra time = UTC all year (no daylight saving). | `unify_events` | If wrong, old-storefront times would be off by the difference. Ghana has used GMT with no DST since 1942. |
| 4 | D | Raw data is read-only: no job writes under `data/history` or `data/dev`. Scale copies go to new `scale_*` folders; the triple test reads files three times instead of writing copies. | `gen_scale.sh`, `common._read` | Brief: raw exports are evidence. |
| 5 | D | Secrets only in `.env`, which `.gitignore` keeps out of git. `.env.example` holds names, no values. | `.gitignore`, `.env.example` | Brief security rule. |
| 6 | D | Explicit DDL schemas for every source; no inference, no `mergeSchema`. | `common.py` top | Brief; also makes a changed export fail loudly instead of reading as nulls. |
| 7 | D | Built-in functions only: no Python UDFs, no pandas UDFs. | all jobs | Brief; built-ins stay inside the JVM, so there is no Python serialisation cost. |

## Reading the raw exports

| # | Type | What | Where | Why / what breaks if wrong |
|---|---|---|---|---|
| 8 | D | Read only the columns in the schema; add the file path from `_metadata.file_path` instead of a second read. | `common._read` | One read per job, column pruning for free. |
| 9 | D | The export check reads Parquet **footers only**, and caches the result by file size + modified time. | `common.check_exports` | Checks 9,000+ files in seconds; a replaced file is re-checked. |
| 10 | D | Raw row counts come from the same footers (the reconciliation's starting number). | `common.check_exports` | No extra data scan to count raw rows. |
| 11 | A | An order export is "changed in meaning" if its median unit price is far from the history's, if a discount exceeds the line value, or if a status is unknown. | `common.check_order_values` | Catches a cedis→pesewas switch that keeps the same column type. A gentler unit change (for example, adding VAT) would not be caught. |
| 12 | A | Order exports from 2025-08-02 write customer ids as `C0000123`; earlier ones write a number. | `PLATFORM_ORDER_EXPORTS_FROM` | Seen in the data. A mixed export would fail the schema check, not mis-read. |
| 13 | D | Month mode reads legacy event folders for the month and the next one, and platform folders from the month start to the 11th of the next month. | `common.read_events` | The largest lateness seen is 7 days; 10 days of margin covers it. A later straggler would be missed by a month reprocess, and `08_verify_month` would show DIFFERENT. |
| 14 | D | Month mode reads order exports dated from month+1 to month+3 (two export dates). | `common.read_orders` | A month appears in its normal export and at most one re-export (Nov 2025 → Jan 2026). |
| 15 | D | The Finance CSV is read in PERMISSIVE mode with a `_corrupt` column, and cached. | `common.read_corrections` | A bad row is labelled `unreadable` instead of stopping the job or vanishing. Spark needs the cache to query `_corrupt`. |
| 16 | D | Promotion times are read with `to_timestamp_ntz` from the local-time columns. | `common.read_promotions` | They are written as local wall-clock time, which equals UTC (row 3). |

## Cleaning rules

| # | Type | What | Where | Why / what breaks if wrong |
|---|---|---|---|---|
| 17 | D | Event words map to one set: `page_view`/`view` → `view`, `cart_add`/`add_to_cart` → `cart_add`; the original word is kept in `event_type_raw`. | `EVENT_WORDS`, `unify_events` | F-01. |
| 18 | D | An unknown event word becomes null, is counted, and is left out. It is never guessed. (Since entry 88 the row is also kept in `lake.kk.quarantine` with reason "unknown event word".) | `02_build`, reconciliation line | A new word shows up as a non-zero count instead of a silent mis-count. 0 today. |
| 19 | A | Customer `0` (platform) and empty (legacy) both mean "not logged in". | `common._customer` | Both are ≈31% of events. If `0` were a real customer, that customer's events would be lost; no order uses id 0. |
| 20 | D | Customer ids are unified to `C` + 7 digits. | `common._customer` | Joins between old and new data work. |
| 21 | A | Platform event prices are in pesewas (÷100). | `unify_events` | The same product is exactly 100.0× dearer in new data. Event prices are not used for revenue, so the risk is low. |
| 22 | D | Duplicate events: keep one row per `event_id`, removed inside each event day, in the same shuffle that groups rows by day for the daily table. | `02_build` | F-06. One full shuffle instead of two (ADR-003). |
| 22a | A | A re-sent copy is identical to its original in every column except the source file name (so it also falls on the same day). Whole rows are compared, by hash, without sorting. | `02_build` | Checked on every full build: the duplicates removed must equal the diagnosis's global count by `event_id` alone (429,495), or the build fails. |
| 22b | D | The events table is written with `write.distribution-mode=none` and fanout on. | `02_build`, `common.write(tblprops)` | Rows arrive already grouped by day; Iceberg's default would shuffle them a second time. |
| 23 | D | Order lines: the latest export wins (`row_number` by `exported_at` desc). | `common.clean_orders` | F-02; the later export carries the final status. |
| 24 | A | The gateway hour applies to **app** orders whose **corrected** date is in 2025-03-01 .. 2026-04-30. | `GATEWAY_*`, `clean_orders` | Measured: 0 web or WhatsApp orders are late, and 0 app orders are still late after the fix. Testing the corrected time catches an order at 23:30 on the last day. Provider confirmation is pending. |
| 25 | D | "Late" means order time ≥ 3,000 s after its own purchase click. | `01_diagnose` pass 6 | Normal gaps are seconds and the shift is 3,600 s, so 3,000 s separates them cleanly. |
| 26 | D | A day is "near-empty" if it has under 5% of a typical day's events. | `01_diagnose` pass 2 | Finds the outage (258 and 87 events against ≈140k) without flagging quiet Sundays. |
| 27 | D | The outage days (12–13 Jul 2025) are not filled in, and are excluded from comparison weeks. | `DARK_DAYS` | Inventing traffic would be fabricating evidence. |
| 28 | A | Revenue counts `delivered` and `pending` lines; `cancelled` and `returned` earn nothing. | `REVENUE_STATUSES` | Pending lines may still be cancelled, so they are reported per window (F-12). |
| 29 | A | Line revenue = quantity × unit price − discount. | `03_marts`, `04` | Matches the export fields. Free-gift lines at 0.00 add 0. |
| 30 | D | Categories come from the products table by a broadcast join; products with no category stay null, not dropped. | `02_build` | Nothing is lost silently; the small table is never shuffled. |

## Tables and writes

| # | Type | What | Where | Why / what breaks if wrong |
|---|---|---|---|---|
| 31 | D | Iceberg format version 2, zstd, 128 MB target file size. | table DDL in `02`, `03` | Row-level MERGE needs v2. zstd and 128 MB are tested in ADR-006. |
| 32 | D | Tables are created once (`CREATE TABLE IF NOT EXISTS`) and then only overwritten, never dropped. | `common.write` | Keeps snapshots, tags, added columns and partition evolution across rebuilds. |
| 33 | D | Columns added later (for example `correction_reason`) are written as typed null by the builder. | `common.write` | A rebuild after the change request does not fail; the corrections job fills the column. |
| 34 | D | The 74-row tables (`promo_results`, and `products`/`promotions` on full rebuild) are replaced whole. | `common.replace` | Smaller than any partial logic; Iceberg keeps the history. |
| 35 | D | Reconciliation rows are appended with the run time and scope. | `common.append` | A history of every run, for drills and audit. |
| 36 | D | A full build that does not balance exits with an error **after** writing its reconciliation. | `02_build` end | The failure is recorded, and the pipeline stops (`set -e`) before corrections or the report. Roll back per the runbook if the data is wrong. |
| 37 | A | In month mode the balance line cannot compare against the whole-history footer count, so month correctness is proved by fingerprints instead. | `02_build`, `08_verify_month` | Stated so nobody reads a month's "balanced" as a row-level check. |
| 38 | D | Fingerprint = row count + sum of `xxhash64` of all columns per table per month. | `08_verify_month` | Independent of order and file layout; any lost, extra or changed value changes it. A collision is possible in theory, not in practice. |

## Corrections

| # | Type | What | Where | Why / what breaks if wrong |
|---|---|---|---|---|
| 39 | D | Outcome order: unreadable, duplicate, conflicting, no_such_line, exceeds_line, applied. Every row gets exactly one outcome (asserted). | `04` | The most basic problem is named first; nothing is uncounted. |
| 40 | A | A correction is an **absolute** amount (the right discount), not a delta. | `04` MERGE | Column name `correct_discount_ghs`. If it were a delta, the 2 duplicates would double-apply; as absolute, applying twice is harmless. |
| 41 | D | The MERGE updates only rows whose value differs (or whose reason is empty). | `04` | Idempotent: a second run commits no changed rows. |
| 42 | D | Tags `finance_before`/`finance_after` are kept for 365 days and are re-pointed on every run. | `04` | Maintenance never expires them; before/after is one query run against each version. |
| 43 | D | Corrections are re-applied after every rebuild. | `run_pipeline.sh` | A rebuild from raw would otherwise drop Finance's fixes. |
| 43a | D | A one-month run re-applies only that month's corrections: it reads only that month's order lines, skips the MERGE (and leaves the tags) when the month has none, and limits the MERGE to that month's files when it has some. The full audit file is written by full runs only. | `04 --month` | Measured: re-checking the whole table cost about 90 s of every month reprocess (classify 60.6 s + merge 27.7 s for November, which has no corrections). |

## Promotion comparison

| # | Type | What | Where | Why / what breaks if wrong |
|---|---|---|---|---|
| 44 | D | Candidate comparison weeks at ±7, 14, 21, 28 days; the nearest 4 clean ones are averaged. | `03` | ADR-005. |
| 45 | D | A week is spoiled by any promotion in the same category, any `ALL` promotion, the outage days, or the edges of the history. | `03` | A comparison week must be ordinary. |
| 46 | D | `ALL` rows per hour in `hourly_category` carry store-wide totals. | `03` | Store-wide promotions compare against store-wide hours. |
| 47 | A | Promotions start on the hour and last whole hours. | `03` docstring | Seen in all 74. If one did not, hourly totals would include minutes outside the window. |
| 48 | D | Lift uses `try_divide`: a zero baseline gives null, not an error or infinity. | `03` | ANSI mode is on in Spark 4. |
| 49 | D | Verdict: "pays for itself" if extra net revenue without the reseller is above 0. Results with the reseller are kept beside it. | `03` | F-04. |
| 50 | A | Effects outside the window (shoppers waiting for the sale, buying less after it) are ignored. | memo, ADR-005 | Stated as a limit. |
| 51 | A | Profit cannot be measured; revenue after discount is used. | memo, `improvement.md` | No costs in the data. |

## Speed, layout and maintenance

| # | Type | What | Where | Why / what breaks if wrong |
|---|---|---|---|---|
| 52 | D | Diagnosis caches one small event frame and runs 7 grouped passes over it. | `01_diagnose` | One raw read instead of one per check. |
| 53 | D | Counts during writes use Spark observations, not `count()`. | `02_build` | No second pass. |
| 54 | D | Tuning profiles are hypotheses, kept only if measured to help. Kept: 16 MB splits + 1 MB open cost (read 24 → 11 min). Rejected: 32 shuffle partitions (dedupe 5.6 → 13 min). | `tools/profiles` | ADR-003, with the Spark UI evidence. |
| 55 | D | The layout test uses the newest 6 months, 3 runs per query, and drops its copies afterwards (`--drop`). | `07` | Fits the lab disk; the slice dates are saved with the results. |
| 56 | D | An 8 MB file-size layout is included as a deliberate "bad" case. | `07` | Shows the cost of small files on the same rows. |
| 57 | D | Maintenance defaults: keep 7 days of snapshots and at least the last 5; compaction to 128 MB when 2+ files can merge. | `06` | Enough history to roll back a bad week; tags are kept regardless. |
| 58 | D | Orphans are always listed first; they are deleted only with `--delete-orphans`, and only if older than 25 hours. | `06` | A file younger than that may belong to a write still running. |
| 59 | D | `--orphans-now` (5-minute cutoff) exists only for the recovery runbook, after checking that no job is running. | `06`, runbook 4.5 | Drill 1 needs a same-day clean-up. |
| 60 | D | Single-machine job: two passes by day, orders month by month, the same rules repeated in pandas. | `09` | Memory follows one day, not two years. It is the strongest fair single-machine alternative. |
| 61 | D | Triple volume is simulated by reading files 3× with ids made unique per copy, into a separate namespace `lake.kk_x3`. | `common._read`, README Step 5 | Same row and file pressure; the real tables and the raw data are untouched. |
| 62 | A | Peak memory comes from `docker stats` once a second (and `ru_maxrss` inside job 09). | `peak_mem.ps1`, `09` | Spikes shorter than 1 s may be missed. The container kill (exit 137) is the hard evidence. |
| 63 | D | All steps of a run share one Spark session (`tools/run_steps.py`), instead of one `spark-submit` per step. | `run_pipeline.sh` | Each start and stop of Spark with Iceberg cost about 30-40 s between steps in the month runs (the gaps between one step's last timed line and the next step's first). The jobs still run on their own unchanged. |
| 64 | D | When steps share a session, each job's Spark UI evidence counts only the stages it ran itself. | `common.spark_session`, `common.ui_evidence` | Otherwise `ui_<job>.json` would include the previous jobs' stages. |
| 65 | D | One-month runs use 16 MB adaptive pieces (`run_pipeline.sh --month`); the full rebuild keeps the profile. | `run_pipeline.sh` | Spark UI, November run: adaptive execution merged the month's ~30 day-groups into 7 tasks on 4 cores (write job 45 s). Smaller pieces keep all 4 cores busy. |
| 66 | D | A one-month corrections run labels Finance's rows with 8 shuffle pieces, then restores the profile's setting. | `04 --month` | Spark UI, November run: three jobs of 200 tasks each to label 1,891 rows. |
| 67 | D | The survival test's first run generated a full-size copy (`data/scale_1`) by mistake: PowerShell passed `1.0` as `1`, which the script did not recognise as "the real history". It is a generated copy, not the raw exports, and is left in place; the script now compares the scale as a number, and the results come from the second run on the real `data/history`. | `baseline_survival.ps1` | Recorded so the extra 2.2 GB folder is explained. |
| 68 | D | The layout experiment's first run is discarded. Each timed run now builds a fresh query, and files/bytes read come from the query's scan node in the Spark UI's SQL tab. | `common.measure`, `07` | First run: warm times of 0.04–0.2 s came from reusing the same query object's shuffle output, and bytes scanned read 0 everywhere because Iceberg scans don't fill the stage input counter. |
| 69 | A | Time differences under about 1.5 s between layouts are treated as noise. | ADR-006, `runtime_report.md` | Two layouts with identical files (daily zstd 128 MB vs 8 MB) differed by 1.4 s on Q3's first run. Files and bytes read are exact and carry the decision. |
| 70 | D | Daily partitions, zstd, 128 MB target files kept after measurement. | ADR-006 | Q2 reads 3.9 MB by day vs 91.0 MB by month; snappy is 30% bigger and no faster; sorted-unpartitioned reads 15× more for Q2 and is slowest to write. The 8 MB test is inconclusive (a day is ~2.7 MB). |
| 71 | D | Housekeeping keeps the last 3 snapshots of each table plus the tagged Finance pair (`06 --keep-days 0 --keep-last 3`). | `06_maintenance.py` | The default 7-day window expired nothing because every snapshot was hours old. Keeping 3 frees about 6.0 GB and still leaves rollback points for the drills. |
| 72 | D | `04_apply_corrections` counts the lines that still need a change before the MERGE. When none do, it makes no MERGE, no new version, and leaves the `finance_before`/`finance_after` tags where they are; that run's output goes to `corrections_before_after_rerun.json`. | `04_apply_corrections.py` | Found while preparing the "run 04 twice" check: a second run would have re-tagged `finance_before` onto data that was already corrected, so the before/after comparison would have shown no difference. |
| 73 | A | 42 app order lines exported 00:00–00:12 on 1 May 2026 are moved back an hour by mistake and stay that way. | F-03, `common.clean_orders` | `open_checks.json`: each is 5–57 s after its purchase click, so they were stamped correctly; the corrected-date rule cannot tell them from real late orders in that hour. 0.0008% of lines, outside the evening sale windows. A click join inside the build for 42 lines costs more than it fixes. |
| 74 | D | Drill 1 recovery is "re-run the same command"; no rollback. Making build and corrections a single commit is recorded as a follow-up, not built. | PM-01, runbook §4.2 | The killed run committed complete tables; only Finance's corrections were missing, and the re-run restored March exactly (MATCH) in 143 s. A branch-and-publish design would close the 8½-minute gap but adds a moving part late in the lab. |
| 75 | D | The export check also reads the `event_type` column of every NEW clickstream file and stops on any word not in the known vocabulary. | `common.check_exports` | Before, an unknown word was counted and left out at write time: a renamed value ('basket_add' for 'cart_add') in a new export would have lowered cart adds silently, the exact failure drill 2 tests. Only new files are read (one column), so normal runs pay nothing; the history had 0 unknown words. Tested with a fake export file in a scratch folder: stops and names the word. |
| 76 | D | `work/tools/drill2_rehearsal.py` kept as a tool: it drops three changed copies of a real export beside the history, runs the export check, and removes them. | runbook §5, PM-02 | Lets anyone re-test the drill 2 defence in seconds without Spark doing any work and without touching the generator's files (they are only read). |
| 77 | D | Every ADR states its **cost if wrong**: what the mistake would do to Nana's numbers or time, and what guards against it. | ADR-001..006 | The brief asks for decisions defended "with the cost if wrong". |
| 78 | D | `run_pipeline.sh` writes a `PIPELINE … "status": "failed"` line (with the exit code) when any step fails or is stopped, and prints the runbook section to follow. | `run_pipeline.sh`, runbook §3a | PM-01 follow-up: a stopped run was only visible by reading the terminal. Proved 14 Dec 16:18 (exit 137 after a forced kill). |
| 79 | D | Adaptive execution stays on. Measured off vs on for one month: no time difference beyond noise; AQE turns 200 mostly empty shuffle tasks into 30 (and 1–4 on small stages); results identical. | ADR-003, `profiles/p5_final_aqe_off.conf` | Closes the "AQE not measured" gap in the tuning steps. |
| 80 | D | "Latest export wins" breaks ties on `exported_at` by export folder date, then file name. | `common.clean_orders` | Without a tie-break, two copies with the same export time could be picked differently by a full rebuild and a one-month reprocess. No tie is known in the history; the rule makes the choice deterministic either way. |
| 81 | D | Reports are written atomically (temporary file, then rename) through `save_json`; every file is opened in a `with` block. | `common.save_json`, all jobs | A job stopped mid-write can no longer leave a half-written report or cache. |
| 82 | D | `data_contract.md` states what each source and curated table promises; `tools/contract_checks.py` checks 14 rules on the curated tables (keys, allowed values, ranges, the hour fix) and fails if any row breaks one. | `data_contract.md`, `contract_checks.py` | The rules were spread across code and documents; now they are in one place and testable. Price 0.00 is allowed (FREEGIFT lines). |
| 83 | D | Scheduled runs: last month reprocessed on the **12th at 02:30**, maintenance every **Sunday at 03:30**. | `schedule/` | **The 12th is measured:** a month's orders are exported on the 2nd and the platform's late events arrive up to the 11th (F-07), so the 12th is the first day the month is complete. **Sunday and the times are judgement calls, not measurements:** maintenance rewrites files and expires versions, so it runs when nobody queries (Sunday is the quietest day for Adwoa and Finance); weekly is enough at today's volume and should become nightly once 5B appends continuously. Both run at night; Accra is UTC+0 all year, so no daylight-saving shift can skip or double a run. The monthly job runs first and an hour earlier, so when the 12th is a Sunday the 2–4 minute reprocess has finished before the orphan clean-up starts (the clean-up also only removes files older than 3 days). Half past the hour avoids the on-the-hour start of other scheduled tasks. |
| 84 | D | ~~No quarantine table~~ **Replaced by entry 88.** Rows left out were only counted with their reason; nobody could see which rows. | ADR-004 | Reconsidered after review: counting says how many, a quarantine says which ones. |
| 85 | D | Magic numbers in the order value check named (`PRICE_BAND`, `MAX_BAD_DISCOUNT_SHARE`, `ORDER_STATUSES`); one-line lambdas replaced by named functions with docstrings; tools find the jobs folder relative to themselves instead of a fixed container path. | `common.py`, jobs 03, 07, 09, 10, tools | Readability and portability findings from the hygiene check; no output changes. |
| 86 | D | Orphan clean-up proved on a real killed write: a full rebuild stopped with `pkill -9` during the events write (14 Dec, 16:49:46). | runtime report, PM-01 | A month's write window is about 20 s and was missed twice; a full rebuild writes for about 10 min and commits only at the end, so stopping it changes no table. Result: 719 orphan files, 1,643.9 MB, all removed; live table unchanged. |
| 87 | D | Every Spark job now writes to `runs.jsonl`: 01, 08 and `open_checks.py` use `time_whole_job`, which logs one line when the script ends, marked failed if it crashed. Jobs that run without Spark on purpose (09, 11, Adwoa's script) keep their own timing files. | `common.time_whole_job`, README "Where every run is logged" | One run log for every Spark job is easier to audit than "most jobs". 01 and 08 are long scripts with no single block to wrap in a `Timer`. |
| 88 | D | Rows that break a contract rule go to `lake.kk.quarantine` (reason, key, time, source file, whole row as JSON) instead of being silently filtered; Finance's rejected corrections go there too. Duplicates and superseded copies stay counted only. The build fails unless the quarantine holds exactly the rows the reconciliation counted as failed. | `common.event_problem/order_problem/quarantine`, 02, 04, ADR-004, `data_contract.md` | Prompted by the first real case: `contract_checks.py` found 583 curated events with times outside the history (15 Dec). Those rows should never have reached the table, and with only a count nobody could have looked at them. |
| 89 | D | The 583 events outside 1 Oct 2024 – 30 Sep 2026 (sessions crossing the edges, F-13) are quarantined, not written to `lake.kk.events`. | F-13, `common.event_problem` | They are real events, and the generator counts them, but they are outside the period Nana asked about. Keeping them whole in the quarantine loses nothing: curated events (107,493,310) + quarantine (583) = the generator's 107,493,893 exactly. Proved 15 Dec 08:42: build balanced, 14 of 14 contract rules pass, promotion summary unchanged to the cent. **Cost if wrong:** if Nana wanted those 25–40 minutes either side, the rule is one line in `common.py` and the rows come back with the next rebuild. |
| 90 | A | The 1,653 s rebuild on 15 Dec 07:35 is machine noise, not a result. | runtime report | Same tasks, same data, no spill, every stage about 1.9× slower; the laptop had not been restarted for days. After a restart the same code took 987 s, then 884 s. |
| 91 | D | Each build also saves its quarantined rows as `reports/quarantine_<source>_<scope>.csv`. | `common.quarantine` | The lake lives in a Docker volume and is not in the repo, so without a file a reviewer or analyst could see the count of quarantined rows but not the rows. The rows are collected once and written to both the table and the CSV, so the CSV cannot disagree with the table. |
| 92 | D | Every clean export check writes `reports/schema_report.json`: per layout (old/new events, old/new orders) the declared columns, files and rows that passed, first and last folder. | `common.check_exports` | The check only spoke when something was wrong; now a passing check leaves evidence too. Built from what the check already knows (cache and footers), so it adds no reading. |
| 93 | D | My README becomes the repository's `README.md`; the lab bundle's README is kept, unchanged, as `LAB_ENVIRONMENT.md` and linked from the top. | `README.md`, `LAB_ENVIRONMENT.md` | GitHub shows only `README.md`, and a reviewer opening the repository should land on the work, the deliverables table and how to run it, not on the generic environment guide. Nothing in the bundle's text was edited. |
| 94 | D | Superseded tools removed from the repository: `summarise.py` (it built a `MEASUREMENTS.md` page the documents no longer use) and the bash versions of the baseline scripts (`baseline_survival.sh`, `peak_mem.sh`), replaced by the PowerShell ones the documents name. The export-check cache is ignored wherever it is written. | `work/tools/`, `.gitignore` | Every file in the repository is either used or named in a document; the cache is machine state (sizes and times of files on one laptop), not evidence. |
