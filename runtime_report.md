# Runtime report: the single-machine failure, Spark, tuning, file layout and the targets

**Author:** Ekua Micah Abakah-Paintsil
Every figure comes from the files in `work/reports/` (named next to each table), produced on the pinned containers. No figure is typed from memory or estimated.

## Target
- **Full rebuild of the curated history: under 20 minutes**, measured on the lab machine (4 CPU / 6 GB Spark container).
- **One month reprocessed on its own: under 3 minutes**, without touching the other months.

The brief also asks this report to show:
1. **Why Adwoa's script fails**, with three numbers: peak memory, the largest scale that survives, and what the same work costs on Spark.
2. **The Spark run set against it**, with UI evidence: stages, shuffle, spill, skew.
3. **The tuning steps** (partitioning, shuffle settings, adaptive execution), as measured before/after rows.
4. **File layouts compared** with real file counts, file sizes, compression, bytes scanned and runtime, and the one chosen to match how Adwoa and Module 5B will query.
5. **Whether the targets held** (Results, below).

## Method
- **Hardware:** laptop = `pandas` service, **2 CPUs / 2 GB, no swap**. Spark = `spark` service, **4 CPUs / 6 GB, no swap**. Limits unchanged. Host: Intel Core i7-10510U (4 cores, 8 threads, 1.8 GHz base), 32 GB RAM, Windows with Docker Desktop on WSL2.
- **Peak memory:** `tools/peak_mem.ps1` polls `docker stats` every second during the run. The single-machine job also records its own peak (`ru_maxrss`).
- **Largest surviving scale:** `tools/baseline_survival.ps1` generates my cohort's history at 0.01, 0.02, 0.05 and 0.1 in new folders (`gen_scale.sh`), runs Adwoa's unchanged script on each and on the full history, and records exit code, time and peak memory in `reports/single_machine/baseline_survival.csv`.
- **Same work on Spark:** `10_analyst_logic_on_spark.py` is her logic line for line, mistakes included (`reports/single_machine/analyst_logic_spark.csv`). Her script only survives at 1–2% of the history, and on the full history it never prints a result, so there is nothing at full size to compare cell by cell. The port was checked against what her logic must produce: the same 43 of 74 promotions with zero views (the old event words only), which `01_diagnose.py` found independently. That is what makes the speed comparison fair.
- **UI evidence:** each Spark job saves its stage metrics through the UI's REST API (`reports/spark_ui/ui_*.json`). Event logs keep the full UI in the history server (http://localhost:18080). Screenshots: `reports/spark_ui/ui_history_all_runs.png` (the history server's list of runs on 13 Dec), `reports/spark_ui/ui_runA_stage7_events_read.png` and `reports/spark_ui/ui_runB_stage7_events_read.png` (the events read stage in run A: 24 min, 303 tasks, max task 2.4 min, 4.8 GiB spilled to disk; and in run B: 11 min, 689 tasks, max task 33 s, no spill).
- **What was timed (targets):** `run_pipeline.sh`'s own clock, from the moment the script starts (before Spark starts) to the end of its last step, so Spark start-up, the export check, every step's reads and writes and Finance's corrections are all inside the time. It is written as one `PIPELINE` line in `reports/runs.jsonl`; a run that fails writes a `failed` line instead and is not counted.
- **Runs, warm or cold, and which figure is reported (targets):** every pipeline run is cold: a new Spark session, no cached data, full rebuilds after `docker compose restart spark`. The Results table reports, per scenario, the number of runs, the median, the p95 (nearest rank; with this few runs it equals the worst) and the worst. Every run of the submitted code is counted, including the slow ones.
- **Timing (file-layout and small-file queries):** only actions are timed. Each figure is the first run plus the median of the warm runs.
- **How to reproduce:** the README's run order (steps 2 and 3) gives the exact commands; `runs.jsonl` keeps every run's time, and the Spark event logs keep each run's UI in the history server.

## Results

| Scenario | Runs | Median | p95 | Worst | Target met? |
|---|---|---|---|---|---|
| Full rebuild, submitted pipeline (validation and quarantine included) | 2 (15 Dec) | 933 s (15.6 min) | 982 s | 982 s (16.4 min) | **Yes, 2 of 2** (target 20 min) |
| Full rebuild, final code before the quarantine step was added | 3 (13 and 15 Dec) | 987 s (16.5 min) | 1,653 s | 1,653 s (27.6 min) | **2 of 3.** The miss came after the laptop had run for days without a restart: every stage was about 1.9× slower, including the read, which no setting touches; after a restart the same code took 987 s |
| One month reprocessed (2025-11 and 2026-03), final code | 8 (13, 14, 17 and 18 Dec) | 131 s (2.2 min) | 220 s | 220 s (3.7 min) | **6 of 8** (target 3 min). The two misses (206 s, 220 s) came on a busy afternoon (Results 4) |
| Full rebuild at ×3 volume (stretch, not a target) | 1 (13 Dec) | 2,684 s (44.7 min) | 2,684 s | 2,684 s | No: about 2.9× the ×1 time on the same 4 cores |

Source: the `PIPELINE` lines in `reports/runs.jsonl`. Every month reprocess equals the full rebuild (MATCH), and reprocessing 2026-03 left the other 23 months of every table it rewrites unchanged (UNCHANGED). The runs behind each row, with what changed between them, are in Results 4.

## Results 1: why the laptop dies

| Data | Engine | Exit | Time | Peak memory | Machine |
|---|---|---|---|---|---|
| scale 0.01 (1.07M events) | Adwoa's script | **0** | 55 s | 618 MiB | 2 CPU / 2 GB |
| scale 0.02 (2.17M events) | Adwoa's script | **0** | 53 s | 1,014 MiB (1,340 MiB in an earlier run) | 2 CPU / 2 GB |
| scale 0.05 | Adwoa's script | **137** (killed while still reading the event files) | 45 s | 1,613 MiB sampled | 2 CPU / 2 GB |
| scale 0.1 | Adwoa's script | **137** (same) | 41 s | 690 MiB sampled (killed between two samples) | 2 CPU / 2 GB |
| full history (107.9M events) | Adwoa's script | **137** (same) | 35 s | 1,815 MiB sampled | 2 CPU / 2 GB |
| full history | same logic on Spark | **0** | **69.8 s** | ≤ 6 GB (`reports/spark_ui/ui_10_analyst_spark.json`) | 4 CPU / 6 GB |

Source: `reports/single_machine/baseline_survival.csv` and `reports/single_machine/baseline_*.log` (two runs; the second, with the fixed script, is the one in the table). Peak memory is sampled once a second by `docker stats`, so a run killed between two samples shows less than 2 GB; exit code 137 is the definite signal.

**The three numbers in one sentence:** on the 2 CPU / 2 GB laptop, Adwoa's script is killed (exit 137) on the full history; the largest history it survives is **2% (2.17M events)**; the identical logic on Spark (4 CPU / 6 GB) finishes the full history in **69.8 s** (`10_analyst_logic_on_spark.py`), and reproduces her report's main error: **43 of 74 promotions show zero views**, exactly what the diagnosis found.

**How it dies, from the logs:** every killed run prints `reading … files from …/clickstream` and nothing more. It never reaches the order files or the first promotion: the process is killed **while loading the events into memory**, before any analysis starts. Memory at 2% is about 1.0–1.3 GiB for 2.17M events, roughly 500–650 bytes per event, so the full history would need roughly **50–65 GB** on that approach, 25–30 times the laptop.

**Why it dies (read from the code, confirmed by the numbers):**
- `load_folder` reads **every** file and concatenates them **before** filtering. Peak memory therefore grows with the whole history, not with what the answer needs: about 1.0–1.3 GiB already at 2% of it.
- Each row is held as Python objects (strings for ids, types and cities), several times larger than on disk. Then `merge` with products makes a **second full copy**, and `pd.concat` briefly holds the pieces **and** the result.
- Inside the loop, each of the 74 promotions scans all rows again. That is slow, but it is not what kills the script. Memory is.

**What the failure does NOT prove:** that a cluster is needed. The same machine survives once the job stops loading everything at once (Results 3).

## Results 2: what Spark does differently (UI evidence)

| Job | Stages | Tasks | Input read | Shuffle write | Spill (memory / disk) | Slowest stage: median task vs max task |
|---|---|---|---|---|---|---|
| `10_analyst_logic_on_spark` (full), 69.8 s | 12 | 771 | 23.6 MiB as the UI reports it (only 3 columns of the events are read) | 3.3 MiB in total | none | stage 5 (303 tasks, the events read): 188 ms vs 7.8 s; 176 s of task time |
| `02_build`, defaults (run A), slowest stage 7 | | | | | 13.7 GiB / 4.8 GiB | 0.7 s vs 2.4 min (the max task read 5.3M rows); stage took 24 min, 38 min of task time |
| `02_build`, split fix (run B), read stage | | | | | none | max task 33 s; stage took 11 min, 45 min of task time |
| `02_build`, one shuffle (run C) | | | | 7.7 GiB (read stage) | none | write stage: 165 tasks, 14 min, 54 min of task time, CPU-bound in the sort-based dedupe |

Source: `reports/spark_ui/ui_10_analyst_spark.json`, `reports/spark_ui/ui_02_build_full.json`, history-server screenshots.

What to read from it:
- **Spark never holds the whole history.** Each task reads one split and passes on only partial results. Her logic on Spark moved 3.3 MiB between tasks in total and spilled nothing: each task keeps only running counts per promotion. Her script on the same history tried to load every event into memory and was killed at the 2 GB limit 35 s in, still loading the clickstream; even a 2% copy peaked at 1,014 MiB.
- **Spill** is expected only where every copy of an `event_id` must meet (removing duplicates). Tuning targets this stage (ADR-003): 13.7 GiB in memory and 4.8 GiB on disk in run A, none from run B on.
- **Skew:** in the slowest stage of run A, median task 0.7 s vs max 2.4 min. The cause was in the reading, not the data: the legacy export files are about 32 MB each with 2 row groups, and the default 128 MB split packed 3–4 of them into one task, while 34 KB micro-batch files made tasks of almost nothing. Smaller splits (16 MB, run B) cut the max task to 33 s. The 13.5% product is not a skew source because no shuffle is keyed on product.
- **Stage boundaries = shuffles:** removing duplicate events (one), keeping the latest export per order line (one), the hourly group-by in the mart. Joins with products never shuffle: the table is broadcast.

## Results 3: the single-machine alternative, actually run

| Volume | Engine | Time | Peak memory | Machine | Same answers as Spark? |
|---|---|---|---|---|---|
| ×1 | `09_single_machine.py` | **321 s (5.4 min)** | **1,715 MB** (84% of the 2 GB limit) | 2 CPU / 2 GB | **IDENTICAL** on all 74 promotions × 5 metrics (`engine_comparison.json`) |
| ×3 | `09_single_machine.py` | **killed, exit 137, after about 18 min** | over 2 GB | 2 CPU / 2 GB | n/a |
| ×1 | Spark pipeline, final | 936 s (15.6 min), building the full curated history | ≤ 6 GB | 4 CPU / 6 GB | reference |
| ×3 | Spark pipeline, final | **2,684 s (44.7 min)**, finished | ≤ 6 GB | 4 CPU / 6 GB | results scale exactly as expected (below) |

**Spark at ×3 checks out to the cent.** Every file was read three times with ids made unique per copy; Finance's corrections match only the first copy. So FS2603A must show 3 × 4,378 = 13,134 lines, and a discount of one corrected copy plus two uncorrected: 613,486.30 + 2 × 306,360.49 = **1,226,207.28**, which is what the run reported. Net revenue 1,840,417.08 + 2 × 2,147,542.89 = **6,135,502.86**, also exact. Pending window lines 3 × 46,660 = 139,980, exact. Results are in `reports/x3/`, tables in `lake.kk_x3`. The reconciliation is exactly three times the real one: 323,770,164 raw event rows, 1,288,485 re-sent duplicates removed (= 3 × 429,495, matching the expected line), 322,481,679 written; 15,930,870 raw order lines, 662,433 second copies, 15,268,437 written.

**Time grows with the data, nothing breaks:** 936 s → 2,684 s for 3× the rows (2.9×). On the same 4 cores the full rebuild at ×3 takes 45 min, over the 20-minute target; meeting it at ×3 needs about 3× the cores (Spark spreads the same tasks over them; no code change), or relying on the one-month reprocess, which touches 1/24 of the data, for routine updates.

Sources: `single_machine_x1.json`, the terminal output and `$LASTEXITCODE` for ×3 (a killed process writes no result file), `engine_comparison.json`.

**What this shows.** My expectation was that memory would stay flat from ×1 to ×3, because the job holds one day at a time. It did not: pass 1 (one input file at a time) is unaffected, but pass 2 holds a whole **day** and the order step a whole **month**, and at ×3 each of those is three times bigger. Starting from 84% of the limit at ×1, the job could not absorb that. So a well-written single-machine job is enough **today**, with little headroom, and is **not** enough for the growth the brief asks about.

**Not a like-for-like race at ×1.** Job 09 reads 4 event columns and produces only the 74 promotions' numbers. The Spark pipeline builds the whole curated history (all columns, daily Iceberg tables), reconciles every row, applies Finance's corrections with tagged before/after versions, and supports a one-month reprocess. On the same narrow task (Adwoa's logic), Spark took 69.8 s.

## Results 4: the pipeline, the targets and the tuning

### What the pipeline is (simple terms)

```
raw exports ──02 build──► events, order_lines ──05 change (once)──► ──04 Finance fixes──► ──03 report──► hourly_category, promo_results
   (checked first:           (one shape, duplicates                    (metadata only)       (one MERGE,          (the answer)
    layout + values)          removed, gateway hour fixed)                                    tagged)
```

| Requirement from the brief | Where it is met | Evidence |
|---|---|---|
| Rebuilds end to end from the exports and `.env` | `tools/run_pipeline.sh` runs 02→05→04→03 and stops at the first failure | Full rebuild into empty tables: 936 s (15.6 min), run E, 2026-12-13 19:37–19:52 UTC (`runs.jsonl`). Latest, with the quarantine and contract rules: **884 s (14.7 min)**, 2026-12-15 08:42–08:56 UTC (events 536.7 s, quarantine pass 39.2 s). Final code, which also writes the quarantine CSVs and `schema_report.json`: **982 s (16.4 min)**, 2026-12-15 09:29 UTC (events 628.8 s, quarantine pass 42.7 s), with every count and answer identical to the 08:42 run. Earlier that morning (07:35), the code before the quarantine step took 1,653 s on a laptop that had run for days without a restart: every stage was about 1.9× slower with the same tasks, data and no spill (`ui_02_build_full.json`), and the same code after a restart took 987 s. Recorded as the machine's noise, not a result |
| Explicit schemas on every source | `common.py`: 2 clickstream, 2 order, products, promotions and corrections schemas. No inference anywhere | `grep inferSchema work/jobs` finds nothing |
| Built-in functions only on the hot path | No `udf` or `pandas_udf` in `work/jobs`. Mapping words uses `create_map`; times use `date_trunc` and intervals | `grep -n udf work/jobs/*.py` finds nothing |
| Single month = full rebuild | `08_verify_month.py`: row count + order-independent checksum of every column, per table | `reports/verification/month_fingerprints.json`: 2025-11 MATCH (4,670,547 / 220,811 / 3,600), 2026-03 MATCH (4,951,418 / 233,853 / 3,720) |
| A month's reprocess leaves the other months untouched | `check_other_months.py`: the same fingerprint for every other month of `events`, `order_lines` and `hourly_category`, before and after reprocessing 2026-03 (17 Dec) | `reports/verification/other_months_2026-03.json`: **UNCHANGED**, 23 other months in each of the three tables, none changed |
| Every raw row accounted for | `lake.kk.reconciliation`, written each run; the job fails if it does not balance | Data findings, Reconciliation table |

Why a month is hard to reprocess (and how it is done): a month's events can sit in later folders (late arrival, F-07), and November 2025's orders sit in two exports (F-02). So `--month` reads every folder that can hold the month, filters on the event's **own** time, removes duplicates the same way as the full rebuild, and replaces only that month's rows in one commit (ADR-002).

### How the pipeline runs were timed
- **Hardware:** the Spark container, 4 CPUs / 6 GB, no swap (`docker-compose.yml`, unchanged). Spark 4.1 in local mode with Iceberg 1.11. The host machine is an Intel Core i7-10510U laptop (4 cores, 8 threads, 1.8 GHz base) with 32 GB RAM, running Windows with Docker Desktop on WSL2, and the data and warehouse live in Docker volumes, not bind mounts.
- **What was timed:** `run_pipeline.sh`, from the start of the first `spark-submit` to the end of the last. That includes JVM start-up, the guards, all four steps and every commit (`reports/runs.jsonl`, job `PIPELINE`).
- **Runs:** after `docker compose restart spark`, run 1 is **cold** and runs 2–3 are **warm**. The warm median is reported, plus the worst.
- **To reproduce:** `docker compose restart spark`, then `bench.sh 3 <profile>` and `bench.sh 3 <profile> 2026-03`. Each run adds a PIPELINE line to `reports/runs.jsonl`.

### Did the 20-minute and 3-minute targets hold?

Every run below is one cold run after `docker compose restart spark` (full rebuilds) or straight after the previous step (months), on the pinned 4 CPU / 6 GB container. Source: the `PIPELINE` lines in `reports/runs.jsonl` and the terminal output.

| Scenario | What the code and settings were | Time | Target | Met? |
|---|---|---|---|---|
| Full rebuild, run A | Spark defaults, first design | about 41 min (steps summed; the run stopped at 04) | 20 min | No |
| Full rebuild, run B | split fix + 32 shuffle pieces | 2,540 s (42.3 min) | 20 min | No |
| Full rebuild, run C | + one shuffle instead of two | 1,498 s (25.0 min) | 20 min | No |
| **Full rebuild, run D** | **+ whole-row duplicate removal (no sort)** | **1,071 s (17.9 min)** | 20 min | **Yes** |
| **Full rebuild, final code** | **+ all steps in one Spark session (before the validation step was added)** | **936 s (15.6 min)** | 20 min | **Yes** |
| **Full rebuild, submitted code** | **+ validation rules and quarantine (one extra read of 39 s, only because 583 events failed)** | **884 s (14.7 min)**, 15 Dec 08:42; 982 s (16.4 min) at 09:29 with the CSVs and schema report, same answers | 20 min | **Yes** |
| One month 2025-11, first try | one session per step; corrections checked against the whole table | 360 s (6.0 min) | 3 min | No |
| One month 2025-11 | + month-scoped corrections, one Spark session | 222 s (3.7 min) | 3 min | No |
| **One month 2025-11** | **+ month-sized shuffle pieces, no start-up web call** | **111 s (1.9 min)** | 3 min | **Yes** |
| **One month 2026-03** (the month Finance corrected) | same | **129 s (2.2 min)** | 3 min | **Yes** |
| One month 2026-03, later runs on 14 Dec | same code | 133 s (drill 1's first attempt, 08:51, which finished before the kill); 143 s (drill recovery, 09:23); 206 s and 220 s (afternoon; 206 s straight after a container restart) | 3 min | **Met 2 of 4 times that day; 6 of 8 over all the final-code month runs** (13, 14, 17 and 18 Dec). The two misses (3.4 and 3.7 min) came in the afternoon when the whole machine was slower: in the same runs the read stage, which no setting touches, was up to 68% slower (`ui_02_build_2026-03_aqe_on.json`). Honest summary: under 3 minutes on a quiet machine, up to about 3.7 minutes on a busy one. |
| One month 2026-03, 17 Dec 08:09 | same code; lab 5B's containers stopped and Spark restarted first, nothing else heavy running | **110 s (1.8 min)** | 3 min | **Yes.** The fastest one-month run so far; with a quiet machine the month fits comfortably. |
| One month 2026-03, 18 Dec | the same steps after the review fixes (writer lock, failing step named, money written as numbers, month note in the reconciliation) | **111 s (1.9 min)** | 3 min | **Yes.** `08_verify_month.py`: MATCH with the full rebuild; the engine comparison still IDENTICAL. |
| Full rebuild at ×3 volume | final code | 2,684 s (44.7 min) | 20 min (stretch) | No: about 2.9× the ×1 time on the same 4 cores |

**Every month reprocess equals the full rebuild** (`08_verify_month.py`, row counts plus a checksum of every value, per table): 2025-11 MATCH, 2026-03 MATCH, on every attempt above.


### Tuning steps, one change at a time

| Step | Hypothesis, written before the run | Before | After | Change | Held? |
|---|---|---|---|---|---|
| A → B (16 MB splits + 32 shuffle partitions; also monthly → daily layout) | Smaller splits break up the 3–4 legacy files per task; fewer partitions cut overhead | events step 2,021.8 s | 1,868.2 s | −8% | Partly. Splits held (read max task 2.4 min → 33 s, spill gone). 32 partitions slowed dedupe from 5.6 to 13 min and was rejected (profile p2). Three things changed at once: my sequencing error, recorded in the decisions log. |
| B → C (one shuffle: repartition by day, dedupe inside it) | Two shuffles of the full clickstream are one too many | 1,868.2 s | 1,033.2 s | −45% | Yes. Read stage 11 → 3.2 min. |
| C → D (whole-row dedupe instead of a subset of columns) | The subset dedupe becomes a sort-based aggregate with two full sorts; whole-row uses a hash aggregate | 1,033.2 s | 597.8 s | −42% | Yes. Same 429,495 duplicates removed, promotion CSV identical. |
| D → E (all steps in one Spark session) | Starting Spark once instead of four times saves start-up and lets later steps reuse cached metadata | pipeline 1,071 s | 936 s | −13% | Yes. Events step unchanged (610.7 s); the gain is in the other steps. |
| AQE on → off (`p4_final` → `p5_final_aqe_off`, one month: 2026-03, cold start each) | AQE is already merging the mostly-empty shuffle partitions; turning it off will be slower | AQE on: 206 s (and 143 s, 220 s in two other runs) | AQE off: 194 s | inside the noise | **No measurable time effect at one month's size.** UI (`ui_02_build_2026-03_aqe_on/off.json`): with AQE the dedupe-and-write ran as **30 tasks** and the small stages as 1–4; without it, **200 tasks** each, most empty (median task 17 ms, because March has 31 days). Results identical (`08_verify_month`: MATCH). The read stage, which AQE cannot touch, differed by 68% between the two runs (126 s vs 75 s of task time), which is the machine's noise. Kept on: it removes about 170 empty tasks per shuffle at no cost, and matters more as months grow. |

Rows that did not help stay in the table: the 32 shuffle partitions in A → B made the dedupe slower and were rejected, and turning AQE off gained nothing.


### Where the final rebuild spends its time, and what would cut it next
Full rebuild at the end of tuning, run E: 936 s (`runs.jsonl`, 2026-12-13 19:37–19:52). The submitted pipeline, with the validation step added later, took 884 s and 982 s (Results).

| Step | Time | Share |
|---|---|---|
| Events: read, clean, remove duplicates, write 107M rows | 610.7 s | 65% |
| Hourly report (03): reads the events again for hour × category totals | 131.2 s | 14% |
| Order lines | 57.0 s | 6% |
| Finance corrections (classify 20.0 s + MERGE 9.5 s) | 29.5 s | 3% |
| Promotion results | 8.0 s | 1% |
| Export check, change request, Spark start-up and commits | about 100 s | 11% |

Inside the events step (run D, history server): the read job took 3.1 min (689 tasks: large legacy files plus 8,843 platform files of 34 KB, where opening each file costs more than its data); the dedupe-and-write job took 6.6 min (165 tasks), **CPU-bound** (all 4 cores busy, no spill). That stage is now the largest single block.

Not built, in order of value:
1. **Incremental instead of full rebuilds.** New days and fixes go through the one-month reprocess (about 2 min); a full rebuild is only needed after a rule change.
2. **Hourly totals from the rows just written,** or only for the days that changed, instead of re-reading 107M events (most of the 131 s).
3. **More cores** for the CPU-bound dedupe-and-write stage: with no spill, time falls roughly with the cores added (the same advice as ADR-001 at triple volume).
4. **A one-time packed staging copy of the 8,843 tiny raw files** (the raw files themselves must not change). Saves the opening cost on every rebuild, at the price of extra disk and one more copy to keep in step.
5. Rejected: **skipping dedupe outside the re-sent days (9–13 Feb 2026).** It saves CPU, but a future re-send on other days would slip through, and the whole-row dedupe is already cheap.

## Results 5: file layout (Evaluate)

`07_layout_experiment.py` uses the same rows each time (events from 2026-04-01 to 2026-10-01, 31,599,681 rows), with only the layout changed. Source: `reports/layout/layout_experiment.json`.

How it is measured:
- Times are the first run and the median of the other two. Each run builds a fresh query, so no run reuses the previous run's shuffle output.
- Files and MB read come from the scan node of each query in the Spark UI's SQL tab. Iceberg reports "number of result data files", "number of skipped data files" and "total data file size (bytes)" there.
- Stage input bytes were not used: Iceberg scans report 0 in that counter, which the first run of the experiment showed.

| Layout | Files | Size on disk | Q1: last 90 days by day × category | Q2: one 2-hour promotion window (FS2609C) | Q3: whole slice |
|---|---|---|---|---|---|
| monthly, zstd | 8 | 527.8 MB | 4.10 / 2.53 s · 272.6 MB | 1.00 / 0.68 s · 91.0 MB | 2.32 / 1.90 s · 527.8 MB |
| daily, zstd, 128 MB files | 184 | 498.6 MB | 2.15 / 2.09 s · 253.3 MB | **0.12 / 0.16 s · 3.9 MB** | 3.09 / 2.58 s · 498.6 MB |
| daily, zstd, 8 MB files (file-size test) | 184 | 498.6 MB | 2.12 / 1.78 s · 253.3 MB | 0.13 / 0.12 s · 3.9 MB | 1.68 / 2.42 s · 498.6 MB |
| daily, snappy | 184 | 649.9 MB | 2.23 / 1.70 s · 331.2 MB | 0.11 / 0.11 s · 5.4 MB | 2.11 / 2.71 s · 649.9 MB |
| not partitioned, sorted by time, zstd | 8 | 427.9 MB | 3.63 / 1.81 s · 249.0 MB | 0.62 / 0.37 s · 59.7 MB | 1.14 / 1.59 s · 427.9 MB |

The two "daily, zstd" rows hold identical files: every daily file is about 2.7 MB, under both size limits. Their Q3 first runs still differ by 1.4 s, which sets the noise band. Time differences under about 1.5 s are not evidence; the files and MB read are exact.

| Small files (micro-batch days 2025-07-13 to 2025-10-13) | Files | Avg size | First run / median of the rest | Files read | MB read |
|---|---|---|---|---|---|
| raw folders, as delivered | 8,843 | 34.4 KB | 15.53 / 7.33 s | 8,843 | 311.7 |
| curated table, same days | 93 (639 skipped) | 2.1 MB | 1.15 / 1.08 s | 93 | 198.4 |

| Housekeeping, 18 Dec 2026 (`06_maintenance.py --keep-days 0 --keep-last 3`, `reports/maintenance/maintenance_2026-12-18_1024.json`) | Before | After |
|---|---|---|
| events: live data files / average size | 730 / 2.29 MB | 730 / 2.29 MB |
| order_lines: live data files / average size | 728 / 0.14 MB | 728 / 0.14 MB |
| snapshots kept (tags protect the Finance pair) | events 19, order_lines 29, hourly_category 16 | 3, 3, 3 |
| events: files / MB on disk | 4,724 / 10,666.0 | 803 / 1,752.0 |
| order_lines: files / MB on disk | 4,076 / 553.9 | 826 / 105.0 |
| hourly_category: files / MB on disk | 233 / 16.0 | 62 / 2.9 |
| orphan files on disk (left by a killed write) | 0 | 0 |

**Orphan clean-up with a real effect (14 Dec 2026):** a full rebuild was stopped with `pkill -9` at 16:49:46, during the events write. Nothing commits until the end of that step, so the table did not change: its newest snapshot stayed at 16:35:34 and it still held 107,493,893 rows. The killed write had left files that no version points to. `06_maintenance.py --delete-orphans --orphans-now` then found and removed them (`reports/maintenance/maintenance_2026-12-14_1820.json`):

| events | Before clean-up | After |
|---|---|---|
| orphan files found | 719 | 0 |
| files / MB on disk | 2,468 / 5,538.9 | 1,749 / 3,895.0 |
| live files / MB (what queries read) | 732 / 1,672.8 | 732 / 1,672.8 |

1,643.9 MB of half-written data was removed, and the live table was untouched. `order_lines` and `hourly_category` had 0 orphans: the run never reached them.

What the housekeeping shows:
- **Expiry freed about 9.4 GB** (8,914.0 + 448.9 + 13.1 MB) by forgetting old versions, built up over the rebuilds, drills and reprocesses since 14 Dec. The live data did not change: the same files, the same sizes. Each table took 6–14 s.
- **Compaction had nothing to do on the curated tables.** Each daily partition already holds one file, so there was nothing to merge. Events average 2.29 MB per file because a day of events is that small, not because of fragmentation. Compaction becomes useful when frequent appends, such as a live feed, add many small files to the same day.

**Compaction with a real effect (17 Dec 2026, `tools/compaction_demo.py`):** to show what compaction does to a table made of small files, a throwaway table (`lake.kk_scratch.events_microbatch`) was built from the micro-batch days (14 Jul – 13 Oct 2025) exactly as the files arrived: one data file per source file and day. The same compaction call as `06_maintenance.py` was then run on it, and the table was measured and queried before and after ("events per day and type" over the whole period, 3 runs each). The real tables were not touched, and the scratch table was dropped afterwards. Source: `reports/maintenance/compaction_demo.json`.

| events_microbatch (12,578,600 rows) | Before compaction | After |
|---|---|---|
| data files | 10,939 | 93 (one per day) |
| average file size | 25.8 KB | 2,021.5 KB |
| query, first run | 31.69 s | 2.21 s |
| query, median of the warm runs | 20.78 s | 2.06 s |
| rows and row fingerprint | 12,578,600 | identical (`rows_unchanged: true`) |

Compaction took 37.0 s and merged 10,939 files into 93, and the same question became about 10 times faster, with every row unchanged. Building the small-file table took 223.1 s, which is itself the cost of writing many tiny files. A film was playing on the laptop during this run, so the absolute times may be slightly high; the before and after ran under the same conditions.
- **After expiry, events use only about 5% more than their live size on disk** (1,752.0 vs 1,672.8 MB). The 3 kept snapshots share almost all their files with the current version; the extra is the price of keeping rollback points, and it is a deliberate choice.
- A first run with the default `--keep-days 7` expired nothing, because every snapshot was less than a day old. That run is why the second used `--keep-days 0`.

**Chosen layout and why:** daily partitions (the mid-lab request), zstd, about 128 MB target files, and compaction after every rebuild (ADR-006). The table confirms it:
- **It matches how Adwoa will query.** Her new habit, the last 90 days by day and by category, touches only the newest days: 2.15 s against 4.10 s by month on the first run. Q2 (one promotion window) reads one day: 3.9 MB against 91.0 MB by month, 23 times less.
- **Zstd over snappy:** snappy is 30% bigger on disk (649.9 vs 498.6 MB) and no faster.
- **Not sorted and unpartitioned:** smallest and fastest for a whole scan, but Q2 reads 15 times more than by day (59.7 vs 3.9 MB). It was also the slowest to write (154.6 s against 96.2 s by day), and continuous appends would break the sort.
- **It matches how Module 5B would read it.** A live pipeline reading this history wants recent days by day and category, which daily partitions serve. If it also appends events, daily partitions add to today without touching history, and compaction folds the small files. (Lab 5B, as built, keeps its live figures in PostgreSQL and has not yet needed to read or write here.)
- **The trade-off:** at today's volume, a day of order lines is small, so daily partitions mean more, smaller files. Q3 (a whole-history scan) reads 184 files instead of 8. At this volume the time difference stays inside the noise band (2.58 s vs 1.90 s median), so the cost is not measurable yet. Compaction keeps it bounded. If whole-history queries became the main use, monthly would win.

## Before / after

The main measured changes, each from a real run (details and sources in Results 2–5 and ADR-003).

| Query / stage | Before | After | Change |
|---|---|---|---|
| Events read stage (stage 7): run A (defaults) → run C (16 MB splits) | 24 min, slowest task 2.4 min, 4.8 GiB spilled to disk | 3.2 min, slowest task 13 s, no spill | −87% time |
| Duplicate removal and write: by `event_id` (sort, run C) → whole rows (hash, run D) | 14 min write stage | 6.6 min | −53% |
| Events step of the build: run A → run E (final code) | 2,021.8 s | 610.7 s | −70% |
| Full pipeline: run A → run E | about 41 min (steps summed) | 936 s (15.6 min) | −62% |
| One month, 2025-11: first design → month-sized shuffle pieces, one session | 360 s | 111 s | −69% |
| Adaptive execution off → on (one month, 2026-03): tasks in the dedupe-and-write stage | 200 | 30 | −85% tasks; time inside the noise (194 s off, 143–220 s on) |
| One promotion window (Q2): monthly → daily partitions | 91.0 MB read, 1.00 s first run | 3.9 MB read, 0.12 s | −96% data, −88% time |
| Compression on the daily layout: snappy → zstd | 649.9 MB | 498.6 MB | −23% size, no slower to read |
| The 8,843-tiny-file days: raw folders → curated table (first run) | 15.53 s, 8,843 files | 1.15 s, 93 files | −93% |
| `events` on disk: snapshot expiry | 10,666.0 MB | 1,752.0 MB | −84% (live data unchanged) |
| Small-file table (micro-batch days): compaction, query "events per day and type", first run | 10,939 files of 25.8 KB, 31.69 s | 93 files of 2,021.5 KB, 2.21 s | −99% files, −93% time |
| `events` on disk: orphan clean-up after a killed rebuild | 5,538.9 MB (719 orphan files) | 3,895.0 MB (0) | −30% (live data unchanged) |

## Caveats
- The layout experiment uses a slice (2026-04-01 to 2026-10-01) to stay inside the lab's disk space. The slice is stated in `layout_experiment.json`.
- The first layout run's warm times (0.04–0.2 s) and its bytes scanned (0 everywhere) were measurement faults: re-running the same query object reused its shuffle output, and Iceberg scans don't fill the stage input counter. The code was fixed (fresh query per run, scan metrics from the SQL tab) and only the second run's figures are reported.
- Peak memory from `docker stats` is sampled once a second, so a spike shorter than a second can be missed. The kernel's exit 137 is the definitive signal.
- "Cold" means a new JVM and a fresh Spark session. Docker Desktop does not let me drop the host's file cache, so it may still be warm.
- The ×3 Spark run reads every file three times, with ids made unique per copy: the same data shape at triple the volume.
