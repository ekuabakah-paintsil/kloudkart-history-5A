# Lab 05A: Two Years of Kloud Kart History

**Author:** Ekua Micah Abakah-Paintsil

**Module:** DE05 Big Data and Processing Foundations, part A. Part B, the live shopper feed on the same engine, is [kloudkart-streaming-5B](https://github.com/ekuabakah-paintsil/kloudkart-streaming-5B).

**Client:** Nana Adjei (Kloud Kart). 

**Analyst:** Adwoa.

**The question:** what did two years of promotions actually do, and does answering it need a cluster?

> This file covers **my work** and how to run it. The lab bundle's own README, unchanged apart from its name, is [`LAB_ENVIRONMENT.md`](LAB_ENVIRONMENT.md): ports, volumes, generating the history and resetting. Read that one first.

**Contents:** [What is where](#what-is-where) · [Querying the history (for Adwoa)](#querying-the-history-for-adwoa) · [Versions and dependencies](#versions-and-dependencies) · [Rules this work keeps](#rules-this-work-keeps) · [Where every run is logged](#where-every-run-is-logged) · [How efficiency is built into every job](#how-efficiency-is-built-into-every-job) · [Job contract](#job-contract) · [Run order](#run-order) (steps 0–9) · [Drills](#drills) · [Scheduled runs](#scheduled-runs) · [Use of AI](#use-of-ai)

## What is where

```
README.md                    this file
LAB_ENVIRONMENT.md           the lab bundle's README, unchanged apart from its name (GitHub shows only README.md)
docker-compose.yml, spark-defaults.conf, generate_history.py, analyst_promo_report.py
                             the lab bundle, unchanged
.env.example, .gitignore     added: a template for .env (no values), and .env kept out of git
.gitattributes               added: Unix line endings on scripts run in the container, also on Windows clones

data_findings.md             Deliverable 1: the data diagnosis
data_contract.md             what every source and curated table must look like, and what happens on a break
                             (rows that break a rule go to lake.kk.quarantine, with their reason)
decisions/                   Deliverable 3: ADR-001..006, plus DECISIONS-AND-ASSUMPTIONS.md (every smaller choice)
runtime_report.md            Deliverable 4: measurements and Spark UI evidence
client_memo.md               Deliverable 5: one page for Nana, no tool names
improvement.md               Deliverable 6: one improvement beyond the brief
runbooks/recovery.md         did a run finish, recover a failed run, re-run one month, roll back
postmortems/                 PM-01 (job stopped mid-run) and PM-02 (changed export): both drills run by me before submission
schedule/                    monthly reprocess and weekly maintenance, for Windows Task Scheduler and for cron

work/
  explore_data.ipynb         where each problem was first found by hand, on the small dev sample (`data/dev`), so its
                             counts are smaller than the full-history figures in data_findings.md (localhost:8888)
  jobs/
    common.py                schemas, cleaning rules, export checks, table writer, evidence helpers
    01_diagnose.py           counts every data problem (reads raw, writes only a report)
    02_build_curated.py      raw -> lake.kk.events and lake.kk.order_lines, with reconciliation; --month YYYY-MM
    03_marts_and_report.py   hourly mart, then each promotion against ordinary weeks -> lake.kk.promo_results
    04_apply_corrections.py  Finance's file: label every row, one MERGE, tag before/after, compare both versions
    05_change_request.py     mid-lab change: new column + daily partitions, metadata only, proved
    06_maintenance.py        compaction, manifest rewrite, snapshot expiry, orphan clean-up, measured before/after
    07_layout_experiment.py  partitioning, file size, compression and small files, measured
    08_verify_month.py       proves a one-month reprocess equals the full rebuild
    09_single_machine.py     the single-machine alternative, actually run on the 2 GB "laptop"
    10_analyst_logic_on_spark.py  Adwoa's exact logic on Spark (fair speed comparison)
    11_breakeven_margin.py   the improvement: break-even margin per promotion
  tools/
    run_pipeline.sh          the whole pipeline in order, timed (full or --month)
    run_steps.py             runs the pipeline's steps inside one Spark session (used by run_pipeline.sh)
    bench.sh                 the pipeline N times with one tuning profile
    profiles/*.conf          tuning profiles, one change each
    gen_scale.sh             a smaller copy of your history in a NEW folder (survival test)
    baseline_survival.ps1    Adwoa's script on the 2 GB laptop at growing sizes
    check_other_months.py    proves a one-month reprocess leaves every other month untouched
    compaction_demo.py       compaction on a scratch table of small files, measured before/after
    peak_mem.ps1             peak memory of a container, from docker stats
    compare_engines.py       do Spark and the single-machine job agree, promotion by promotion?
    open_checks.py           answers the open checks in data_findings.md (reads only)
    drill2_rehearsal.py      re-tests the changed-export defence with three fake exports, then removes them
    contract_checks.py       checks the curated tables keep every rule in data_contract.md (reads only)
  reports/                   every job's evidence, grouped by topic (work/reports/README.md lists each file)
    runs.jsonl               one line per timed step of every run
    diagnosis/  reconciliation/  data_quality/  corrections/  promotions/
    single_machine/  spark_ui/  layout/  maintenance/  verification/
    x3/                      the triple-volume run, same folders
```

| # | Deliverable (brief) | Where |
|---|---|---|
| 1 | Data findings | `data_findings.md` |
| 2 | Working pipeline: rebuild end to end, single-month reprocess command, promotion-performance table, maintenance job | `work/tools/run_pipeline.sh`, `work/jobs/02`–`06` |
| 3 | 4–6 decision records | `decisions/ADR-001` … `ADR-006`, plus `decisions/DECISIONS-AND-ASSUMPTIONS.md` |
| 4 | Runtime report | `runtime_report.md` |
| 5 | One-page memo to Nana | `client_memo.md` |
| 6 | One improvement | `improvement.md`, `work/jobs/11_breakeven_margin.py` |
| – | Recovery runbook | `runbooks/recovery.md` |
| – | Post-mortems for the two drills | `postmortems/` |
| – | Data contract and its checks | `data_contract.md`, `work/tools/contract_checks.py` |
| – | Scheduled runs | `schedule/` |
| – | Clean-clone test: a fresh clone rebuilt from this README reproduced every result | `work/reports/verification/clean_clone_test.md` |

## Querying the history (for Adwoa)
The curated history is a set of Iceberg tables in `lake.kk`, queried with ordinary SQL. Open a SQL prompt (the `lake` catalog is already configured):
```powershell
docker compose exec spark spark-sql
```

| Table | One row per | Notes |
|---|---|---|
| `lake.kk.events` | shopper event (view, search, cart add, wishlist, purchase) | duplicates removed, event words unified in `event_type` (the original in `event_type_raw`), times in UTC |
| `lake.kk.order_lines` | order line | the latest export of each line, app order times fixed (`ts_corrected`), Finance's corrections applied (`correction_reason`) |
| `lake.kk.hourly_category` | hour and category | views, cart adds, purchases, orders, gross, discount and net revenue, also without the reseller |
| `lake.kk.promo_results` | promotion | each measure inside the window, its baseline on comparable ordinary days, and the lift |
| `lake.kk.promotions`, `lake.kk.products` | promotion, product | the reference lists |
| `lake.kk.quarantine` | row kept out of the tables | the rule it broke, its key and the original row |
| `lake.kk.reconciliation` | run and stage | the row counts every build checks |

Revenue counts only `delivered` and `pending` lines; cancelled and returned lines earn nothing. Pending lines count as sold, so the lifts include them; `promo_summary.json` reports how many fall inside sale windows (`pending_lines_in_windows`: 46,660), because any later cancelled would lower that promotion's figures slightly (data findings F-11).

```sql
-- the promotions that added the most net revenue, with their lift
SELECT promo_code, promo_name, views, views_lift, orders, orders_lift, net_revenue_ghs, extra_net_revenue_ghs
FROM lake.kk.promo_results ORDER BY extra_net_revenue_ghs DESC LIMIT 10;

-- daily views and net revenue per category in March 2026
SELECT date(hour) AS day, category, SUM(views) AS views, SUM(net_revenue_ghs) AS net_revenue_ghs
FROM lake.kk.hourly_category WHERE hour >= '2026-03-01' AND hour < '2026-04-01'
GROUP BY 1, 2 ORDER BY 1, 2;

-- for an auditor: one promotion's discount before and after Finance's corrections
SELECT 'before' AS version, SUM(discount_ghs) AS discount_ghs
FROM lake.kk.order_lines VERSION AS OF 'finance_before'
WHERE promo_code = 'FS2603A' AND status IN ('delivered', 'pending')
UNION ALL
SELECT 'after', SUM(discount_ghs)
FROM lake.kk.order_lines VERSION AS OF 'finance_after'
WHERE promo_code = 'FS2603A' AND status IN ('delivered', 'pending');
```

## Versions and dependencies

Nothing is installed with pip: every job runs on the lab's pinned images, so the versions are fixed by `docker-compose.yml`.

| Piece | Version | Where it is fixed |
|---|---|---|
| Image (Spark, Python, pandas, pyarrow, Java) | `quay.io/jupyter/pyspark-notebook:2026-07-13` | `docker-compose.yml` (`x-image`) |
| Spark | 4.1.2, Scala 2.13, Java 21 | the image |
| Iceberg Spark runtime | 1.11.0 (`iceberg-spark-runtime-4.1_2.13`) | `docker-compose.yml` (`iceberg-jar` service) |
| Catalog | `lake`, Hadoop catalog on the `kk-lake` volume | `spark-defaults.conf` |

Internet is needed only once per machine, to pull the image and the Iceberg jar; after that everything runs offline. `docker compose down -v` deletes the volumes (data, lake and the jar), so avoid `-v` unless you mean to start again.

## Rules this work keeps

- **Raw exports are evidence.** No job writes, moves or deletes anything under `/home/jovyan/data/history` or `dev`. Scale copies go to new `scale_*` folders.
- **No secret written down** anywhere except your own `.env`, which `.gitignore` keeps out of git. No report prints the Jupyter token.
- **Pinned limits.** Spark 4 CPU / 6 GB, laptop 2 CPU / 2 GB. Never edit `cpus` or `mem_limit`.
- **Explicit schemas** on every source (DDL strings in `common.py`), no inference or merging. **Built-in functions only**, no Python UDFs or pandas UDFs.
- **Curated history is Iceberg** (`lake.kk.*`).
- **Every raw row is reconciled.** A build that does not balance fails.
- **Performance claims cite Spark UI evidence** (`work/reports/spark_ui/ui_*.json` and history-server screenshots).

## Where every run is logged

- **`work/reports/runs.jsonl`:** one line per timed step of every Spark job (01–08, 10, and the tools that use Spark), appended and never overwritten: time, job, step, seconds, profile, volume and status. A whole pipeline run adds a `PIPELINE` line with its total, or `"status": "failed"` if it was stopped.
- **Spark event logs** (`/home/jovyan/lake/spark-events`, shown by the history server at http://localhost:18080): every Spark application in full detail: jobs, stages, tasks, shuffle and spill, including ad-hoc `spark-sql` queries.
- **Jobs that run without Spark on purpose** keep their own timing file: the single-machine job 09 (`single_machine_x<N>.json`, with peak memory), Adwoa's script (`baseline_survival.csv`) and the break-even job 11, which reads only `promo_results` and prints its table to the terminal (its output file is `promo_breakeven.csv`).

`runtime_report.md` is the summary: every figure in it cites one of these files.

## How efficiency is built into every job

1. **Raw is read once per job, with only the columns needed.** The explicit schema is also a column list, so Parquet skips everything else.
2. **Counts are taken during the write** (Spark observations), not with extra `count()` passes. Raw row totals come from Parquet footers, which costs no data scan.
3. **Many checks share one pass.** Grouped aggregations with conditional counts replace one query per check.
4. **Small tables are broadcast** (products, promotions), so the big side is never shuffled for a join.
5. **Shuffles only where the result needs them:** removing duplicate events by `event_id`, keeping the latest export per order line, and the regrouping of rows by partition that Iceberg does before writing, so each partition gets a few large files instead of one small file per task.
6. **Writes replace only the scope that changed** (overwrite by month), so a one-month reprocess touches one month.
7. **Export checks run before anything is written** and are cached by file size and modified time, so unchanged files are not re-checked.


## Job contract

Every Spark job in `work/jobs/` follows the same shape, so it behaves the same alone or inside the pipeline (09 and 11 run without Spark on purpose):
- it takes its options from the command line (`--month`, `--label`, ...), reads paths and settings from `common.py`, and never writes to the raw exports;
- it times its steps into `runs.jsonl` (`common.Timer`, or `time_whole_job` for the whole script), saves its evidence under `work/reports/<topic>/`, and stops with an error (never a half result) when a check fails;
- it ends with `spark.stop()`. Run on its own, that stops Spark as usual. Inside `run_pipeline.sh`, `run_steps.py` runs the steps in one Spark session and, only while they run, makes that call do nothing, then stops Spark once at the end. A failing step is named in the error.
- `run_pipeline.sh` lets one writer run at a time: it holds a lock on the lake volume and will not start while another pipeline or the scheduled maintenance is writing (the catalog has no locks of its own, ADR-002).

---

## Run order

Run every command from the lab folder in **PowerShell** (VS Code's terminal is fine). Times are from my laptop (i7-10510U, 32 GB) on the pinned containers, and they vary between runs: the full rebuild took 884–982 s on the submitted code and one month 110–220 s over 8 runs (runtime report, Results). Every step writes its evidence to `work/reports/`; the file names are listed after each step.

Windows notes:
- PowerShell breaks the inner quotes in `bash -c '…"$COHORT"…'`. For a command that uses `$COHORT`, open a shell **inside** the container first (`docker compose exec spark bash`), type it there, then `exit`.
- Jobs that import `common.py` need Spark's Python, so they run with `spark-submit`, not `python`.
- When a check finds nothing, Docker may print "What's next: Debug this Compose error with Gordon". It is only the exit code, not an error.

### Step 0: set up (once, about 20 min)
```powershell
Copy-Item .env.example .env        # then open .env and set COHORT (as given) and a JUPYTER_TOKEN of your own
docker compose up -d
docker compose ps                  # spark: running; iceberg-jar: exited (0)
docker compose exec spark bash     # inside the container:
  python /home/jovyan/tools/generate_history.py --cohort "$COHORT" --out /home/jovyan/data/history
  exit
```
The history is then in the `kk-data` volume at `/home/jovyan/data/history`. The same cohort always gives the same history.

### Step 1: diagnosis (about 15 min) — run before step 2
```powershell
docker compose exec spark spark-submit /home/jovyan/work/jobs/01_diagnose.py
```
Evidence: `diagnosis_counts.md` and `.json`. Step 2 checks its duplicate count against this file, so step 1 must run first. Its numbers are in `data_findings.md`.

### Step 2: full build (about 16 min): 02 build → 05 change request → 04 corrections → 03 report
```powershell
docker compose exec spark bash /home/jovyan/work/tools/run_pipeline.sh --profile p4_final
```
`p4_final` is the tuned profile every reported rebuild used. Without `--profile`, the script uses Spark's defaults (`p0_defaults`, the baseline), which takes about 35 min.
Evidence: the printed reconciliation, `reconciliation_full.json`, `change_request.json`, `corrections_before_after.json`, `corrections_audit.csv`, `quarantine_events_full.csv` and `quarantine_finance_corrections_full.csv` (rows that broke a rule), `schema_report.json` (every export file checked against its declared schema), `promo_summary.json`, `promo_results.csv`, `runs.jsonl`.

Then check the tables keep the data contract (about 2 min, reads only; every rule must say PASS):
```powershell
docker compose exec spark spark-submit /home/jovyan/work/tools/contract_checks.py
```
Evidence: `contract_checks.json`. If a run fails or is stopped, `run_pipeline.sh` writes a `PIPELINE … "status": "failed"` line to `runs.jsonl` and points to the runbook.

### Step 3: one month on its own, proved equal to the full rebuild and leaving the other months untouched (about 2 min per month, plus about 2 min per check)
```powershell
docker compose exec spark spark-submit /home/jovyan/work/jobs/08_verify_month.py --month 2026-03 --label full
docker compose exec spark spark-submit /home/jovyan/work/tools/check_other_months.py --month 2026-03 --stage before
docker compose exec spark bash /home/jovyan/work/tools/run_pipeline.sh --profile p4_final --month 2026-03
docker compose exec spark spark-submit /home/jovyan/work/jobs/08_verify_month.py --month 2026-03 --label reprocess
docker compose exec spark spark-submit /home/jovyan/work/tools/check_other_months.py --month 2026-03 --stage after
```
`08_verify_month.py` must print `MATCH`, and `check_other_months.py` must print `UNCHANGED`: every other month of the three tables it rewrites has the same rows as before. I proved `2025-11` (the month exported twice) and `2026-03` (the month Finance corrected); for 2026-03 the other-months check printed `UNCHANGED` across 23 months in each table. Evidence: `month_fingerprints.json`.

### Step 4: Adwoa's script on the 2 GB laptop, and her logic on Spark
```powershell
Unblock-File .\work\tools\baseline_survival.ps1, .\work\tools\peak_mem.ps1   # once: files from a zip are blocked
.\work\tools\baseline_survival.ps1 0.01,0.02,0.05,0.1,1
docker compose exec spark spark-submit /home/jovyan/work/jobs/10_analyst_logic_on_spark.py
```
The survival script makes smaller copies in new `scale_*` folders (the history itself is never touched). A copy is reused only if it finished (`gen_scale.sh` marks it `.complete`); copies made before 18 Dec have no marker, so delete any old `scale_*` folders before running it again. Evidence: `baseline_survival.csv`, `baseline_*.log`, `analyst_logic_spark.csv`, `ui_10_analyst_spark.json`.

### Step 5: the single-machine alternative, today and at triple volume
```powershell
Start-Job -ArgumentList $PWD { param($d) Set-Location $d; & .\work\tools\peak_mem.ps1 } | Out-Null
docker compose --profile baseline run --rm pandas /home/jovyan/work/jobs/09_single_machine.py
docker compose --profile baseline run --rm pandas /home/jovyan/work/jobs/09_single_machine.py --copies 3
docker compose exec spark python /home/jovyan/work/tools/compare_engines.py
Get-Job | Receive-Job -Wait     # peak memory seen by docker stats
```
At triple volume the single-machine job is expected to be killed (exit code 137): that is the result. Evidence: `single_machine_x1.json`, `engine_comparison.json`.

### Step 6: Spark at triple volume (about 45 min)
```powershell
docker compose exec -e KK_COPIES=3 -e KK_NAMESPACE=lake.kk_x3 spark bash /home/jovyan/work/tools/run_pipeline.sh --profile p4_final
```
Writes to separate tables (`lake.kk_x3`) and to `work/reports/x3/`, so the real results are never overwritten.

### Step 7: tuning, one change at a time (optional to repeat; my runs A–E are in ADR-003)
```powershell
docker compose restart spark                     # so the first run is cold
docker compose exec spark bash /home/jovyan/work/tools/run_pipeline.sh --profile p0_defaults
# then the same with p1_aqe_off, p2_shuffle_32, p3_smallsplits, p4_final (restart before each)
docker compose --profile history up -d spark-history     # then http://localhost:18080 for the stage evidence
```
Evidence: `runs.jsonl` (one line per step, with its profile), `ui_*.json`, history-server screenshots. Keep the token out of every screenshot.

### Step 8: file layout, then maintenance
```powershell
docker compose exec spark spark-submit /home/jovyan/work/jobs/07_layout_experiment.py
docker compose exec spark spark-submit /home/jovyan/work/jobs/07_layout_experiment.py --drop
docker compose exec spark spark-submit /home/jovyan/work/jobs/06_maintenance.py --keep-days 0 --keep-last 3
docker compose exec spark spark-submit /home/jovyan/work/tools/compaction_demo.py
```
The layout experiment writes five test copies and `--drop` removes them. Maintenance keeps snapshots newer than `--keep-days` (default 7) and at least the last `--keep-last` (default 5), plus Finance's tagged pair. On a fresh build every snapshot is less than a day old, so the measured run used `--keep-days 0 --keep-last 3`. `--delete-orphans` also removes files left by a killed write (add `--orphans-now` only when nothing is running; see the runbook). Evidence: `layout_experiment.json`, `maintenance.json`.

### Step 9: improvement, and two data checks
```powershell
docker compose exec spark python /home/jovyan/work/jobs/11_breakeven_margin.py
docker compose exec spark spark-submit /home/jovyan/work/tools/open_checks.py
```
Evidence: `promo_breakeven.csv` (and the printed table), `open_checks.json`.

### Drills
The instructor's unannounced drills happen after submission, so both drills were also run by me beforehand on this environment (PM-01, PM-02); the runbook was fixed where they showed problems. When an instructor drill lands, the response follows `runbooks/recovery.md` as written, with the times noted and a post-mortem added to `postmortems/` within a day. To re-test the changed-export defence at any time (seconds, nothing written): `docker compose exec spark spark-submit /home/jovyan/work/tools/drill2_rehearsal.py`.

### Scheduled runs
`schedule/monthly_and_weekly.ps1` (Task Scheduler) and `schedule/crontab.txt` (cron) run last month's reprocess on the 12th, once its late events have arrived, and maintenance every Sunday. How to register them is in the script's header.

## Use of AI
I used an AI assistant to help write the code and drafts. I directed the work: it acted on my instructions, and I made the final call on every decision, pushing back where I disagreed. Every number comes from my own runs on the pinned containers, and I can explain each decision without the tool.
