# Recovery runbook: Kloud Kart history pipeline (lab 05A)

**Author:** Ekua Micah Abakah-Paintsil · **Written:** 2026-12-10, before any drill · **Drills run by the author before submission:** drill 1 and drill 2, 2026-12-14 (fixes made, see PM-01 and PM-02) · **Tested by someone else:** not yet (the instructor drills will be its first real test)

This is for a teammate on call who has never seen this code. Follow it step by step. If a step does not work, **stop and write down what you saw**. Do not improvise on the tables. Every command runs from the lab folder.

## 1. What this is, in one paragraph
Raw exports (`/home/jovyan/data/history`, **read-only evidence: never change, move or delete anything there**) become Iceberg tables in the catalog `lake`, namespace `kk`:
- `events` and `order_lines`: the cleaned history
- `hourly_category`: hour × category totals
- `promo_results`: the answer for Nana
- `reconciliation`: the row counts of every build (the audit trail); Finance's labelled file is `work/reports/corrections/corrections_audit.csv`

One script runs everything in order: `work/tools/run_pipeline.sh`.

## 2. Start, stop, check
| Action | Command |
|---|---|
| Start | `docker compose up -d`, then `docker compose ps` (`spark` running, `iceberg-jar` exited 0) |
| Full rebuild (about 15–16 min; 884 s and 982 s on 15 Dec) | `docker compose exec spark bash /home/jovyan/work/tools/run_pipeline.sh --profile p4_final` |
| One month (about 2 min; median 131 s, 110–220 s over 8 runs) | `… run_pipeline.sh --profile p4_final --month 2026-03` |
| Is a job running? | `docker compose exec spark bash -c "ps aux \| grep [S]parkSubmit \|\| echo nothing running"` (a running job shows a `java ... org.apache.spark.deploy.SparkSubmit` line) |
| Watch a running job | http://localhost:4040 (Jobs → Stages) |
| Look at a finished job | `docker compose --profile history up -d spark-history`, then http://localhost:18080 |
| Stop a job | `docker compose exec spark pkill -f SparkSubmit`, then check it is gone (row above) and do section 4 (a stopped write is a killed write) |
| Stop everything | `docker compose down` (**never `-v`**: that deletes the data and the tables) |

Why `SparkSubmit` and not `spark-submit`: the `spark-submit` command is a script that hands over to a Java process named `org.apache.spark.deploy.SparkSubmit`, so a search for `spark-submit` finds nothing while a job is running (drill 1, 2026-12-14). Note that `pkill` also stops an open `spark-sql` shell.

Open a Spark SQL shell for the checks below:
`docker compose exec spark spark-sql` (the `lake` catalog is already configured).

**On Windows PowerShell:** a command with `"$COHORT"` or other quotes inside `bash -c '…'` gets mangled. Open `docker compose exec spark bash` first, then type the command inside the container.

## 3. Healthy, slow, or stuck?
- **Healthy:** each step prints a line like `02_build.events: N s {'status': 'ok'}`, the build prints its reconciliation table, and the run ends with `PIPELINE full (<profile>): N s`. Nothing says `RECONCILIATION FAILED` or `STOPPED`.
- **Slow but working:** in the UI, the active stage's task counter is moving. Compare with earlier timings of the same step in `work/reports/runs.jsonl`. Up to twice as long is normal after a restart (cold run).
- **Stuck:** no task completes for 10 minutes, or `docker stats` shows the `spark` container at its 6 GB limit with CPU near 0. Stop it (section 2) and follow section 4.
- **Killed:** the job ends with exit 137 or "Killed". The container ran out of memory. Do section 4. Do **not** raise the memory limit.

## 3a. Did the last run finish? (check this first, every time)
1. **The log says so:** `Get-Content work\reports\runs.jsonl -Tail 5`. The last line is `"job": "PIPELINE"` with the scope you ran:
   - no `status`: the run **finished**;
   - `"status": "failed"` (with its `exit_code`): the run **failed or was stopped**, and the lines just above show the last step that finished. Go to section 4. (Added after drill 1: `run_pipeline.sh` now writes this line itself.)
   - If the last line is a step with no PIPELINE line after it, the whole container or machine stopped before even that could be written: treat it as failed.
2. **The tables say so:** each step commits once. Compare the newest snapshot time of each table (query in 4.2) with the run's start time.
   - All of `events`, `order_lines` and `hourly_category` have a snapshot **after** the start: finished.
   - Some do and some don't: stopped part-way. Go to section 4.
3. **The numbers say so:** in the newest rows of `lake.kk.reconciliation` (4.3), raw rows = written rows + every row left out, for events and for order lines.
4. **A run that refused to start** prints `Another pipeline or maintenance run is writing; not starting` and exits with code 75, before writing anything (no PIPELINE line). Another run still holds the writer lock: wait for it to finish (section 2), then start again. A run that was killed releases the lock by itself.

## 3b. Re-run ONE month safely
Use this when an export for a month is re-sent, or when a month must be redone after a fix. It never touches other months.
1. Check nothing is running (section 2).
2. Write down the month's current fingerprint, and every other month's, so you can compare afterwards:
   `docker compose exec spark spark-submit /home/jovyan/work/jobs/08_verify_month.py --month 2026-03 --label before`
   `docker compose exec spark spark-submit /home/jovyan/work/tools/check_other_months.py --month 2026-03 --stage before`
3. Run: `docker compose exec spark bash /home/jovyan/work/tools/run_pipeline.sh --profile p4_final --month 2026-03`
   This rebuilds that month's events and order lines (reading every folder that can hold the month, including late arrivals and re-exports), **re-applies Finance's corrections**, then rebuilds that month's hourly rows and the promotion table.
4. Check:
   - The run ended with the PIPELINE line and no error.
   - Run `08_verify_month.py --month 2026-03 --label reprocess`. If the exports did not change, it prints MATCH against the earlier `full` fingerprint (compare by eye against `before` if there is no `full`).
   - Run `check_other_months.py --month 2026-03 --stage after`. It must print `UNCHANGED`; if it prints `CHANGED`, it lists the table and month that moved.
   - Other months' numbers in `promo_results` did not move, except promotions whose comparison weeks fall in that month.
5. If it is wrong: roll back the three tables to the snapshots from step 2's time (section 4, "roll back").

## 4. Recovery: a job died part-way through a write (drill 1)
Iceberg commits are all or nothing: a table points either at its old files or at its new files, never at half. A killed write leaves **unreferenced files** on disk (orphans) but no half-visible result. Prove it, then recover.

**4.1 Confirm nothing is running** (section 2, "Is a job running?"). If something is, wait or stop it. **Never clean up while a write may still be running.**

**4.2 Find what state each table is in:**
```sql
SELECT made_current_at, snapshot_id, is_current_ancestor FROM lake.kk.order_lines.history ORDER BY made_current_at DESC LIMIT 5;
SELECT committed_at, snapshot_id, operation, summary['added-records'] AS added, summary['deleted-records'] AS deleted
  FROM lake.kk.order_lines.snapshots ORDER BY committed_at DESC LIMIT 5;
```
(Repeat for `events`, `hourly_category`.) Write down the time of the last commit, compared with the time the job was killed (`work/reports/runs.jsonl` has the start of each step).
- **If the last commit is BEFORE the job was killed,** the table is exactly as it was before the run. An analyst querying it saw the old, complete data and **never** a half result. Record this in the post-mortem.
- **If a commit happened DURING the run,** that step finished. The table is complete for that step, and the next step never committed.
- **Each table is all or nothing; the run is not.** If the build (02) committed and the run died before the corrections step (04) finished, `order_lines` for that scope holds the rebuilt lines **without Finance's corrections** until 4.4 is done (drill 1: FS2603A's March discount read 306,360.49 instead of 613,486.30 for about 8½ minutes). Check it:
  ```sql
  SELECT SUM(discount_ghs), COUNT(correction_reason) FROM lake.kk.order_lines WHERE promo_code = 'FS2603A' AND status IN ('delivered','pending');
  ```
  Corrected: 613,486.30 and 1,693. `hourly_category` and `promo_results` keep the previous complete run until 03 runs, so the client's answer table is not affected. Tell Finance and Adwoa the detail table is being repaired, then do 4.4 straight away.

**4.3 Check the counts still reconcile:**
```sql
SELECT run_at, scope, stage, rows FROM lake.kk.reconciliation ORDER BY run_at DESC LIMIT 10;
SELECT COUNT(*) FROM lake.kk.events;  SELECT COUNT(*) FROM lake.kk.order_lines;
```

**4.4 Recover = re-run the same command.** Every step overwrites the same rows, so a re-run is safe (full rebuild or `--month`). Then run `08_verify_month.py --month <a month> --label reprocess` and compare with the last good fingerprint. Also check that `promo_results` matches the previous run (`work/reports/promotions/promo_summary.json`).

**4.5 Clean what the failed run left behind** (orphan files), **only after 4.1**:
```bash
docker compose exec spark spark-submit /home/jovyan/work/jobs/06_maintenance.py --delete-orphans --orphans-now
```
It compacts and expires as usual, lists the orphan files (`orphans_found` in `reports/maintenance/maintenance.json` and in a dated copy of the run), then deletes them. `--orphans-now` is needed because the standard clean-up refuses files younger than 24 hours, to protect writes still running. That is why 4.1 comes first.

**Rolling a table back to a known-good version.** First find the version: in `.snapshots` (4.2), the last snapshot committed before the bad run, or a tag (`finance_before`, `finance_after`). **When is it safe to roll back?** Only when a run **committed wrong data** (not when it died). For example, the build committed and then stopped with `RECONCILIATION FAILED`. Then:
```sql
CALL lake.system.rollback_to_snapshot('kk.order_lines', <snapshot_id from 4.2 before the bad run>);
```
Do **not** roll back past `finance_before`/`finance_after` without re-running `04_apply_corrections.py`, or Finance's fixes disappear. Roll back only the table that is wrong, and write it in the post-mortem.

## 5. The job stopped with "STOPPED before writing anything" (drill 2)
Drill 2 run 2026-12-14 with `work/tools/drill2_rehearsal.py` (renamed column, retyped column, new event word: all three stopped; see PM-02). To re-check the export check alone, without Spark doing any work, run that script.

This is the pipeline **working**. A new export's columns, types or values differ from the history, and nothing was written.
1. Read the message. It names the file, the column, and what was expected compared with what was found.
2. **Do not** delete or edit the file (it is evidence), and **do not** disable the check.
3. Look at the file (use `ParquetFile`: `read_table` on a path inside `ingest_date=…`/`export_date=…` adds the folder name as an extra column and misleads you; found in drill 2):
   `docker compose exec spark python -c "import pyarrow.parquet as pq; f = pq.ParquetFile('<path>'); print(f.schema_arrow); print(f.read().slice(0,5).to_pandas())"`
4. Decide what the change **means**: a rename, a unit change (cedis → pesewas), a new field, or (message says `event_type has words the pipeline does not know`) a new spelling of an existing event. Confirm with whoever sent it if you can.
   - New event word: add it to `EVENT_WORDS` in `work/jobs/common.py`, mapped to the event it stands for. Never map it just to make the stop go away.
   - An extra column on its own also stops the run: the check is strict on purpose, so even a harmless new field is a decision, not an accident.
5. Add the mapping in `work/jobs/common.py`: the new column in the explicit schema for exports from that date, plus a conversion so it reads into the same curated shape (the expected layout is derived from the schema). Record it in `decisions/DECISIONS-AND-ASSUMPTIONS.md`.
6. Re-run the pipeline. The build must not fail its reconciliation, and `promo_results` for months not touched by the new export must not change (compare with `promo_results.csv` from before).
7. Until then, the tables still hold the last good data. Tell Adwoa the newest export is not loaded yet.

## 6. Routine
- After every full rebuild: `06_maintenance.py` (compaction, expiry with `--keep-days 7 --keep-last 5`, orphans dry-run). Tagged snapshots `finance_before`/`finance_after` are never expired.
- After Finance sends a corrections file: `04_apply_corrections.py`, then `03_marts_and_report.py`. Read `reports/corrections/corrections_audit.csv` and send Finance the rows that were **not** applied.
- After every build: look at what was quarantined. A reason you have not seen before means the data changed; find out why before trusting the new numbers:
  ```powershell
  docker compose exec spark spark-sql -e "SELECT source, reason, COUNT(*) FROM lake.kk.quarantine WHERE run_at = (SELECT max(run_at) FROM lake.kk.quarantine) GROUP BY 1, 2;"
  ```
  The same rows are in `work\reports\data_quality\quarantine_<source>_<scope>.csv`, which opens in Excel. Each row keeps its source file and the whole record, so it can be traced back to the export. If a rule turns out to be wrong, change it in `common.py`, record why, and re-run the scope: the rows come back from the raw exports, nothing is lost.
- Never: `docker compose down -v`; raising container limits; editing files under `data/`; putting a password anywhere but `.env`.

## 7. Who and where
- Logs and timings: `work/reports/runs.jsonl`; Spark UI evidence: `work/reports/spark_ui/ui_*.json`; history server: port 18080.
- Owner: Ekua Micah Abakah-Paintsil. Escalate a reconciliation that will not balance **before** re-running anything.
