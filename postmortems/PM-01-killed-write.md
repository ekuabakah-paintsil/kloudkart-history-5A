# Post-mortem: drill 1, a job stopped part-way through a run (self-run before submission)

**Author:** Ekua Micah Abakah-Paintsil · **Written within a day of the incident:** 2026-12-14 (drill run the same morning)
Blameless: this describes what the system allowed to happen, not who did what.

**This drill was run by me, before submission.** The instructor's unannounced drills take place after the work is submitted, so this is the drill I could run and write up myself: same failure (a job stopped part-way through a run), same runbook, real outputs from my machine. Two runbook commands were wrong and one warning was missing; all three were fixed here. If the instructor's drill is run on this environment, its post-mortem will be added as a separate file within a day.

## Summary
A one-month rebuild of March 2026 (`run_pipeline.sh --profile p4_final --month 2026-03`) was killed at 09:17:40, after the build step had committed `events` (09:17:18) and `order_lines` (09:17:33), and while the corrections step (04) was still sorting Finance's file. No table was ever half-written. But because the run stopped between two committed steps, March's order lines were live **without Finance's 1,884 corrections** until the re-run fixed them: FS2603A's discount read 306,360.49 GHS instead of 613,486.30 GHS for about 8½ minutes. The client's answer tables (`hourly_category`, `promo_results`) were never touched by the killed run and kept the previous complete version. Re-running the same command restored March exactly (fingerprint MATCH). A first kill attempt at 08:51:47 had no effect, because the runbook's stop command searched for the wrong process name; that was fixed during the drill.

## Timeline (times from `work/reports/runs.jsonl`, the snapshot history and my terminal; all UTC)
| Time | What happened | Source |
|---|---|---|
| 08:45–08:46 | State before the drill recorded: March fingerprint `before` (events 4,951,418 · order lines 233,853 · hourly 3,720, MATCH with the full rebuild); newest events snapshot 6698879196772422813; 107,493,893 events | `08_verify_month.py`, `.snapshots` |
| 08:50:21 | First attempt: `run_pipeline.sh` started, profile p4_final, month 2026-03 | terminal |
| 08:50:40 | Spark UI: job 4 of the events step active (0/10 tasks), 41 input folders listed | screenshot |
| 08:51:47 | `pkill -f spark-submit` (runbook §2) — **no effect**: Docker reported an error because nothing matched | terminal |
| 08:51:25–08:52:18 | The first run finished normally (events, order_lines, corrections, hourly committed) | `.snapshots` |
| 08:53 | Cause found: `spark-submit` is a launcher script; the running process is `java … org.apache.spark.deploy.SparkSubmit`. Runbook §2 "Is a job running?" and "Stop a job" changed to `SparkSubmit` | runbook |
| 09:16:10 | Second attempt: same command started | terminal |
| 09:17:18 | `events` (March) committed, 51.4 s | runs.jsonl, `.snapshots` |
| 09:17:33 | `order_lines` (March) committed, 14.6 s; reconciliation rows written | runs.jsonl, `.snapshots`, `reconciliation` |
| 09:17:40 | **Job killed** with `pkill -f SparkSubmit` during 04 classify (`Job 14 cancelled because SparkContext was shut down`; `04_corrections.classify … failed: Py4JJavaError`) | terminal, runs.jsonl |
| 09:17:40 | Noticed straight away (drill: window 1 showed the error) | terminal |
| 09:21 | Runbook §4.1: `nothing running` | terminal |
| 09:22 | §4.2: newest `order_lines` 09:17:33 (killed run's rebuild), no correction commit after it; newest `hourly_category` 08:52:18 (first run). FS2603A discount 306,360.49 with 0 correction reasons | `.snapshots`, query |
| 09:23 | §4.3: reconciliation balanced (events 4,951,418 read = written; order lines 233,853 written); `order_lines` total 5,089,479, unchanged | `reconciliation`, count |
| 09:23:43 | §4.4: re-run started; 04 found **1,884 lines still needing a correction** and applied them | terminal, runs.jsonl |
| ~09:26:06 | Re-run finished, `PIPELINE 2026-03 (p4_final): 143 s`; promotion summary identical to before (74 promotions, 268,756,585.53 GHS extra net, 104,566,791.86 GHS discount) | terminal, runs.jsonl |
| 09:27 | Fingerprint `reprocess`: **MATCH** with `before` and `full`; FS2603A discount 613,486.30 (1,693 corrected lines are delivered/pending; the other 191 are cancelled/returned) | `08_verify_month.py`, query |
| 09:28:32 | §4.5 orphan clean-up: **0 orphan files** in all three tables | maintenance.json |

## Detection
Immediate in the drill, because I was watching the terminal. In a real incident **nothing would have alerted**: the only signs are a missing `PIPELINE` line at the end of `runs.jsonl` and a step marked `failed` (runbook §3a). Kill to noticing: 0 minutes (drill); unbounded otherwise.

## What the table's own history showed
```
order_lines.snapshots              hourly_category.snapshots          events.snapshots
09:17:33  9170804136463105719  overwrite   08:52:18  7893527608728599760  overwrite   09:17:18  1220253494900782672  overwrite
08:51:51  7775872735582544645  overwrite   2026-12-13 22:17:52  …  replace    08:51:25  8656395571963426263  overwrite
08:51:35  2539634833096874346  overwrite   2026-12-13 19:52:35  …  overwrite  2026-12-13 22:17:37  …  replace
```
**Could an analyst have seen a half-written result? No.** Every Iceberg commit swaps a table from one complete version to the next, and the kill came while 04 was only reading. Counts reconciled and the table total stayed 5,089,479.

**Could an analyst have seen an inconsistent result? Yes.** Each table is atomic, the run is not. Between 09:17:33 and the re-run's correction commit (~09:26), `order_lines` showed March rebuilt from the exports but without Finance's fixes.

## Effect on the client's numbers, and for how long
- **`promo_results` and `hourly_category`:** none. The killed run never reached step 03, so both kept the 08:52 version, which was built from corrected data. After recovery the promotion summary was identical.
- **`order_lines` (the detail table):** FS2603A's March discount read **306,360.49 instead of 613,486.30 GHS** (net revenue 2,147,542.89 instead of 1,840,417.08) for about **8½ minutes**, 09:17:33 to ~09:26. Anyone summing FS2603A directly from `order_lines` in that window would have overstated its revenue by 14.3%.
- **Finance's tags:** untouched by the killed run. The re-run moved `finance_before`/`finance_after` to its own versions, with the same figures.

## Recovery: did the runbook work?
| Step | As written? | What happened |
|---|---|---|
| §2 Is a job running? | **No** | `grep [s]park-submit` never matches a running job, and when nothing matches Docker prints a misleading "Compose error". Fixed: `grep [S]parkSubmit \|\| echo nothing running`. |
| §2 Stop a job | **No** | `pkill -f spark-submit` matched nothing; the run carried on. Fixed: `pkill -f SparkSubmit`, then re-check. |
| §3a Did it finish? | Yes | No `PIPELINE` line; last step `04_corrections.classify failed`. |
| §4.1 | Yes (after the fix) | `nothing running`. |
| §4.2 | Partly | The snapshot queries showed which tables had committed. The runbook did not say that a stop **between** 02 and 04 leaves corrections missing; I found it by checking FS2603A by hand. Added to §4.2 with the check query. |
| §4.3 | Yes | Balanced. |
| §4.4 | Yes | Re-run, MATCH, corrections back. |
| §4.5 | Yes, tested separately | 0 orphans here: the kill came while nothing was being written. Exercised afterwards (follow-up below): a full rebuild killed with `pkill -9` during the events write left **719 orphan files (1,643.9 MB)**; the table itself did not change (newest snapshot unchanged, 107,493,893 rows), and §4.5 removed all 719. |

## Contributing factors
- The runbook's process commands were written without being tried against a running job.
- The pipeline commits each table separately, and Finance's corrections are a separate step after the build, so any stop between them leaves the detail table uncorrected.
- No alert on a failed or unfinished run.
- `pkill -f SparkSubmit` also stops an open `spark-sql` shell (noted in the runbook).

## What went well
- No half-written table at any point; counts reconciled.
- One command (the same month run) recovered everything, in 143 s, and the fingerprint proved March identical.
- The corrections step's new "lines still needing a correction" count (decisions log 72) showed directly that the killed run had left 1,884 lines uncorrected.
- The client's answer tables were never wrong.

## Follow-up actions
| Action | Owner | Status |
|---|---|---|
| Runbook §2: "Is a job running?" and "Stop a job" use `SparkSubmit`; explanation added | Ekua | done 2026-12-14 |
| Runbook §4.2: warning and check query for a stop between build and corrections | Ekua | done 2026-12-14 |
| Make build + corrections one commit for `order_lines` (apply Finance's fixes before the write, or write to an Iceberg branch and publish it only after 04), so a stop can no longer expose uncorrected lines | Ekua | open: proposed, not built for this lab |
| Mark failed runs: `run_pipeline.sh` writes a `PIPELINE … "status": "failed"` line and points to the runbook | Ekua | **done 2026-12-14**, proved at 16:18 (exit 137 after a forced kill) |
| Exercise §4.5 with a kill during a write | Ekua | **done 2026-12-14**: full rebuild killed at 16:49:46; 719 orphan files (1,643.9 MB) found and removed, live table unchanged |
