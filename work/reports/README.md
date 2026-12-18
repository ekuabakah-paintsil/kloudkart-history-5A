# Evidence

Every job writes its own evidence here when it runs, grouped by topic. The documents quote only figures produced in these files on the pinned containers.

| Folder | What is in it | Written by |
|---|---|---|
| `runs.jsonl` (top level) | one line per timed step of every run, and one `PIPELINE` line per whole run (finished or failed) | every Spark job, `run_pipeline.sh` |
| `diagnosis/` | `diagnosis_counts.md` (to read) and `.json`: every data problem, counted | `01_diagnose.py` |
| `reconciliation/` | `reconciliation_<scope>.json`: every raw row accounted for (full, one month, and the untuned run `_full_p0`) | `02_build_curated.py` |
| `data_quality/` | `quarantine_<source>_<scope>.csv` (rows that broke a rule, with the reason), `schema_report.json`, `contract_checks.json`, `open_checks.json` | `common.py`, `contract_checks.py`, `open_checks.py` |
| `corrections/` | `corrections_audit.csv` (every Finance row and its outcome), `corrections_before_after*.json` (the tagged versions compared, and the re-run that changed nothing) | `04_apply_corrections.py` |
| `promotions/` | `promo_results.csv` (one row per promotion), `promo_summary.json` (headline figures), `promo_breakeven.csv` (the improvement) | `03_marts_and_report.py`, `11_breakeven_margin.py` |
| `single_machine/` | `baseline_survival.csv` and `baseline_*.log` (Adwoa's script on the 2 GB laptop), `single_machine_*` (the single-machine job), `analyst_logic_spark.csv`, `engine_comparison.json` | `baseline_survival.ps1`, `09_single_machine.py`, `10_analyst_logic_on_spark.py`, `compare_engines.py` |
| `spark_ui/` | `ui_<job>.json` (stage metrics from the Spark UI's REST API) and three UI screenshots | every Spark job |
| `layout/` | `layout_experiment.json`, `change_request.json` | `07_layout_experiment.py`, `05_change_request.py` |
| `maintenance/` | `maintenance_<date>_<time>.json`: files, sizes and snapshots before and after each housekeeping run (`maintenance.json` is the latest); `compaction_demo.json`: compaction on a scratch table of small files, before and after | `06_maintenance.py`, `compaction_demo.py` |
| `verification/` | `month_fingerprints.json`: a one-month reprocess compared with the full rebuild; `other_months_2026-03.json`: every other month unchanged by it; `clean_clone_test.md`: a fresh clone rebuilt from the README alone, compared file by file | `08_verify_month.py`, `check_other_months.py`, by hand |
| `x3/` | the same pipeline with every file read three times, in the same folders | any job run with `KK_COPIES=3` |

Also kept:
- `promotions/promo_results_p0.csv`, `_runC.csv`, `_runD.csv`, `_p4old.csv` (an earlier run on the p4 profile) and `_final_check.csv`: the promotion table saved after each tuning run. All five are byte-identical to `promo_results.csv`, which shows that no tuning step changed an answer (runtime report, tuning steps).
- `spark_ui/ui_history_all_runs.png`, `ui_runA_stage7_events_read.png`, `ui_runB_stage7_events_read.png`: described in the runtime report (UI evidence).
- `single_machine/baseline_*.log` begin with a `NativeCommandError` block. That is not an error: Windows PowerShell wraps docker's progress messages ("Container … Creating"), which docker writes to its error stream, in an error record. The run's real outcome is the exit code in `baseline_survival.csv` (0 finished, 137 killed for memory). The logs are kept as they were written; `baseline_survival.ps1` now logs only each line's text, so later runs do not show the block.
- `runs.jsonl` line 183 is only the end of a line (`…"status": "failed: ConnectionRefusedError", "scope": "full"}`). It sits between the rebuild killed with `pkill -9` at 16:49:47 on 14 Dec (the orphan drill) and the maintenance run at 18:20; the start of that failed step's line was never written. It is kept as written, because the log is evidence and is never edited; anyone parsing the log should skip lines that are not complete JSON. No job reads the log, and no figure in the documents comes from that line.
- `data_quality/export_check_cache.json` is written on every run but kept out of git: it records file sizes and times on one machine, not evidence.
