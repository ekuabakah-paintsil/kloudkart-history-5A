Every job writes its own evidence here when it runs: runs.jsonl (one line per timed step),
ui_<job>.json (Spark UI stage metrics), and the *.json / *.csv files named in the top-level README.md.
This folder starts empty; the documents quote only figures produced in it on the pinned containers.

Also kept here:
- promo_results_p0.csv, promo_results_runC.csv, promo_results_runD.csv, promo_results_p4old.csv
  (an earlier run on the p4 profile) and promo_results_final_check.csv: the promotion table saved
  after each tuning run. All five are byte-identical to promo_results.csv, which shows that no
  tuning step changed an answer (runtime report, tuning steps).
- ui_history_all_runs.png, ui_runA_stage7_events_read.png, ui_runB_stage7_events_read.png:
  Spark UI screenshots described in the runtime report (UI evidence).
- x3/: the same pipeline on every file read three times (runtime report, Spark at x3).
