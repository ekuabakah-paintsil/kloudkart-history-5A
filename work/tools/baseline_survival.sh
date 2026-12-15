#!/usr/bin/env bash
# baseline_survival.sh - "the largest scale that survives" (host side, run from
# the lab folder). For each scale: generate that size of history for YOUR
# cohort (new folder, the real history is never touched), run Adwoa's script
# on the 2 GB laptop, and record exit code, seconds and peak memory.
#   bash work/tools/baseline_survival.sh 0.01 0.02 0.03 0.05 0.1 1.0
# 1.0 means the real history (data/history). Exit 137 = killed for memory.
set -u
OUT=work/reports/baseline_survival.csv
[[ -f $OUT ]] || echo "scale,dataset,exit_code,seconds,peak_mib,limit" > $OUT
for s in "$@"; do
  if [[ "$s" == "1.0" ]]; then ds=history; else ds="scale_$s"
    docker compose exec -T spark bash -c "test -d /home/jovyan/data/$ds || python /home/jovyan/tools/generate_history.py --cohort \"\$COHORT\" --out /home/jovyan/data/$ds --scale $s"
  fi
  bash work/tools/peak_mem.sh pandas-run > /tmp/peak_$s.txt &
  pm=$!
  t0=$(date +%s)
  BASELINE_DATASET=$ds docker compose --profile baseline run --rm pandas > work/reports/baseline_${ds}.log 2>&1
  code=$?
  t1=$(date +%s)
  wait $pm
  peak=$(sed -n 's/peak_mib=\([0-9]*\).*/\1/p' /tmp/peak_$s.txt); lim=$(sed -n 's/.*limit=//p' /tmp/peak_$s.txt)
  echo "$s,$ds,$code,$((t1-t0)),$peak,$lim" | tee -a $OUT
done
