#!/usr/bin/env bash
# bench.sh - run the pipeline N times with one tuning profile (inside the spark container).
#   docker compose restart spark       # so run 1 is "cold": new JVM, nothing cached
#   docker compose exec spark bash /home/jovyan/work/tools/bench.sh 3 p0_defaults [2026-03]
# The report uses run 1 (cold) and the median of runs 2..N (warm): one run is not a measurement.
# A failed run is recorded and the next run still starts; the exit code says if any failed.
set -uo pipefail
# $1 = number of runs (default 3), $2 = profile, $3 = optional month
failed=0
for i in $(seq 1 "${1:-3}"); do
  echo "=== run $i, profile ${2:-p0_defaults} ${3:+month $3}"
  # run_pipeline.sh writes its own PIPELINE line, "failed" included, to runs.jsonl
  if ! bash "$(dirname "$0")/run_pipeline.sh" --profile "${2:-p0_defaults}" ${3:+--month "$3"}; then
    echo "=== run $i FAILED (see runs.jsonl); continuing with the next run"
    failed=$((failed + 1))
  fi
done
echo "=== $failed of ${1:-3} runs failed"
exit $(( failed > 0 ))
