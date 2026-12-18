#!/usr/bin/env bash
# run_pipeline.sh - the whole pipeline, in order, timed end to end (run inside the spark container).
#   full rebuild (target < 20 min):  docker compose exec spark bash /home/jovyan/work/tools/run_pipeline.sh
#   one month    (target < 3 min):   ... run_pipeline.sh --month 2026-03
#   with a tuning profile:           ... run_pipeline.sh --profile p2_shuffle_32
# Order: 02 build -> 05 change request (full rebuild only; skips itself once applied)
#        -> 04 Finance corrections (re-applied after every rebuild; one month: that month only) -> 03 report.
# set -e stops at the first failure, so no later step ever runs on a half result.
set -Eeuo pipefail   # -E: the failure trap below also fires inside the steps() function
# defaults: full rebuild with Spark's default settings
MONTH=""; PROFILE="p0_defaults"
# read --month and --profile; anything else is an error
while [[ $# -gt 0 ]]; do case "$1" in --month) MONTH="$2"; shift 2;; --profile) PROFILE="$2"; shift 2;;
  *) echo "unknown argument $1"; exit 2;; esac; done
readonly MONTH PROFILE                           # fixed for the whole run from here on
# DIR = this tools folder (run_steps.py, profiles/ and ../reports are found from it)
DIR="$(cd "$(dirname "$0")" && pwd)"
readonly DIR
# one writer at a time: the Hadoop catalog has no locks (ADR-002). The lock lives on the lake volume,
# so a scheduled run and a manual one, or maintenance (schedule/), cannot write at the same time.
if command -v flock >/dev/null; then
  exec 9>/home/jovyan/lake/.writer.lock
  flock -n 9 || { echo "Another pipeline or maintenance run is writing; not starting. See runbooks/recovery.md 3a."; exit 75; }
else
  echo "warning: flock not found, so concurrent runs are not blocked"
fi
# each non-comment line of the profile becomes one "--conf key=value" for spark-submit
CONF=(); while IFS= read -r l; do [[ -n "$l" && "$l" != \#* ]] && CONF+=(--conf "$l"); done < "$DIR/profiles/$PROFILE.conf"
# the profile name is written into every runs.jsonl line, so timings can be grouped by profile
export KK_PROFILE="$PROFILE"
# one month is ~1/24 of the data: adaptive execution would merge its ~30 day-groups into ~7 big
# tasks for 4 cores (Spark UI, November run: write job 7 tasks, 45 s). 16 MB pieces keep ~20-30
# smaller tasks so all 4 cores stay busy. The full rebuild keeps the profile's setting.
[[ -n "$MONTH" ]] && CONF+=(--conf spark.sql.adaptive.advisoryPartitionSizeInBytes=16777216)
# all steps run in ONE Spark session (run_steps.py): Spark and Iceberg start once, not once per step
steps() { spark-submit "${CONF[@]}" "$DIR/run_steps.py" "$@"; }
t0=$(date +%s)                                   # start of the end-to-end timing
# if any step fails or is stopped, write a "failed" PIPELINE line, so an unfinished run is visible
# in runs.jsonl without reading the terminal (PM-01 follow-up), then exit with the step's error code
on_fail() { rc=$?
  printf '{"at": "%s", "job": "PIPELINE", "step": "%s", "seconds": %s, "profile": "%s", "copies": %s, "status": "failed", "exit_code": %s}\n' \
    "$(date '+%Y-%m-%d %H:%M:%S')" "${MONTH:-full}" "$(( $(date +%s) - t0 ))" "$PROFILE" "${KK_COPIES:-1}" "$rc" >> "$DIR/../reports/runs.jsonl"
  echo "PIPELINE ${MONTH:-full} FAILED (exit $rc): the tables may be part-way. Follow runbooks/recovery.md section 3a/4."
  exit "$rc"; }
trap on_fail ERR
if [[ -z "$MONTH" ]]; then
  steps "02_build_curated.py" "05_change_request.py" "04_apply_corrections.py" "03_marts_and_report.py"
else
  steps "02_build_curated.py --month $MONTH" "04_apply_corrections.py --month $MONTH" "03_marts_and_report.py --month $MONTH"
fi
# one PIPELINE line in runs.jsonl: the time the runtime report quotes
secs=$(( $(date +%s) - t0 ))
# written by bash, not Python: plain python3 here has no pyspark, so it cannot import common.py
printf '{"at": "%s", "job": "PIPELINE", "step": "%s", "seconds": %s, "profile": "%s", "copies": %s}\n' \
  "$(date '+%Y-%m-%d %H:%M:%S')" "${MONTH:-full}" "$secs" "$PROFILE" "${KK_COPIES:-1}" >> "$DIR/../reports/runs.jsonl"
echo "PIPELINE ${MONTH:-full} ($PROFILE): $secs s"
