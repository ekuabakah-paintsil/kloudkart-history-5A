#!/usr/bin/env bash
# gen_scale.sh - generate a smaller copy of YOUR cohort's history in a new folder (inside the spark container).
#   docker compose exec -T spark bash /home/jovyan/work/tools/gen_scale.sh 0.05   ->  /home/jovyan/data/scale_0.05
# Used to find the largest history Adwoa's script survives. The real history is never touched.
set -euo pipefail
# $1 = the scale, e.g. 0.05 = 5% of the full history
OUT="/home/jovyan/data/scale_$1"
# generated only once: skipped if the folder already exists ($COHORT comes from .env)
[[ -d "$OUT" ]] || python /home/jovyan/tools/generate_history.py --cohort "$COHORT" --out "$OUT" --scale "$1"
