#!/usr/bin/env bash
# gen_scale.sh - generate a smaller copy of YOUR cohort's history in a new folder (inside the spark container).
#   docker compose exec -T spark bash /home/jovyan/work/tools/gen_scale.sh 0.05   ->  /home/jovyan/data/scale_0.05
# Used to find the largest history Adwoa's script survives. The real history is never touched.
set -euo pipefail
# paths are the container's own mounts (docker-compose.yml): data/ for exports, tools/ for the generator
# $1 = the scale, e.g. 0.05 = 5% of the full history
SCALE="${1:?usage: gen_scale.sh <scale>, e.g. 0.05}"
: "${COHORT:?COHORT is not set: it comes from .env (see .env.example)}"
readonly SCALE OUT="/home/jovyan/data/scale_$SCALE"
# generated once; a .complete marker is written only after the generator finished, so a copy
# left half-made by an interrupted run is never reused as if it were whole
if [[ -f "$OUT/.complete" ]]; then echo "$OUT already complete, reused"; exit 0; fi
if [[ -d "$OUT" ]]; then
  echo "$OUT exists but is incomplete (no .complete marker). Delete it yourself, then re-run."; exit 1
fi
python /home/jovyan/tools/generate_history.py --cohort "$COHORT" --out "$OUT" --scale "$SCALE"
touch "$OUT/.complete"
