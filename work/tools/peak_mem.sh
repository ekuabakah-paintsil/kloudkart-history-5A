#!/usr/bin/env bash
# peak_mem.sh - record the peak memory of a container while it runs (host side).
#   bash work/tools/peak_mem.sh pandas-run  > work/reports/peak_pandas.txt &
#   docker compose --profile baseline run --rm pandas ; echo "exit=$?"
# Polls `docker stats` once a second for any container whose name contains the
# pattern and prints the highest memory seen when the container goes away.
# (Topic 1 continued: "the peak memory before it died" is number one of three.)
PAT="${1:-pandas-run}"; peak=0; seen=0; limit=""
while true; do
  line=$(docker stats --no-stream --format '{{.Name}} {{.MemUsage}}' 2>/dev/null | grep "$PAT" | head -1)
  if [[ -z "$line" ]]; then
    [[ $seen -eq 1 ]] && break; sleep 1; continue
  fi
  seen=1
  used=$(echo "$line" | awk '{print $2}'); limit=$(echo "$line" | awk '{print $4}')
  mib=$(python3 -c "import re,sys;v=sys.argv[1];n=float(re.findall(r'[0-9.]+',v)[0]);u=re.findall(r'[A-Za-z]+',v)[0];print(int(n*{'B':1/1048576,'KiB':1/1024,'MiB':1,'GiB':1024}.get(u,1)))" "$used")
  (( mib > peak )) && peak=$mib
  sleep 1
done
echo "peak_mib=$peak limit=$limit"
