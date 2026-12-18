# Scheduled runs for the curated history (Windows Task Scheduler).
#
#   monthly (12th, 02:30): reprocess LAST month. Its orders are exported on the 2nd and the
#                          new platform's late events arrive up to the 11th, so by the 12th the
#                          month is complete (data_findings F-07).
#   weekly (Sunday 03:30): table maintenance: compaction, snapshot expiry, orphan clean-up.
#
# Register once (PowerShell as the user who runs Docker Desktop):
#   $dir = "C:\path\to\kloudkart-history"
#   schtasks /Create /TN "KloudKart monthly reprocess" /SC MONTHLY /D 12 /ST 02:30 `
#     /TR "powershell -NoProfile -ExecutionPolicy Bypass -File `"$dir\schedule\monthly_and_weekly.ps1`" monthly"
#   schtasks /Create /TN "KloudKart weekly maintenance" /SC WEEKLY /D SUN /ST 03:30 `
#     /TR "powershell -NoProfile -ExecutionPolicy Bypass -File `"$dir\schedule\monthly_and_weekly.ps1`" weekly"
#
# Each run appends its output to schedule\logs\<date>_<kind>.log and exits with the job's exit
# code, so Task Scheduler's "Last Run Result" shows a failure. The run itself also writes a
# PIPELINE line (finished, or "failed") to work\reports\runs.jsonl: runbook section 3a.
param([Parameter(Mandatory)][ValidateSet("monthly", "weekly")][string]$Kind)

$project = Split-Path -Parent $PSScriptRoot          # the folder that holds docker-compose.yml
Set-Location $project
New-Item -ItemType Directory -Force -Path "schedule\logs" | Out-Null
$log = "schedule\logs\$(Get-Date -Format 'yyyy-MM-dd')_$Kind.log"

if ($Kind -eq "monthly") {
    $month = (Get-Date).AddMonths(-1).ToString("yyyy-MM")
    # -T: no terminal is attached when the scheduler runs this; run_pipeline.sh takes the writer lock itself
    docker compose exec -T spark bash /home/jovyan/work/tools/run_pipeline.sh --profile p4_final --month $month *>> $log
} else {
    # flock -n takes the same writer lock as run_pipeline.sh (one writer at a time, ADR-002), so maintenance,
    # and its --delete-orphans, does not start while a reprocess is still writing
    docker compose exec -T spark flock -n /home/jovyan/lake/.writer.lock spark-submit /home/jovyan/work/jobs/06_maintenance.py --keep-days 7 --keep-last 5 --delete-orphans *>> $log
}
exit $LASTEXITCODE
