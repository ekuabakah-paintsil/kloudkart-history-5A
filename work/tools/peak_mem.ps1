# peak_mem.ps1 - highest memory a container reached while it ran (Windows PowerShell, host side).
#   Start-Job { & .\work\tools\peak_mem.ps1 } ; docker compose --profile baseline run --rm pandas
# Polls `docker stats` once a second for a container whose name contains the pattern and
# prints the peak in MiB when it stops. Spikes shorter than a second can be missed.
param([string]$Pattern = "pandas-run")
# $seen: the container has appeared at least once (so we wait for it to start, then stop when it ends)
$peak = 0; $seen = $false
while ($true) {
  # one snapshot of every container's memory, e.g. "kloudkart-pandas-run-1a2b 812.4MiB / 2GiB"
  $line = docker stats --no-stream --format "{{.Name}} {{.MemUsage}}" | Select-String $Pattern | Select-Object -First 1
  if (-not $line) { if ($seen) { break } else { Start-Sleep 1; continue } }
  $seen = $true
  # the used part ("812.4MiB"), converted to MiB whatever unit docker printed
  $used = $line.ToString().Split(" ")[1]
  $n = [double]([regex]::Match($used, "[0-9.]+").Value)
  $mib = switch -regex ($used) { "GiB" { $n * 1024 } "KiB" { $n / 1024 } "^[0-9.]+B$" { $n / 1MB } default { $n } }
  # keep the highest value seen so far
  if ($mib -gt $peak) { $peak = [int]$mib }
  Start-Sleep 1
}
$peak
