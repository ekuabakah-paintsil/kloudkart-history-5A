# peak_mem.ps1 - highest memory a container reached while it ran (Windows PowerShell, host side).
#   Start-Job { & .\work\tools\peak_mem.ps1 } ; docker compose --profile baseline run --rm pandas
# Polls `docker stats` once a second for a container whose name contains the pattern and
# prints the peak in MiB when it stops. Spikes shorter than a second can be missed.
param([string]$Pattern = "pandas-run")
# docker prints memory with its own unit ("812.4MiB", "1.2GiB", "640KiB", "900B"): convert any of them to MiB
function ConvertTo-MiB([string]$used) {
  $n = [double]([regex]::Match($used, "[0-9.]+").Value)
  if ($used -match "GiB$") { return $n * 1024 }     # 1 GiB = 1024 MiB
  if ($used -match "MiB$") { return $n }
  if ($used -match "KiB$") { return $n / 1024 }     # 1024 KiB = 1 MiB
  return $n / 1MB                                    # plain bytes, e.g. "900B"
}
# $seen: the container has appeared at least once (so we wait for it to start, then stop when it ends)
$peak = 0; $seen = $false
while ($true) {
  # one snapshot of every container's memory, e.g. "kloudkart-pandas-run-1a2b 812.4MiB / 2GiB"
  $line = docker stats --no-stream --format "{{.Name}} {{.MemUsage}}" | Select-String $Pattern | Select-Object -First 1
  if (-not $line) { if ($seen) { break } else { Start-Sleep 1; continue } }
  $seen = $true
  # the used part ("812.4MiB"), converted to MiB
  $mib = ConvertTo-MiB $line.ToString().Split(" ")[1]
  # keep the highest value seen so far
  if ($mib -gt $peak) { $peak = [int]$mib }
  Start-Sleep 1
}
$peak
