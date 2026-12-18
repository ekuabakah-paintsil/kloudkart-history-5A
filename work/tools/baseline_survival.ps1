# baseline_survival.ps1 - Adwoa's script on the 2 GB "laptop" at growing sizes (Windows PowerShell, lab folder).
#   .\work\tools\baseline_survival.ps1 0.01,0.02,0.05,0.1,1
# For each size: generate it (1.0 = the real history), run her unchanged script, and record
# the exit code (137 = killed for running out of memory), seconds and peak memory.
# Peak memory is sampled once a second, so a run killed within a second of a spike can show less than 2 GB.
param([string[]]$Scales = @("0.01", "0.02", "0.05", "0.1", "1.0"))
# work from the lab folder (two levels above this script), wherever the script is started from,
# like schedule\monthly_and_weekly.ps1; the caller's folder is restored at the end
Push-Location (Split-Path -Parent (Split-Path -Parent $PSScriptRoot))
try {
  # results file; the header is written only the first time
  $dir = "work\reports\single_machine"
  New-Item -ItemType Directory -Force $dir | Out-Null
  $out = "$dir\baseline_survival.csv"
  # plain ASCII throughout: PowerShell 5's default for appending (UTF-16) would mix two encodings in one file
  if (-not (Test-Path $out)) { "scale,dataset,exit_code,seconds,peak_mib" | Set-Content $out -Encoding ascii }
  foreach ($s in $Scales) {
    # 1 (or 1.0) = the real history; anything smaller is generated into its own scale_ folder.
    # Compared as a number: PowerShell may pass "1.0" on as "1".
    $full = ([double]$s -eq 1)
    $ds = if ($full) { "history" } else { "scale_$s" }
    if (-not $full) { docker compose exec -T spark bash /home/jovyan/work/tools/gen_scale.sh $s }
    # peak_mem.ps1 runs in the background and watches the laptop container while it works
    $watch = Start-Job -ArgumentList $PWD { param($dir) Set-Location $dir; & .\work\tools\peak_mem.ps1 }
    # docker-compose.yml passes this to her script as the data folder to read
    $env:BASELINE_DATASET = $ds
    $t0 = Get-Date
    # 2>&1 keeps her script's error output too (a killed run ends with no Python error, just exit 137);
    # "$_" keeps only each line's text, so docker's progress messages on stderr are not logged as PowerShell errors
    docker compose --profile baseline run --rm pandas 2>&1 | ForEach-Object { "$_" } | Out-File "$dir\baseline_$ds.log" -Encoding ascii
    $code = $LASTEXITCODE                              # 0 = finished, 137 = killed for running out of memory
    $secs = [int]((Get-Date) - $t0).TotalSeconds
    # the background job prints the peak when the container stops
    $peak = (Receive-Job $watch -Wait -AutoRemoveJob | Select-Object -Last 1)
    Remove-Item Env:\BASELINE_DATASET
    # one line per size: printed and appended to the CSV
    $line = "$s,$ds,$code,$secs,$peak"
    $line; Add-Content $out $line -Encoding ascii
  }
} finally { Pop-Location }
