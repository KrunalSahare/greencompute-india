<#
.SYNOPSIS
  Verifies the CORE pipeline on your machine: tests, generator, pandas pipeline, quality checks.
  Add -BigData to also verify the Docker big-data stack (HDFS, Spark, Hive) if it is running.
.EXAMPLE
  powershell -ExecutionPolicy Bypass -File scripts\windows\verify.ps1
  powershell -ExecutionPolicy Bypass -File scripts\windows\verify.ps1 -BigData
#>
param([switch]$BigData)
$ErrorActionPreference = "Stop"
$root = (Resolve-Path (Join-Path $PSScriptRoot "..\..")).Path
Set-Location $root
$py = if (Test-Path ".venv\Scripts\python.exe") { ".venv\Scripts\python.exe" } else { "python" }
$results = @()
function Step([string]$name, [scriptblock]$block) {
  Write-Host "`n=== $name ===" -ForegroundColor Cyan
  & $block
  $ok = ($LASTEXITCODE -eq 0)
  $script:results += [pscustomobject]@{ Step = $name; Result = $(if ($ok) { "PASS" } else { "FAIL" }) }
}
Step "environment check"         { & $py scripts\gcctl.py env-check }
Step "pytest (unit + integration)" { & $py -m pytest -q }
Step "generate 10 facilities x 2 years" { & $py scripts\gcctl.py generate --facilities 10 --years 2 --seed 42 --name verify }
Step "local pipeline"            { & $py scripts\gcctl.py local-pipeline --run verify }
Step "quality checks"            { & $py -m pipeline.quality }
if ($BigData) {
  Step "big-data stack verification" { & $py scripts\gcctl.py bigdata verify }
}
Write-Host "`n=== SUMMARY ===" -ForegroundColor Cyan
$results | Format-Table -AutoSize
if ($results | Where-Object { $_.Result -eq "FAIL" }) { exit 1 }
