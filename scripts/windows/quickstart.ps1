<#
.SYNOPSIS  Generate the default dev dataset, run the local pipeline and open the dashboard.
.EXAMPLE   powershell -ExecutionPolicy Bypass -File scripts\windows\quickstart.ps1
#>
param([int]$Facilities = 10, [int]$Years = 2, [switch]$NoDashboard)
$ErrorActionPreference = "Stop"
Set-Location (Resolve-Path (Join-Path $PSScriptRoot "..\.."))
$py = if (Test-Path ".venv\Scripts\python.exe") { ".venv\Scripts\python.exe" } else { "python" }
& $py scripts\gcctl.py generate --facilities $Facilities --years $Years --seed 42 --name dev
if ($LASTEXITCODE -ne 0) { throw "generation failed" }
& $py scripts\gcctl.py local-pipeline --run dev
if ($LASTEXITCODE -ne 0) { throw "pipeline failed" }
if (-not $NoDashboard) { & $py scripts\gcctl.py dashboard }
