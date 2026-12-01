<#
.SYNOPSIS  Control the Docker big-data stack (HDFS + Spark + Hive [+ Airflow, Kafka]).
.EXAMPLE
  scripts\windows\bigdata.ps1 up            # start HDFS, Spark, Hive
  scripts\windows\bigdata.ps1 pipeline      # upload -> Spark -> Hive -> export to data\processed\gold
  scripts\windows\bigdata.ps1 verify        # PASS/FAIL for every service
  scripts\windows\bigdata.ps1 airflow       # also start Airflow (http://localhost:8080)
  scripts\windows\bigdata.ps1 kafka         # start Kafka
  scripts\windows\bigdata.ps1 down          # stop everything (keeps data volumes)
  Docker Desktop: Settings > Resources > Memory should be >= 8 GB (10 GB with Airflow).
#>
param([Parameter(Mandatory = $true)][ValidateSet("up", "pipeline", "verify", "airflow", "kafka", "down", "status")][string]$Action,
      [string]$Run = "dev")
$ErrorActionPreference = "Stop"
Set-Location (Resolve-Path (Join-Path $PSScriptRoot "..\.."))
$py = if (Test-Path ".venv\Scripts\python.exe") { ".venv\Scripts\python.exe" } else { "python" }
switch ($Action) {
  "up"       { & $py scripts\gcctl.py up bigdata }
  "pipeline" { & $py scripts\gcctl.py bigdata pipeline --run $Run }
  "verify"   { & $py scripts\gcctl.py bigdata verify }
  "airflow"  { & $py scripts\gcctl.py up bigdata orchestration }
  "kafka"    { & $py scripts\gcctl.py up kafka }
  "down"     { & $py scripts\gcctl.py down }
  "status"   { & $py scripts\gcctl.py status }
}
exit $LASTEXITCODE
