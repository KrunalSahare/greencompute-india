<#
.SYNOPSIS
  One-time setup on Windows (PowerShell 5.1+): creates .venv, installs dependencies, creates .env, checks the environment.
.EXAMPLE
  powershell -ExecutionPolicy Bypass -File scripts\windows\setup.ps1
  powershell -ExecutionPolicy Bypass -File scripts\windows\setup.ps1 -WithSpark -WithMysql -WithKafka -WithHive
.NOTES
  STATUS: written, NOT executed (authoring environment had no PowerShell). Report any problem you hit.
#>
param(
  [switch]$WithSpark,   # local PySpark (needs Java 11/17 on PATH)
  [switch]$WithMysql,   # PyMySQL
  [switch]$WithKafka,   # kafka-python
  [switch]$WithHive     # PyHive
)
$ErrorActionPreference = "Stop"
$root = (Resolve-Path (Join-Path $PSScriptRoot "..\..")).Path
Set-Location $root

# 1. locate Python 3.10+
$pythonCmd = $null
foreach ($candidate in @(@("py", "-3"), @("python"), @("python3"))) {
  try {
    $exe = $candidate[0]; $rest = @($candidate | Select-Object -Skip 1)
    $v = & $exe @rest -c "import sys; print('%d.%d' % sys.version_info[:2])" 2>$null
    if ($LASTEXITCODE -eq 0 -and [version]$v -ge [version]"3.10") { $pythonCmd = $candidate; break }
  } catch { }
}
if (-not $pythonCmd) { throw "Python 3.10+ not found. Install from https://www.python.org/downloads/ and tick 'Add python.exe to PATH'." }
$exe = $pythonCmd[0]; $rest = @($pythonCmd | Select-Object -Skip 1)
Write-Host "Using Python: $exe $rest"

# 2. virtual environment
if (-not (Test-Path ".venv")) { & $exe @rest -m venv .venv; if ($LASTEXITCODE -ne 0) { throw "venv creation failed" } }
$venvPython = Join-Path $root ".venv\Scripts\python.exe"
& $venvPython -m pip install --upgrade pip
$files = @("requirements-dev.txt")
if ($WithSpark) { $files += "requirements-spark.txt" }
if ($WithMysql) { $files += "requirements-mysql.txt" }
if ($WithKafka) { $files += "requirements-kafka.txt" }
if ($WithHive)  { $files += "requirements-hive.txt" }
foreach ($f in $files) {
  Write-Host "Installing $f"
  & $venvPython -m pip install -r $f
  if ($LASTEXITCODE -ne 0) { throw "pip install -r $f failed" }
}

# 3. .env
if (-not (Test-Path ".env")) {
  Copy-Item ".env.example" ".env"
  Write-Host "Created .env - open it and set MYSQL_ROOT_PASSWORD and MYSQL_PASSWORD before using Docker profile 'core'."
}

# 4. environment report
& $venvPython scripts\gcctl.py env-check
Write-Host "`nNext: .\.venv\Scripts\Activate.ps1   then   powershell -File scripts\windows\verify.ps1"
