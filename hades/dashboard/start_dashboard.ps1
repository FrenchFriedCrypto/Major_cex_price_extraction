param([Parameter(Mandatory=$true)][ValidateSet('demo','real')][string]$Mode, [int]$Port = 8765)
$ErrorActionPreference = 'Stop'
$dashboardPython = Join-Path $PSScriptRoot '.venv\Scripts\python.exe'
if (-not (Test-Path -LiteralPath $dashboardPython)) { throw 'Run the README setup commands first.' }
& $dashboardPython (Join-Path $PSScriptRoot 'launch.py') start --mode $Mode --port $Port
if ($LASTEXITCODE -ne 0) { throw 'Dashboard startup failed.' }
