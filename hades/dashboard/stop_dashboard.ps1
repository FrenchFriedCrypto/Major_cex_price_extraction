param([Parameter(Mandatory=$true)][ValidateSet('demo','real')][string]$Mode)
$ErrorActionPreference = 'Stop'
& (Join-Path $PSScriptRoot '.venv\Scripts\python.exe') (Join-Path $PSScriptRoot 'launch.py') stop --mode $Mode
if ($LASTEXITCODE -ne 0) { throw 'Dashboard stop was not confirmed; no unrelated process was killed.' }
