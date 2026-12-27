# HF-Harvester — start script (Windows, PowerShell)
$ErrorActionPreference = "Stop"
Set-Location -Path $PSScriptRoot

# {1} Create venv if missing
if (-not (Test-Path "venv\Scripts\python.exe")) {
    Write-Host "First run: creating virtual environment"
    python -m venv venv
    if ($LASTEXITCODE -ne 0) {
        Write-Error "Could not create venv — is Python 3.10+ on PATH?"
        exit 1
    }
}

# {2} Install dependencies
Write-Host "Checking dependencies..."
& "venv\Scripts\python.exe" -m pip install --quiet --upgrade pip
& "venv\Scripts\python.exe" -m pip install --quiet -r requirements.txt

# {3} Launch
if (-not $env:HOST) { $env:HOST = "127.0.0.1" }
if (-not $env:PORT) { $env:PORT = "8346" }
Write-Host "Launching HF-Harvester on http://${env:HOST}:${env:PORT}"
& "venv\Scripts\python.exe" app.py --host $env:HOST --port $env:PORT
exit $LASTEXITCODE
