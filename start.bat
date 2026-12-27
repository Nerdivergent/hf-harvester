@echo off
REM HF-Harvester — start script (Windows, cmd)
setlocal

cd /d "%~dp0"

REM {1} Create venv if missing
if not exist "venv\Scripts\python.exe" (
    echo First run: creating virtual environment (venv\^)
    python -m venv venv
    if errorlevel 1 (
        echo ERROR: could not create venv. Is Python 3.10+ on PATH?
        pause
        exit /b 1
    )
)

REM {2} Install dependencies
echo Checking dependencies^...
call "venv\Scripts\python.exe" -m pip install --quiet --upgrade pip
call "venv\Scripts\python.exe" -m pip install --quiet -r requirements.txt

REM {3} Launch
set HOST=127.0.0.1
set PORT=8346
echo Launching HF-Harvester on http://%HOST%:%PORT%
"venv\Scripts\python.exe" app.py --host %HOST% --port %PORT%
pause
endlocal
