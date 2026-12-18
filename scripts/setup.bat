@echo off
setlocal EnableDelayedExpansion
cd /d "%~dp0\.."

where py >nul 2>&1 && set PY=py -3 || set PY=python
%PY% --version >nul 2>&1 || (echo Python 3.11+ required.& exit /b 1)

if not exist "python\.venv" (
  echo Creating virtual environment...
  %PY% -m venv python\.venv
)

call python\.venv\Scripts\activate.bat
python -m pip install --upgrade pip
pip install -e "python/.[dev]"

if not exist "data" mkdir data
if not exist "logs" mkdir logs

echo Setup complete.
echo Next: scripts\start.bat
exit /b 0