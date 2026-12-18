@echo off
setlocal
cd /d "%~dp0\.."

if not exist "python\.venv\Scripts\activate.bat" (
  echo Run scripts\setup.bat first.
  exit /b 1
)

set "L2BRAIN_DATA_DIR=%CD%\data"
set "L2BRAIN_HOST=127.0.0.1"
set "L2BRAIN_PORT=7878"

call python\.venv\Scripts\activate.bat
python -m l2brain