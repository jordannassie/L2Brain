@echo off
setlocal
cd /d "%~dp0\.."

if not exist "python\.venv\Scripts\activate.bat" (
  echo Run scripts\setup.bat first.
  exit /b 1
)

set L2BRAIN_DATA_DIR=%CD%\data
set L2BRAIN_HOST=127.0.0.1
set L2BRAIN_PORT=7878

call python\.venv\Scripts\activate.bat

if exist "l2brain.pid" (
  echo L2Brain may already be running. Use scripts\stop.bat first.
  exit /b 1
)

echo Starting L2Brain service on %L2BRAIN_HOST%:%L2BRAIN_PORT% ...
start "L2Brain" cmd /k "cd /d %CD% && call python\.venv\Scripts\activate.bat && set L2BRAIN_DATA_DIR=%L2BRAIN_DATA_DIR% && set L2BRAIN_HOST=%L2BRAIN_HOST% && set L2BRAIN_PORT=%L2BRAIN_PORT% && python -m l2brain"
echo Started in a new console window with live status UI.
exit /b 0