@echo off
setlocal
cd /d "%~dp0\.."

if not exist "python\.venv\Scripts\activate.bat" (
  echo Run scripts\setup.bat first.
  exit /b 1
)

echo Starting L2Brain service (127.0.0.1:7878)...
start "L2Brain" cmd /k "%~dp0run_l2brain.cmd"
echo Started in a new console window with live status UI.
exit /b 0