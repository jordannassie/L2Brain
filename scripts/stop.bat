@echo off
setlocal
cd /d "%~dp0\.."

echo Sending graceful shutdown to L2Brain (close console or Ctrl+C)...
for /f "tokens=2" %%a in ('tasklist /fi "WINDOWTITLE eq L2Brain*" /fo list ^| find "PID:"') do (
  taskkill /PID %%a /F >nul 2>&1
)

for /f "tokens=2" %%p in ('wmic process where "CommandLine like '%%-m l2brain%%'" get ProcessId 2^>nul ^| findstr [0-9]') do (
  taskkill /PID %%p /F >nul 2>&1
)

if exist l2brain.stopped del l2brain.stopped
if exist l2brain.pid del l2brain.pid
echo Stop requested. Parquet data flushes on service shutdown.
exit /b 0