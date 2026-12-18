@echo off
setlocal EnableDelayedExpansion
REM Safe update for ZIP-based installs (default: C:\L2Brain-main)
set "INSTALL=C:\L2Brain-main"
if exist "%~dp0..\python\l2brain" set "SRC=%~dp0.."
if defined SRC goto :run
if exist "%~dp0..\..\python\l2brain" set "SRC=%~dp0..\.."
:run
if not defined SRC (
  echo Place update sources in repo root or run from L2Brain package folder.
  exit /b 1
)
if not exist "%INSTALL%\data" (
  echo INSTALL folder not found: %INSTALL%
  echo Edit scripts\update.bat INSTALL path if needed.
  exit /b 1
)

echo Updating code into %INSTALL% (data preserved)...
robocopy "%SRC%\python\l2brain" "%INSTALL%\python\l2brain" /E /XO /NFL /NDL /NJH /NJS /nc /ns /np
robocopy "%SRC%\ninjatrader" "%INSTALL%\ninjatrader" /E /XO /NFL /NDL /NJH /NJS /nc /ns /np
if exist "%SRC%\Update.bat" copy /Y "%SRC%\Update.bat" "%INSTALL%\Update.bat" >nul
if exist "%SRC%\Start.bat" copy /Y "%SRC%\Start.bat" "%INSTALL%\Start.bat" >nul
if exist "%SRC%\Stop.bat" copy /Y "%SRC%\Stop.bat" "%INSTALL%\Stop.bat" >nul
if exist "%SRC%\Backup.bat" copy /Y "%SRC%\Backup.bat" "%INSTALL%\Backup.bat" >nul
if exist "%SRC%\Restore.bat" copy /Y "%SRC%\Restore.bat" "%INSTALL%\Restore.bat" >nul
robocopy "%SRC%\scripts" "%INSTALL%\scripts" /E /XO /NFL /NDL /NJH /NJS /nc /ns /np
copy /Y "%SRC%\README.md" "%INSTALL%\README.md" >nul
copy /Y "%SRC%\AGENTS.md" "%INSTALL%\AGENTS.md" >nul
copy /Y "%SRC%\ROADMAP.md" "%INSTALL%\ROADMAP.md" >nul

if exist "%INSTALL%\python\.venv\Scripts\activate.bat" (
  call "%INSTALL%\python\.venv\Scripts\activate.bat"
  pip install -e "%INSTALL%\python\.[dev]"
)
set "NT8_IND=%USERPROFILE%\Documents\NinjaTrader 8\bin\Custom\Indicators"
if exist "%NT8_IND%" (
  if exist "%INSTALL%\ninjatrader\Indicators\L2Brain.cs" (
    copy /Y "%INSTALL%\ninjatrader\Indicators\L2Brain.cs" "%NT8_IND%\L2Brain.cs" >nul
    echo Installed indicator to %NT8_IND%\L2Brain.cs
  )
) else (
  echo NinjaTrader Indicators folder not found — copy ninjatrader\Indicators\L2Brain.cs manually.
)
copy /Y "%INSTALL%\ninjatrader\Indicators\L2Brain.txt" "%INSTALL%\L2Brain.txt" >nul 2>nul
echo.
echo Update complete. Open NinjaScript Editor and press F5 to compile.
set L2BRAIN_RECORDER_ONLY=1
exit /b 0