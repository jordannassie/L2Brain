@echo off
setlocal
set "INSTALL=C:\L2Brain-main"
if exist "%~dp0..\data" set "INSTALL=%~dp0.."
if "%~1"=="" (
  echo Usage: restore.bat path\to\l2brain-backup-YYYYMMDD-HHMMSS.zip
  exit /b 1
)
set "ZIP=%~1"
if not exist "%ZIP%" (
  echo File not found: %ZIP%
  exit /b 1
)
set "TARGET=%INSTALL%\data"
if not exist "%TARGET%" mkdir "%TARGET%"
powershell -NoProfile -Command "Expand-Archive -Path '%ZIP%' -DestinationPath '%INSTALL%' -Force"
echo Restored into %INSTALL%
echo Verify data\sessions and data\models on this machine.
exit /b 0