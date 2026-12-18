@echo off
setlocal
set "INSTALL=C:\L2Brain-main"
if exist "%~dp0..\data" set "INSTALL=%~dp0.."
set "BACKUP_DIR=%INSTALL%\backups"
if not exist "%BACKUP_DIR%" mkdir "%BACKUP_DIR%"
for /f %%i in ('powershell -NoProfile -Command "Get-Date -Format yyyyMMdd-HHmmss"') do set STAMP=%%i
set "OUT=%BACKUP_DIR%\l2brain-backup-%STAMP%.zip"
powershell -NoProfile -Command "Compress-Archive -Path @('%INSTALL%\data') -DestinationPath '%OUT%' -Force"
echo Backup written: %OUT%
exit /b 0