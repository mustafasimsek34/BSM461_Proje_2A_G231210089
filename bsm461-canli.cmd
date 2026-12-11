@echo off
powershell.exe -NoProfile -ExecutionPolicy Bypass -File "%~dp0canli.ps1" %*
exit /b %errorlevel%
