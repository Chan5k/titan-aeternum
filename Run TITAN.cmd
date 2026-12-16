@echo off
setlocal
cd /d "%~dp0"
echo Starting isolated TITAN Phase V checked release in Ubuntu WSL...
powershell.exe -NoProfile -ExecutionPolicy RemoteSigned -File tools\start-phase5.ps1
if errorlevel 1 goto failed
start "" "http://127.0.0.1:3094/"
exit /b 0
:failed
echo Phase V could not start. See docs\PHASE-V.md.
pause
exit /b 1
