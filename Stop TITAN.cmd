@echo off
cd /d "%~dp0"
if exist ".titan-local\wsl-ready.json" type nul > ".titan-local\stop-wsl"
if exist ".titan-local\console.pid" type nul > ".titan-local\stop-console"
echo Requested shutdown of TITAN Phase V only.
