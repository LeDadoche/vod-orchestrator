@echo off
chcp 65001 >nul
cd /d "%~dp0"
set PYTHON=python
if exist ".venv\Scripts\python.exe" set PYTHON=.venv\Scripts\python.exe
"%PYTHON%" sauvegarde_secrets.py %1
pause
