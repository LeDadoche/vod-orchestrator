@echo off
chcp 65001 >nul
echo Starting VOD Orchestrator...
cd /d "%~dp0"
python orchestrateur.py
pause
