@echo off
chcp 65001 >nul
echo Lancement de la Web UI (mode autonome)...
cd /d "%~dp0"
python web_ui.py
pause
