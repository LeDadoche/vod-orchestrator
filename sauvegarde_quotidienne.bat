@echo off
rem Sauvegarde quotidienne sans les secrets, lancee par le Planificateur de taches Windows.
rem Resultat dans logs\sauvegarde.log. Code retour 0 = archive creee et verifiee.
chcp 65001 >nul
cd /d "%~dp0"
set PYTHONUTF8=1
set PYTHON=python
if exist ".venv\Scripts\python.exe" set PYTHON=.venv\Scripts\python.exe
if not exist logs mkdir logs
"%PYTHON%" backup_critique.py --keep 14 >> logs\sauvegarde.log 2>&1
exit /b %ERRORLEVEL%
