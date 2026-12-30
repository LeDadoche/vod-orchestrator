@echo off
setlocal
chcp 65001 >nul
cd /d "%~dp0"
echo --- Arret de l'orchestrateur ---
echo.

set "PID_FILE=orchestrateur.pid"
if defined ORCH_STATE_DIR set "PID_FILE=%ORCH_STATE_DIR%\orchestrateur.pid"
set "ORCH_PID="
set "TK_ERREUR=0"
set "CODE_SORTIE=1"

if not exist "%PID_FILE%" goto pid_absent
set /p ORCH_PID=<"%PID_FILE%"

rem Le PID doit etre celui de orchestrateur.py : Windows peut l'avoir
rem reattribue a un autre programme apres un plantage.
call :etat_pid
if "%ETAT%"=="10" goto arreter
if "%ETAT%"=="11" goto pid_perime
if "%ETAT%"=="12" goto pid_perime
if "%ETAT%"=="14" goto pid_perime
echo ECHEC : impossible de verifier a quel programme correspond le PID enregistre.
echo Rien n'a ete arrete. Relancez ce script en tant qu'administrateur,
echo ou faites Ctrl+C dans la fenetre de l'orchestrateur.
goto fin

:arreter
echo Fermeture de l'orchestrateur (PID: %ORCH_PID%) et de ses sous-processus (yt-dlp, streamlink, ffmpeg)...
taskkill /T /F /PID %ORCH_PID%
if errorlevel 1 set "TK_ERREUR=1"

rem Le succes n'est annonce que si le processus a vraiment disparu.
set "ESSAIS=0"
:attendre
call :etat_pid
if "%ETAT%"=="11" goto arret_confirme
if "%ETAT%"=="12" goto arret_confirme
set /a ESSAIS+=1
if %ESSAIS% GEQ 10 goto arret_echoue
ping -n 2 127.0.0.1 >nul
goto attendre

:arret_confirme
if exist "%PID_FILE%" del "%PID_FILE%"
if "%TK_ERREUR%"=="1" goto arret_partiel
echo Arret complet : le processus %ORCH_PID% n'existe plus.
set "CODE_SORTIE=0"
goto fin

:arret_partiel
echo L'orchestrateur est arrete, mais Windows a signale une erreur ci-dessus.
echo Verifiez dans le Gestionnaire des taches qu'il ne reste ni yt-dlp, ni streamlink, ni ffmpeg.
goto fin

:arret_echoue
echo ECHEC : l'arret du processus %ORCH_PID% n'a pas pu etre confirme.
echo Le fichier %PID_FILE% est conserve. Relancez ce script en tant qu'administrateur.
goto fin

:pid_perime
echo Le PID enregistre n'est pas celui d'un orchestrateur en cours : rien n'a ete arrete.
del "%PID_FILE%"
goto chercher

:pid_absent
echo Le fichier %PID_FILE% est introuvable.

:chercher
rem Le fichier PID peut manquer ou etre perime (plantage, arret rate) :
rem l'orchestrateur peut donc tourner sans etre reference par ce fichier.
call :chercher_orchestrateur
if "%ETAT%"=="21" goto aucun
if "%ETAT%"=="20" goto trouve
echo Impossible de verifier si un orchestrateur tourne encore.
goto fin

:aucun
echo Aucun orchestrateur en cours n'a ete trouve.
set "CODE_SORTIE=0"
goto fin

:trouve
echo ATTENTION : un orchestrateur semble encore tourner (PID ci-dessus).
echo Il n'a pas ete arrete. Faites Ctrl+C dans sa fenetre pour le fermer.

:fin
echo.
pause
exit /b %CODE_SORTIE%

rem ETAT : 10 = orchestrateur, 11 = PID inexistant, 12 = autre programme,
rem        14 = contenu du fichier PID invalide, autre = verification impossible
:etat_pid
powershell -NoProfile -NonInteractive -Command "$ErrorActionPreference='Stop'; try { $t=([string]$env:ORCH_PID).Trim(); if ($t -notmatch '^[0-9]{1,9}$') { exit 14 }; $p=Get-CimInstance Win32_Process -Filter ('ProcessId='+$t); if (-not $p) { exit 11 }; if (-not $p.CommandLine) { exit 13 }; if ($p.Name -like 'py*' -and $p.CommandLine -match '(^|[\s\\/\x22])orchestrateur\.py(\s|\x22|$)') { exit 10 }; exit 12 } catch { exit 13 }"
set "ETAT=%ERRORLEVEL%"
exit /b 0

rem ETAT : 20 = au moins un trouve (PID affiche), 21 = aucun, autre = verification impossible
:chercher_orchestrateur
powershell -NoProfile -NonInteractive -Command "$ErrorActionPreference='Stop'; try { $py=@(Get-CimInstance Win32_Process | Where-Object { $_.Name -like 'py*' }); $l=@($py | Where-Object { $_.CommandLine -match '(^|[\s\\/\x22])orchestrateur\.py(\s|\x22|$)' }); if ($l.Count -eq 0) { if (@($py | Where-Object { -not $_.CommandLine }).Count -gt 0) { exit 23 }; exit 21 }; $l | ForEach-Object { Write-Host ('PID ' + $_.ProcessId) }; exit 20 } catch { exit 23 }"
set "ETAT=%ERRORLEVEL%"
exit /b 0
