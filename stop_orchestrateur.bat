@echo off
chcp 65001 >nul
cd /d "%~dp0"
echo --- Arret de l'orchestrateur ---

if exist orchestrateur.pid (
    set /p PID=<orchestrateur.pid
    echo Fermeture de l'orchestrateur (PID: %PID%) et de ses sous-processus (yt-dlp, streamlink, ffmpeg)...
    taskkill /T /F /PID %PID%
    del orchestrateur.pid
    echo Arret complet.
) else (
    echo Le fichier orchestrateur.pid est introuvable.
    echo L'orchestrateur ne tourne probablement pas, ou a deja ete arrete.
)
pause
