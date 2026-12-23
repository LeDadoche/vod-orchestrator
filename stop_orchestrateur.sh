#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"

PID_FILE="${ORCH_STATE_DIR:-.}/orchestrateur.pid"
if [[ ! -f "$PID_FILE" ]]; then
    echo "$PID_FILE introuvable : l'orchestrateur ne semble pas actif."
    exit 0
fi

PID=$(cat "$PID_FILE" | tr -d '[:space:]')
if [[ ! "$PID" =~ ^[0-9]+$ ]]; then
    echo "Contenu PID invalide ($PID), nettoyage."
    rm -f "$PID_FILE"
    exit 0
fi

if kill -0 "$PID" 2>/dev/null; then
    # Vérifie que le PID appartient bien à orchestrateur.py (évite de tuer un PID recyclé après crash)
    if [[ -r "/proc/$PID/cmdline" ]] && ! tr '\0' ' ' < "/proc/$PID/cmdline" | grep -q "orchestrateur.py"; then
        echo "Le PID $PID ne correspond plus à orchestrateur.py (PID recyclé). Nettoyage uniquement."
        rm -f "$PID_FILE"
        exit 0
    fi

    echo "Envoi de SIGTERM à l'orchestrateur (PID: $PID)..."
    kill -TERM "$PID"
    for _ in $(seq 1 20); do
        if ! kill -0 "$PID" 2>/dev/null; then
            echo "Arrêt propre confirmé."
            exit 0
        fi
        sleep 1
    done
    echo "Timeout dépassé, arrêt forcé (SIGKILL)..."
    kill -KILL "$PID" || true
fi
rm -f "$PID_FILE"
echo "Arrêt terminé."
