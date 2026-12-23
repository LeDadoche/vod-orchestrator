"""
Controlled subprocess execution (Windows & Linux) with:
- Real-time streamed output reading (supports \\r and \\n, incremental UTF-8 decoding)
- Bounded memory ring-buffer (no RAM growth on large downloads/uploads)
- Global + inactivity watchdog timeouts + immediate cancellation via stop_event
- Centralized registry and zombie-free process tree termination (always calls proc.wait)
- Real-time progress parsers (youtubeuploader, yt-dlp, ffmpeg) for the Web UI
"""

import os
import re
import time
import codecs
import signal
import logging
import threading
import subprocess
from collections import deque
from dataclasses import dataclass, field
from typing import Callable, Optional

from vod_common import extraire_extrait_logs

logger = logging.getLogger("OrchestrateurVOD.Process")
IS_WINDOWS = os.name == "nt"


@dataclass
class ResultatCommande:
    returncode: int
    lignes: list = field(default_factory=list)
    sortie_extrait: str = ""
    raison_arret: Optional[str] = None
    duree_sec: float = 0.0

    @property
    def texte_combine(self):
        return "\n".join(self.lignes)


# ==============================================================================
# 1. TERMINAISON PROPRE D'ARBRE DE PROCESSUS (WINDOWS & LINUX, ANTI-ZOMBIES)
# ==============================================================================

def tuer_arbre_processus(proc_ou_pid, timeout_graceful=5.0):
    """
    Tue proprement un processus et ses enfants (Windows & Linux), et collecte son
    code retour via `proc.wait()` lorsqu'un objet `Popen` est fourni (évite tout zombie Linux).
    """
    proc = proc_ou_pid if isinstance(proc_ou_pid, subprocess.Popen) else None
    pid = proc.pid if proc is not None else int(proc_ou_pid or 0)
    if pid <= 0:
        return

    if proc is not None and proc.poll() is not None:
        return

    if IS_WINDOWS:
        res_tk = None
        try:
            res_tk = subprocess.run(
                ["taskkill", "/T", "/F", "/PID", str(pid)],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                timeout=10,
            )
        except Exception as e:
            logger.debug(f"taskkill failed for PID {pid}: {e}")
        if proc is not None:
            # Si taskkill a échoué (ou si le processus vit encore), TerminateProcess direct via handle Popen
            if proc.poll() is None and (res_tk is None or res_tk.returncode != 0):
                try:
                    proc.kill()
                except Exception:
                    pass
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                try:
                    proc.kill()
                    proc.wait(timeout=3)
                except Exception:
                    pass
            except Exception:
                pass
        return

    # POSIX / Linux : SIGTERM sur tout le groupe, puis wait() réel pour collecter le zombie
    pgid = None
    try:
        pgid = os.getpgid(pid)
        os.killpg(pgid, signal.SIGTERM)
    except ProcessLookupError:
        if proc is not None:
            try:
                proc.wait(timeout=1)
            except Exception:
                pass
        return
    except Exception as e:
        logger.debug(f"SIGTERM failed for process group {pid}: {e}")
        if proc is not None:
            try:
                proc.terminate()
            except Exception:
                pass

    if proc is not None:
        try:
            proc.wait(timeout=max(0.5, float(timeout_graceful)))
            return
        except subprocess.TimeoutExpired:
            pass
    else:
        fin = time.monotonic() + max(0.5, float(timeout_graceful))
        while time.monotonic() < fin:
            try:
                os.kill(pid, 0)
            except ProcessLookupError:
                return
            except OSError:
                return
            time.sleep(0.25)

    # Escalade SIGKILL si le processus n'a pas cédé
    try:
        if pgid is not None:
            os.killpg(pgid, signal.SIGKILL)
        else:
            os.kill(pid, signal.SIGKILL)
    except ProcessLookupError:
        pass
    except Exception as e:
        logger.debug(f"SIGKILL failed for process group {pid}: {e}")

    if proc is not None:
        try:
            proc.wait(timeout=3)
        except Exception:
            pass


# ==============================================================================
# 2. REGISTRE CENTRALISÉ DES SOUS-PROCESSUS ACTIFS
# ==============================================================================

class ProcessRegistry:
    """Suit tous les sous-processus gérés afin de garantir un arrêt propre sur SIGTERM/SIGINT."""

    def __init__(self):
        self._lock = threading.Lock()
        self._actifs = {}  # { pid: {"proc": Popen, "label": str, "started_at": float} }

    def enregistrer(self, proc, label=""):
        if proc is None:
            return
        with self._lock:
            self._actifs[proc.pid] = {
                "proc": proc,
                "label": label or str(proc.pid),
                "started_at": time.time(),
            }

    def desenregistrer(self, proc):
        if proc is None:
            return
        with self._lock:
            self._actifs.pop(proc.pid, None)

    def lister_actifs(self):
        with self._lock:
            return [
                {
                    "pid": pid,
                    "label": info["label"],
                    "started_at": info["started_at"],
                }
                for pid, info in self._actifs.items()
                if info["proc"].poll() is None
            ]

    def arreter_tous(self, timeout_graceful=5.0):
        with self._lock:
            snapshot = list(self._actifs.values())
            self._actifs.clear()
        for info in snapshot:
            proc = info["proc"]
            if proc.poll() is None:
                logger.info(f"[Shutdown] Terminating subprocess '{info['label']}' (PID {proc.pid})...")
                tuer_arbre_processus(proc, timeout_graceful=timeout_graceful)


# ==============================================================================
# 3. EXÉCUTION STREAMÉE (RING-BUFFER + TIMEOUTS + WATCHDOG + STOP_EVENT)
# ==============================================================================

def executer_commande_streamee(
    cmd,
    cwd=None,
    env=None,
    on_line: Optional[Callable[[str], None]] = None,
    timeout_global: Optional[float] = None,
    timeout_inactivite: Optional[float] = None,
    stop_event: Optional[threading.Event] = None,
    max_lignes_buffer: int = 200,
    registry: Optional[ProcessRegistry] = None,
    label: str = "",
):
    """
    Exécute une commande en lisant stdout+stderr en continu (y compris les lignes
    terminées par `\\r` comme les barres de progression), avec :
    - RAM bornée à `max_lignes_buffer` lignes
    - `timeout_global` (durée maximale totale)
    - `timeout_inactivite` (durée maximale sans aucune sortie)
    - `stop_event` (interruption immédiate sur SIGTERM / Ctrl+C)
    """
    t0 = time.monotonic()
    kwargs = {}
    if IS_WINDOWS:
        kwargs["creationflags"] = getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0)
    else:
        kwargs["start_new_session"] = True

    proc = subprocess.Popen(
        cmd,
        cwd=cwd,
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        bufsize=0,
        **kwargs,
    )
    if registry is not None:
        registry.enregistrer(proc, label=label or os.path.basename(str(cmd[0])))

    buffer_lignes = deque(maxlen=max(10, int(max_lignes_buffer)))
    done_event = threading.Event()
    etat_watchdog = {
        "last_activity": time.monotonic(),
        "raison_arret": None,
    }
    watchdog_lock = threading.Lock()

    def _watchdog():
        while not done_event.wait(timeout=0.5):
            if proc.poll() is not None:
                break
            maintenant = time.monotonic()
            raison = None
            if stop_event is not None and stop_event.is_set():
                raison = "stop_event"
            elif timeout_global is not None and (maintenant - t0) > float(timeout_global):
                raison = "timeout_global"
            else:
                with watchdog_lock:
                    inactif_sec = maintenant - etat_watchdog["last_activity"]
                if timeout_inactivite is not None and inactif_sec > float(timeout_inactivite):
                    raison = "timeout_inactivite"

            if raison is not None:
                with watchdog_lock:
                    if etat_watchdog["raison_arret"] is None:
                        etat_watchdog["raison_arret"] = raison
                logger.warning(
                    f"[Process] Interrupting '{label or cmd[0]}' (PID {proc.pid}): {raison}"
                )
                tuer_arbre_processus(proc, timeout_graceful=3.0)
                break

    t_watchdog = threading.Thread(
        target=_watchdog,
        name=f"Watchdog-{proc.pid}",
        daemon=True,
    )
    t_watchdog.start()

    decoder = codecs.getincrementaldecoder("utf-8")(errors="replace")
    restant = ""

    def _emettre_ligne(texte):
        propre = texte.strip()
        if not propre:
            return
        buffer_lignes.append(propre)
        if on_line is not None:
            try:
                on_line(propre)
            except Exception as e:
                logger.debug(f"[Process] on_line callback error ({label}): {e}")

    try:
        while True:
            chunk = proc.stdout.read(4096)
            if not chunk:
                break
            with watchdog_lock:
                etat_watchdog["last_activity"] = time.monotonic()

            morceau = decoder.decode(chunk, final=False)
            if not morceau:
                continue
            restant += morceau
            if "\r" in restant or "\n" in restant:
                # Sépare sur \r\n, \n ou \r tout en conservant le dernier fragment incomplet
                parties = re.split(r"\r\n|\n|\r", restant)
                restant = parties.pop()
                for p in parties:
                    _emettre_ligne(p)

        fin_txt = restant + decoder.decode(b"", final=True)
        if fin_txt:
            for p in re.split(r"\r\n|\n|\r", fin_txt):
                _emettre_ligne(p)
    finally:
        done_event.set()
        try:
            if proc.stdout:
                proc.stdout.close()
        except Exception:
            pass
        t_watchdog.join(timeout=3.0)
        if proc.poll() is None:
            try:
                proc.wait(timeout=5.0)
            except subprocess.TimeoutExpired:
                tuer_arbre_processus(proc, timeout_graceful=2.0)
        if registry is not None:
            registry.desenregistrer(proc)

    duree = round(time.monotonic() - t0, 2)
    lignes = list(buffer_lignes)
    with watchdog_lock:
        raison_arret = etat_watchdog["raison_arret"]
    rc = proc.returncode if proc.returncode is not None else -1
    if raison_arret is not None and rc == 0:
        rc = -1

    return ResultatCommande(
        returncode=rc,
        lignes=lignes,
        sortie_extrait=extraire_extrait_logs("\n".join(lignes), max_lignes=6),
        raison_arret=raison_arret,
        duree_sec=duree,
    )


# ==============================================================================
# 4. PARSEURS TEMPS RÉEL (YOUTUBEUPLOADER, YT-DLP, FFMPEG) POUR LOGS & WEB UI
# ==============================================================================

RE_YTU_PROGRESS = re.compile(
    r"Progress:\s*([0-9]+(?:\.[0-9]+)?)\s*Mbit/s"
    r"(?:\s*\(([0-9]+(?:\.[0-9]+)?)\s*MiB/s\))?,?\s*"
    r"([0-9]+)k\s*/\s*([0-9]+)k\s*\(([0-9]+(?:\.[0-9]+)?)%\)"
    r"(?:\s*ETA\s*([^\s,]+))?"
    r"(?:,?\s*Elapsed\s*((?:\d+h)?(?:\d+m)?\d+s))?",
    re.IGNORECASE,
)
RE_YTU_VIDEO_ID = re.compile(r"Video\s+ID\s*:\s*([A-Za-z0-9_-]{11})", re.IGNORECASE)
RE_YTU_PLAYLIST = re.compile(r'Video\s+added\s+to\s+playlist\s+"([^"]+)"\s+\(([^)]+)\)', re.IGNORECASE)

RE_YTDLP_PROGRESS = re.compile(
    r"\[download\]\s+([0-9]+(?:\.[0-9]+)?)%\s+of\s+~?\s*([0-9.]+[A-Za-z]+)"
    r"(?:\s+at\s+([^\s]+))?"
    r"(?:\s+ETA\s+([^\s]+))?",
    re.IGNORECASE,
)

RE_FFMPEG_PROGRESS = re.compile(
    r"size=\s*([0-9]+)\s*(kB|KiB|MB|MiB).*?time=(\d{2}):(\d{2}):(\d{2}(?:\.\d+)?)"
    r"(?:.*?speed=\s*([0-9.]+x))?",
    re.IGNORECASE,
)


def parser_progression_youtubeuploader(ligne):
    """
    Parse une ligne `Progress:` de `youtubeuploader`.
    Exemple réel :
      'Progress: 196.02 Mbit/s (23.37 MiB/s), 10811841k / 10811841k (100.0%) ETA   0s, Elapsed 7m39s'
    """
    if not ligne or "Progress:" not in ligne:
        return None
    m = RE_YTU_PROGRESS.search(ligne)
    if not m:
        return None
    mbps = float(m.group(1))
    mib_s = float(m.group(2)) if m.group(2) else round(mbps / 8.388608, 2)
    envoyes_kb = int(m.group(3))
    total_kb = int(m.group(4))
    pct = float(m.group(5))
    eta = (m.group(6) or "").strip()
    elapsed = (m.group(7) or "").strip()
    return {
        "mbps": mbps,
        "mib_s": mib_s,
        "envoyes_kb": envoyes_kb,
        "total_kb": total_kb,
        "envoyes_mo": round(envoyes_kb / 1024.0, 1),
        "total_mo": round(total_kb / 1024.0, 1),
        "pct": pct,
        "eta": eta,
        "elapsed": elapsed,
    }


def extraire_video_id_youtubeuploader(lignes_ou_texte):
    """Extrait l'ID vidéo YouTube (11 caractères) depuis la sortie de `youtubeuploader`."""
    texte = "\n".join(lignes_ou_texte) if isinstance(lignes_ou_texte, (list, tuple)) else str(lignes_ou_texte or "")
    m = RE_YTU_VIDEO_ID.search(texte)
    return m.group(1) if m else ""


def extraire_playlists_youtubeuploader(lignes_ou_texte):
    """Extrait la liste des `(nom_playlist, playlist_id)` confirmées par `youtubeuploader`."""
    texte = "\n".join(lignes_ou_texte) if isinstance(lignes_ou_texte, (list, tuple)) else str(lignes_ou_texte or "")
    return [(m.group(1), m.group(2)) for m in RE_YTU_PLAYLIST.finditer(texte)]


def parser_progression_ytdlp(ligne):
    """Parse une ligne `[download] 45.2% of ~10.45GiB at 42.10MiB/s ETA 02:18`."""
    if not ligne or "[download]" not in ligne:
        return None
    m = RE_YTDLP_PROGRESS.search(ligne)
    if not m:
        return None
    return {
        "pct": float(m.group(1)),
        "taille": m.group(2),
        "vitesse": (m.group(3) or "").strip(),
        "eta": (m.group(4) or "").strip(),
    }


def parser_progression_ffmpeg(ligne):
    """Parse une ligne de statut FFmpeg (`size=... time=HH:MM:SS.xx ... speed=24.5x`)."""
    if not ligne or "time=" not in ligne:
        return None
    m = RE_FFMPEG_PROGRESS.search(ligne)
    if not m:
        return None
    val_taille = int(m.group(1))
    unite = m.group(2).lower()
    size_mo = round(val_taille / 1024.0, 1) if unite in ("kb", "kib") else float(val_taille)
    time_sec = int(m.group(3)) * 3600 + int(m.group(4)) * 60 + float(m.group(5))
    return {
        "size_mo": size_mo,
        "time_sec": round(time_sec, 1),
        "speed": (m.group(6) or "").strip(),
    }
