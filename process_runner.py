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
# 4. PARSEURS TEMPS RÉEL (YOUTUBEUPLOADER, YT-DLP, CVDV2, FFMPEG) POUR LOGS & WEB UI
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
    r"(?:\s+at\s+(Unknown\s+B/s|[^\s]+))?"
    r"(?:\s+ETA\s+([^\s]+))?",
    re.IGNORECASE,
)
RE_YTDLP_SIZE_ONLY = re.compile(
    r"\[download\]\s+([0-9]+(?:\.[0-9]+)?\s*[A-Za-z]+)\s+at\s+(Unknown\s+B/s|[^\s]+)",
    re.IGNORECASE,
)

RE_CVDV2_PROGRESS = re.compile(
    r"진행률\s*([0-9]+(?:\.[0-9]+)?)\s*%"
    r"(?:\s*\|\s*속도\s*([^|]+))?"
    r"(?:\s*\|\s*남은시간\s*([^|]+))?"
    r"(?:\s*\|\s*누적\s*([0-9,]+)\s*bytes)?",
    re.IGNORECASE,
)

RE_FFMPEG_PROGRESS = re.compile(
    r"(?:L?size)=\s*([0-9]+|N/A)\s*(kB|KiB|MB|MiB|GB|GiB|B)?.*?time=(\d{2}):(\d{2}):(\d{2}(?:\.\d+)?)"
    r"(?:.*?speed=\s*([0-9.]+x|N/A))?",
    re.IGNORECASE,
)

RE_SIZE_TOKEN = re.compile(r"^\s*([0-9]+(?:\.[0-9]+)?)\s*([A-Za-z]+)?\s*$")
RE_HMS_ETA = re.compile(r"^(?:(\d+):)?(\d{1,2}):(\d{2})$")
RE_COMPACT_ETA = re.compile(r"^(?:(\d+)h)?(?:(\d+)m)?(?:(\d+)s)$", re.IGNORECASE)

_SIZE_MULTIPLIERS = {
    "": 1,
    "b": 1,
    "k": 1024,
    "kb": 1024,
    "kib": 1024,
    "m": 1024 ** 2,
    "mb": 1024 ** 2,
    "mib": 1024 ** 2,
    "g": 1024 ** 3,
    "gb": 1024 ** 3,
    "gib": 1024 ** 3,
    "t": 1024 ** 4,
    "tb": 1024 ** 4,
    "tib": 1024 ** 4,
}


def parse_size_to_bytes(size_str) -> Optional[int]:
    """Convertit un libellé de taille ('10.45GiB', '512kB', '123456') en octets."""
    if size_str is None:
        return None
    s = str(size_str).replace(",", "").strip()
    if not s or s.upper() in ("N/A", "UNKNOWN"):
        return None
    m = RE_SIZE_TOKEN.match(s)
    if not m:
        return None
    val = float(m.group(1))
    unit = (m.group(2) or "").lower()
    mult = _SIZE_MULTIPLIERS.get(unit)
    if mult is None:
        return None
    return max(0, int(round(val * mult)))


def parse_eta_to_seconds(eta_str) -> Optional[int]:
    """Convertit un ETA ('02:18', '01:02:18', '7m39s', '45s') en secondes entières."""
    if eta_str is None:
        return None
    s = str(eta_str).strip()
    if not s or s.lower() in ("n/a", "unknown", "--", "--:--"):
        return None
    m_hms = RE_HMS_ETA.match(s)
    if m_hms:
        h = int(m_hms.group(1) or 0)
        mn = int(m_hms.group(2))
        sec = int(m_hms.group(3))
        return h * 3600 + mn * 60 + sec
    m_cmp = RE_COMPACT_ETA.match(s)
    if m_cmp and any(m_cmp.groups()):
        h = int(m_cmp.group(1) or 0)
        mn = int(m_cmp.group(2) or 0)
        sec = int(m_cmp.group(3) or 0)
        return h * 3600 + mn * 60 + sec
    return None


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
        "percent": pct,
        "speed": f"{mbps:.1f} Mbps",
        "downloaded_bytes": envoyes_kb * 1024,
        "total_bytes": total_kb * 1024 if total_kb > 0 else None,
        "eta_sec": parse_eta_to_seconds(eta),
        "indeterminate": False,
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


def parser_progression_ytdlp_detaillee(ligne):
    """
    Parse détaillé d'une ligne `[download]` de `yt-dlp` avec métriques normalisées pour le pipeline :
    - `[download]  45.2% of ~10.45GiB at 42.10MiB/s ETA 02:18 (frag 120/265)`
    - `[download]  125.40MiB at 18.20MiB/s (00:00:07)` (sans taille totale -> indéterminé)
    """
    if not ligne or "[download]" not in ligne:
        return None
    m = RE_YTDLP_PROGRESS.search(ligne)
    if m:
        pct = float(m.group(1))
        taille = m.group(2)
        vitesse_raw = (m.group(3) or "").strip()
        eta_raw = (m.group(4) or "").strip()
        vitesse = "" if vitesse_raw.lower().startswith("unknown") else vitesse_raw
        eta = "" if eta_raw.lower().startswith("unknown") else eta_raw
        total_bytes = parse_size_to_bytes(taille)
        dl_bytes = int(round(total_bytes * (pct / 100.0))) if total_bytes is not None else None
        return {
            "pct": pct,
            "taille": taille,
            "vitesse": vitesse,
            "eta": eta,
            "percent": pct,
            "speed": vitesse,
            "downloaded_bytes": dl_bytes,
            "total_bytes": total_bytes,
            "eta_sec": parse_eta_to_seconds(eta),
            "indeterminate": False,
        }

    m_sz = RE_YTDLP_SIZE_ONLY.search(ligne)
    if m_sz:
        taille = m_sz.group(1).replace(" ", "")
        vitesse_raw = (m_sz.group(2) or "").strip()
        vitesse = "" if vitesse_raw.lower().startswith("unknown") else vitesse_raw
        dl_bytes = parse_size_to_bytes(taille)
        if dl_bytes is not None:
            return {
                "pct": None,
                "taille": taille,
                "vitesse": vitesse,
                "eta": "",
                "percent": None,
                "speed": vitesse,
                "downloaded_bytes": dl_bytes,
                "total_bytes": None,
                "eta_sec": None,
                "indeterminate": True,
            }
    return None


def normaliser_progression_pipeline(prog) -> dict:
    """Convertit un dict de progression hétérogène (yt-dlp/CvDv2/FFmpeg/youtubeuploader) en format pipeline unifié."""
    if not isinstance(prog, dict):
        return {}
    percent = prog.get("percent")
    if percent is None and prog.get("pct") is not None:
        percent = prog.get("pct")
    speed = prog.get("speed") or prog.get("vitesse") or ""
    dl_bytes = prog.get("downloaded_bytes")
    tot_bytes = prog.get("total_bytes")
    if tot_bytes is None and prog.get("taille"):
        tot_bytes = parse_size_to_bytes(prog.get("taille"))
    if dl_bytes is None and tot_bytes is not None and percent is not None:
        try:
            dl_bytes = int(round(tot_bytes * (float(percent) / 100.0)))
        except (TypeError, ValueError):
            dl_bytes = None
    if dl_bytes is None and prog.get("size_mo"):
        try:
            dl_bytes = int(round(float(prog["size_mo"]) * 1024 * 1024))
        except (TypeError, ValueError):
            dl_bytes = None
    eta_sec = prog.get("eta_sec")
    if eta_sec is None and prog.get("eta"):
        eta_sec = parse_eta_to_seconds(prog.get("eta"))
    indet = prog.get("indeterminate")
    if indet is None:
        indet = (percent is None)
    return {
        "percent": percent,
        "speed": str(speed or "").strip(),
        "downloaded_bytes": dl_bytes,
        "total_bytes": tot_bytes,
        "eta_sec": eta_sec,
        "indeterminate": bool(indet),
    }


def parser_progression_cvdv2(ligne):
    """
    Parse une ligne de progression de `chzzk-vod-downloader-v2` (`scripts/headless_download.py`).
    Exemple réel :
      '2026-12-25 19:40:01,123 - INFO - [headless] - 진행률  42% | 속도 38.4 MB/s | 남은시간 00:04:12 | 누적 1234567890 bytes'
    """
    if not ligne or "진행률" not in ligne:
        return None
    m = RE_CVDV2_PROGRESS.search(ligne)
    if not m:
        return None
    pct = float(m.group(1))
    speed_raw = (m.group(2) or "").strip()
    eta_raw = (m.group(3) or "").strip()
    bytes_raw = (m.group(4) or "").replace(",", "").strip()
    dl_bytes = int(bytes_raw) if bytes_raw.isdigit() else None
    eta_clean = "" if eta_raw.upper() in ("N/A", "UNKNOWN") else eta_raw
    speed_clean = "" if speed_raw.upper() in ("N/A", "UNKNOWN") else speed_raw
    return {
        "pct": pct,
        "vitesse": speed_clean,
        "eta": eta_clean,
        "percent": pct,
        "speed": speed_clean,
        "downloaded_bytes": dl_bytes,
        "total_bytes": None,
        "eta_sec": parse_eta_to_seconds(eta_clean),
        "indeterminate": False,
    }


def parser_progression_ffmpeg(ligne, total_duration_sec=None):
    """
    Parse une ligne de statut FFmpeg (`size=... time=HH:MM:SS.xx ... speed=24.5x`).
    Si `total_duration_sec` (> 0) est fourni, calcule un vrai `percent` et `eta_sec`.
    """
    if not ligne or "time=" not in ligne:
        return None
    m = RE_FFMPEG_PROGRESS.search(ligne)
    if not m:
        return None
    raw_sz = (m.group(1) or "").strip()
    unite = (m.group(2) or "kB").strip()
    dl_bytes = None
    size_mo = 0.0
    if raw_sz and raw_sz.upper() != "N/A":
        dl_bytes = parse_size_to_bytes(f"{raw_sz}{unite}")
        if dl_bytes is not None:
            size_mo = round(dl_bytes / (1024.0 * 1024.0), 1)
    time_sec = int(m.group(3)) * 3600 + int(m.group(4)) * 60 + float(m.group(5))
    speed_raw = (m.group(6) or "").strip()
    speed_clean = "" if speed_raw.upper() == "N/A" else speed_raw

    pct = None
    eta_sec = None
    indet = True
    if total_duration_sec is not None:
        try:
            tot_d = float(total_duration_sec)
            if tot_d > 0:
                pct = round(min(99.9, max(0.0, (time_sec / tot_d) * 100.0)), 1)
                indet = False
                if speed_clean.lower().endswith("x"):
                    sx = float(speed_clean[:-1])
                    if sx > 0:
                        eta_sec = max(0, int(round(max(0.0, tot_d - time_sec) / sx)))
        except (TypeError, ValueError):
            pass

    return {
        "size_mo": size_mo,
        "time_sec": round(time_sec, 1),
        "speed": speed_clean,
        "percent": pct,
        "downloaded_bytes": dl_bytes,
        "total_bytes": None,
        "eta_sec": eta_sec,
        "indeterminate": indet,
    }


def mesurer_taille_dossier(chemin_ou_dossier) -> int:
    """Calcule la taille totale en octets d'un fichier ou d'un dossier (profondeur <= 2)."""
    if not chemin_ou_dossier or not os.path.exists(chemin_ou_dossier):
        return 0
    if os.path.isfile(chemin_ou_dossier):
        try:
            return os.path.getsize(chemin_ou_dossier)
        except OSError:
            return 0
    total = 0
    try:
        for entry in os.scandir(chemin_ou_dossier):
            try:
                if entry.is_file(follow_symlinks=False):
                    total += entry.stat(follow_symlinks=False).st_size
                elif entry.is_dir(follow_symlinks=False):
                    for sub in os.scandir(entry.path):
                        try:
                            if sub.is_file(follow_symlinks=False):
                                total += sub.stat(follow_symlinks=False).st_size
                        except OSError:
                            pass
            except OSError:
                pass
    except OSError:
        return 0
    return total


class MoniteurDisqueProgression:
    """
    Sonde de repli non bloquante : mesure la taille écrite sur disque et la vitesse estimée
    lorsqu'un outil de téléchargement/remux n'émet pas encore de pourcentage exploitable.
    Ne produit jamais de fausse barre à 0% (`percent=None, indeterminate=True`).
    """

    def __init__(
        self,
        cible_chemin: str,
        on_progress: Callable[[dict], None],
        has_structured_progress: Optional[Callable[[], bool]] = None,
        interval: float = 1.5,
    ):
        self.cible_chemin = cible_chemin
        self.on_progress = on_progress
        self.has_structured_progress = has_structured_progress
        self.interval = max(0.2, float(interval))
        self._stop = threading.Event()
        self._thread: Optional[threading.Thread] = None

    def _run(self):
        samples = deque(maxlen=15)
        while not self._stop.wait(timeout=self.interval):
            if self.has_structured_progress is not None:
                try:
                    if self.has_structured_progress():
                        continue
                except Exception:
                    pass
            now_m = time.monotonic()
            size_b = mesurer_taille_dossier(self.cible_chemin)
            if size_b <= 0:
                continue
            samples.append((now_m, size_b))
            while len(samples) > 2 and (now_m - samples[0][0]) > 15.0:
                samples.popleft()
            speed_str = ""
            if len(samples) >= 2:
                dt = samples[-1][0] - samples[0][0]
                db = samples[-1][1] - samples[0][1]
                if dt >= 0.5 and db > 0:
                    mb_s = (db / dt) / (1024.0 * 1024.0)
                    speed_str = f"{mb_s:.1f} MB/s"
            try:
                self.on_progress({
                    "percent": None,
                    "speed": speed_str,
                    "downloaded_bytes": size_b,
                    "total_bytes": None,
                    "eta_sec": None,
                    "indeterminate": True,
                })
            except Exception as e:
                logger.debug(f"[DiskMonitor] Callback error: {e}")

    def __enter__(self):
        self._thread = threading.Thread(target=self._run, name="DiskProgressMon", daemon=True)
        self._thread.start()
        return self

    def __exit__(self, exc_type, exc, tb):
        self._stop.set()
        if self._thread is not None and self._thread.is_alive():
            self._thread.join(timeout=2.0)
        return False
