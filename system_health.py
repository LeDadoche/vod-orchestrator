"""
Lightweight system telemetry collector (Task Manager / Grafana style)
and Healthchecks.io heartbeat pinger — compatible with Windows 11 and Linux 24/7.

- Minimal overhead: 1 sample every 5s in a 720-point ring buffer (1 hour ~= 60 KB RAM)
- Uses `psutil` with graceful fallback when unavailable
- Exposes CPU (host + pipeline), RAM (host + pipeline), Network (down/up Mbps),
  Disk I/O (read/write MB/s), CPU temperature (Linux), and child process list
- Optional Healthchecks.io ping (URL read from `secrets.json` under `healthchecks_ping_url`
  or `ORCH_HEALTHCHECKS_URL`, never logged in plaintext)
"""

import os
import re
import sys
import json
import time
import logging
import platform
import threading
from collections import deque
from datetime import datetime

import requests

from vod_common import obtenir_espace_disque

try:
    import psutil
except ImportError:
    psutil = None

logger = logging.getLogger("OrchestrateurVOD.Health")

RE_URL_HTTPS = re.compile(r"^https://[^\s]{8,512}$")


def valider_url_healthcheck(url):
    s = str(url or "").strip()
    if not s or not RE_URL_HTTPS.fullmatch(s):
        return ""
    return s


def _masquer_arguments_sensibles(cmdline):
    """Redacts potential token/cookie arguments in process command-line previews."""
    if not cmdline:
        return ""
    out = []
    masquer_suivant = False
    for arg in cmdline[:12]:
        a = str(arg)
        if masquer_suivant:
            out.append("***")
            masquer_suivant = False
            continue
        a_low = a.lower()
        if a_low in ("--cookies", "-secrets", "-cache", "--oauth-token"):
            out.append(a)
            masquer_suivant = True
        elif any(k in a_low for k in ("secrets.json", "request.token", "yt_cookies", "client_secrets")):
            out.append(os.path.basename(a))
        else:
            out.append(a)
    return " ".join(out)[:180]


def _deviner_role_processus(nom_proc, cmd_str, est_racine=False):
    if est_racine:
        return "orchestrator"
    n = (nom_proc or "").lower()
    c = (cmd_str or "").lower()
    if "streamlink" in n or "streamlink" in c:
        return "recording"
    if "youtubeuploader" in n:
        return "upload"
    if "ffmpeg" in n:
        if "skip_frame" in c or "showinfo" in c:
            return "ocr"
        return "ffmpeg"
    if "yt-dlp" in n or "yt_dlp" in c:
        return "download"
    if "python" in n and "headless_download" in c:
        return "download"
    return "subprocess"


def _lire_temperature_cpu():
    """Reads CPU temperature in °C (Linux /sys/class/thermal via psutil, None on Windows)."""
    if psutil is None or not hasattr(psutil, "sensors_temperatures"):
        return None
    try:
        capteurs = psutil.sensors_temperatures() or {}
        if not capteurs:
            return None
        for cle_prio in ("coretemp", "k10temp", "zenpower", "cpu_thermal", "soc_thermal", "acpitz"):
            if cle_prio in capteurs and capteurs[cle_prio]:
                vals = [float(x.current) for x in capteurs[cle_prio] if getattr(x, "current", None) is not None]
                if vals:
                    return round(max(vals), 1)
        # Fallback to first available sensor
        for liste in capteurs.values():
            vals = [float(x.current) for x in (liste or []) if getattr(x, "current", None) is not None]
            if vals:
                return round(max(vals), 1)
    except Exception:
        pass
    return None


class SystemMetricsCollector:
    """Continuously samples host metrics and active pipeline processes."""

    def __init__(self, base_dir="", intervalle_sec=5.0, maxlen=720):
        self.base_dir = base_dir or "."
        self.intervalle_sec = max(2.0, float(intervalle_sec))
        self.maxlen = max(30, int(maxlen))
        self._lock = threading.RLock()
        self._stop_event = threading.Event()
        self._thread = None
        self._historique = deque(maxlen=self.maxlen)
        self._debut_ts = time.time()
        self._prev_net = None
        self._prev_disk = None
        self._prev_ts = None
        self._cache_procs = {}  # { pid: psutil.Process } for accurate cpu_percent deltas

        # Prime psutil counters (first call returns 0.0)
        if psutil is not None:
            try:
                psutil.cpu_percent(interval=None)
                p_self = psutil.Process(os.getpid())
                p_self.cpu_percent(interval=None)
                self._cache_procs[os.getpid()] = p_self
                self._prev_net = psutil.net_io_counters()
                self._prev_disk = psutil.disk_io_counters()
                self._prev_ts = time.monotonic()
            except Exception:
                pass

    def _collecter_processus_pipeline(self):
        if psutil is None:
            return [], 0.0, 0.0

        nb_cpus = max(1, psutil.cpu_count(logical=True) or 1)
        pid_racine = os.getpid()
        if pid_racine not in self._cache_procs:
            try:
                p = psutil.Process(pid_racine)
                p.cpu_percent(interval=None)
                self._cache_procs[pid_racine] = p
            except Exception:
                return [], 0.0, 0.0

        p_racine = self._cache_procs[pid_racine]
        enfants = []
        try:
            enfants = p_racine.children(recursive=True)
        except Exception:
            enfants = []

        pids_actifs = {pid_racine}
        tous_procs = [p_racine]
        for enf in enfants:
            pids_actifs.add(enf.pid)
            if enf.pid not in self._cache_procs:
                try:
                    enf.cpu_percent(interval=None)
                except Exception:
                    pass
                self._cache_procs[enf.pid] = enf
            tous_procs.append(self._cache_procs[enf.pid])

        # Prune terminated PIDs
        for pid_old in list(self._cache_procs.keys()):
            if pid_old not in pids_actifs:
                self._cache_procs.pop(pid_old, None)

        liste_out = []
        cpu_app_total = 0.0
        ram_app_total = 0.0
        maintenant = time.time()

        for proc in tous_procs:
            try:
                with proc.oneshot():
                    pid = proc.pid
                    nom = proc.name()
                    statut = proc.status()
                    cpu_raw = float(proc.cpu_percent(interval=None))
                    cpu_norm = round(min(100.0, cpu_raw / nb_cpus), 1)
                    ram_mo = round(proc.memory_info().rss / (1024 * 1024), 1)
                    uptime = max(0, int(maintenant - proc.create_time()))
                    try:
                        cmd = _masquer_arguments_sensibles(proc.cmdline())
                    except Exception:
                        cmd = nom
                cpu_app_total += cpu_norm
                ram_app_total += ram_mo
                liste_out.append({
                    "pid": pid,
                    "nom": nom,
                    "role": _deviner_role_processus(nom, cmd, est_racine=(pid == pid_racine)),
                    "statut": statut,
                    "cpu_pct": cpu_norm,
                    "ram_mo": ram_mo,
                    "uptime_sec": uptime,
                    "cmd": cmd,
                })
            except Exception:
                continue

        liste_out.sort(key=lambda x: (0 if x["role"] == "orchestrator" else 1, -x["cpu_pct"], -x["ram_mo"]))
        return liste_out, round(min(100.0, cpu_app_total), 1), round(ram_app_total, 1)

    def collecter_point(self):
        """Captures an immediate sample and appends it to the ring buffer."""
        maintenant = time.time()
        mono = time.monotonic()
        disque = obtenir_espace_disque(self.base_dir)

        cpu_pct = 0.0
        ram_pct = 0.0
        ram_used_go = 0.0
        ram_total_go = 0.0
        net_rx_mbps = 0.0
        net_tx_mbps = 0.0
        disk_read_mbs = 0.0
        disk_write_mbs = 0.0
        temp_c = None
        cpu_app_pct = 0.0
        ram_app_mo = 0.0

        if psutil is not None:
            try:
                cpu_pct = round(float(psutil.cpu_percent(interval=None)), 1)
                vm = psutil.virtual_memory()
                ram_pct = round(float(vm.percent), 1)
                ram_used_go = round(vm.used / (1024 ** 3), 2)
                ram_total_go = round(vm.total / (1024 ** 3), 2)

                net_now = psutil.net_io_counters()
                disk_now = psutil.disk_io_counters()
                if self._prev_ts is not None:
                    dt = max(0.5, mono - self._prev_ts)
                    if net_now is not None and self._prev_net is not None:
                        d_rx = max(0, net_now.bytes_recv - self._prev_net.bytes_recv)
                        d_tx = max(0, net_now.bytes_sent - self._prev_net.bytes_sent)
                        net_rx_mbps = round((d_rx * 8.0) / (dt * 1_000_000.0), 2)
                        net_tx_mbps = round((d_tx * 8.0) / (dt * 1_000_000.0), 2)
                    if disk_now is not None and self._prev_disk is not None:
                        d_rd = max(0, disk_now.read_bytes - self._prev_disk.read_bytes)
                        d_wr = max(0, disk_now.write_bytes - self._prev_disk.write_bytes)
                        disk_read_mbs = round(d_rd / (dt * 1024 * 1024), 2)
                        disk_write_mbs = round(d_wr / (dt * 1024 * 1024), 2)

                self._prev_net = net_now
                self._prev_disk = disk_now
                self._prev_ts = mono
                temp_c = _lire_temperature_cpu()
                _, cpu_app_pct, ram_app_mo = self._collecter_processus_pipeline()
            except Exception as e:
                logger.debug(f"[Health] Metrics collection error: {e}")

        point = {
            "ts": int(maintenant),
            "cpu_pct": cpu_pct,
            "cpu_app_pct": cpu_app_pct,
            "ram_pct": ram_pct,
            "ram_used_go": ram_used_go,
            "ram_total_go": ram_total_go,
            "ram_app_mo": ram_app_mo,
            "net_rx_mbps": net_rx_mbps,
            "net_tx_mbps": net_tx_mbps,
            "disk_read_mbs": disk_read_mbs,
            "disk_write_mbs": disk_write_mbs,
            "disk_free_go": float(disque.get("libre_go", 0.0)),
            "disk_pct": float(disque.get("pct_utilise", 0.0)),
            "temp_c": temp_c,
        }
        with self._lock:
            self._historique.append(point)
        return point

    def demarrer(self):
        if self._thread is not None and self._thread.is_alive():
            return
        self._stop_event.clear()
        self.collecter_point()

        def _boucle():
            while not self._stop_event.wait(timeout=self.intervalle_sec):
                self.collecter_point()

        self._thread = threading.Thread(target=_boucle, name="SystemHealth", daemon=True)
        self._thread.start()

    def arreter(self):
        self._stop_event.set()

    def obtenir_snapshot(self, fenetre_min=60):
        """Returns current state, windowed time series, and pipeline process list."""
        with self._lock:
            est_vide = not self._historique
        if est_vide:
            self.collecter_point()

        with self._lock:
            seuil_ts = int(time.time()) - max(1, int(fenetre_min)) * 60
            serie = [p for p in self._historique if p["ts"] >= seuil_ts]
            if not serie:
                serie = [self._historique[-1]]
            dernier = serie[-1]

        processus, _, _ = self._collecter_processus_pipeline()
        uptime_systeme = 0
        cpu_cores_phys = 0
        cpu_cores_log = os.cpu_count() or 1
        if psutil is not None:
            try:
                uptime_systeme = max(0, int(time.time() - psutil.boot_time()))
                cpu_cores_phys = psutil.cpu_count(logical=False) or cpu_cores_log
                cpu_cores_log = psutil.cpu_count(logical=True) or cpu_cores_log
            except Exception:
                pass

        return {
            "psutil_disponible": psutil is not None,
            "hote": {
                "os": f"{platform.system()} {platform.release()}",
                "machine": platform.machine(),
                "python": platform.python_version(),
                "cpu_phys": cpu_cores_phys,
                "cpu_log": cpu_cores_log,
                "uptime_systeme_sec": uptime_systeme,
                "uptime_app_sec": max(0, int(time.time() - self._debut_ts)),
                "base_dir": self.base_dir,
            },
            "courant": dernier,
            "serie": serie,
            "processus": processus,
        }


class HealthcheckPinger:
    """
    Periodic ping sender for Healthchecks.io (or compatible HTTPS heartbeat services).
    URL is read exclusively from `ORCH_HEALTHCHECKS_URL` or `secrets.json["healthchecks_ping_url"]`.
    """

    def __init__(self, chemin_secrets="", intervalle_sec=300):
        self.chemin_secrets = chemin_secrets
        self.intervalle_sec = max(60, int(intervalle_sec))
        self._stop_event = threading.Event()
        self._thread = None
        self._lock = threading.Lock()
        self._dernier_ping = None
        self._statut = "inactif"
        self._erreur = ""

    def _lire_url(self):
        env_u = os.environ.get("ORCH_HEALTHCHECKS_URL", "").strip()
        if env_u:
            return valider_url_healthcheck(env_u)
        if self.chemin_secrets and os.path.isfile(self.chemin_secrets):
            try:
                with open(self.chemin_secrets, "r", encoding="utf-8") as f:
                    data = json.load(f)
                if isinstance(data, dict):
                    return valider_url_healthcheck(data.get("healthchecks_ping_url", ""))
            except Exception:
                pass
        return ""

    def envoyer_ping(self):
        url = self._lire_url()
        if not url:
            with self._lock:
                self._statut = "non_configure"
                self._erreur = ""
            return False, "Healthchecks URL not configured in secrets.json"
        try:
            r = requests.get(url, headers={"User-Agent": "OrchestrateurVOD/2.0"}, timeout=8)
            ok = 200 <= r.status_code < 300
            with self._lock:
                self._dernier_ping = datetime.now().isoformat(timespec="seconds")
                self._statut = "ok" if ok else "erreur"
                self._erreur = "" if ok else f"HTTP {r.status_code}"
            return ok, "Ping sent" if ok else f"HTTP {r.status_code}"
        except Exception as e:
            with self._lock:
                self._dernier_ping = datetime.now().isoformat(timespec="seconds")
                self._statut = "erreur"
                # The exception text contains the ping URL, which is a secret
                self._erreur = type(e).__name__
            logger.debug(f"[Healthchecks] Ping failed: {type(e).__name__}")
            return False, type(e).__name__

    def demarrer(self):
        if self._thread is not None and self._thread.is_alive():
            return
        self._stop_event.clear()

        def _boucle():
            if self._lire_url():
                self.envoyer_ping()
            while not self._stop_event.wait(timeout=self.intervalle_sec):
                if self._lire_url():
                    self.envoyer_ping()

        self._thread = threading.Thread(target=_boucle, name="HealthchecksPing", daemon=True)
        self._thread.start()

    def arreter(self):
        self._stop_event.set()

    def obtenir_statut(self):
        configure = bool(self._lire_url())
        with self._lock:
            return {
                "configure": configure,
                "intervalle_sec": self.intervalle_sec,
                "dernier_ping": self._dernier_ping,
                "statut": self._statut if configure else "non_configure",
                "erreur": self._erreur if configure else "",
            }
