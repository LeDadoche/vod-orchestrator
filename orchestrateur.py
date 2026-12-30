import os
import sys
import json
import time
import signal
import atexit
import shutil
import logging
import platform
import requests
import subprocess
import threading
from collections import deque
from logging.handlers import RotatingFileHandler
from datetime import datetime, timezone, timedelta

from twitch_recovery import TwitchHelixClient, TwitchRecoveryManager
from discord_notifier import DiscordNotifier
from system_health import SystemMetricsCollector, HealthcheckPinger
from watcher_health import WatcherMonitor
from vod_common import (
    LectureJsonErreur,
    VerrouInstanceUnique,
    YouTubeQuotaTracker,
    detecter_type_erreur_quota_youtube,
    deviner_config_chapitres_depuis_titre,
    ecrire_json_atomique,
    ecrire_texte_atomique,
    extraire_date_vod,
    extraire_extrait_logs,
    lire_json_avec_secours,
    obtenir_espace_disque,
    resoudre_chemin_portable,
    resoudre_chemins_runtime,
    sanitiser_segment_chemin,
    valider_identifiant_numerique,
    valider_url_http,
    verifier_permissions_secrets,
)
from process_runner import (
    MoniteurDisqueProgression,
    ProcessRegistry,
    executer_commande_streamee,
    extraire_playlists_youtubeuploader,
    extraire_video_id_youtubeuploader,
    normaliser_progression_pipeline,
    parser_progression_cvdv2,
    parser_progression_ffmpeg,
    parser_progression_ytdlp,
    parser_progression_ytdlp_detaillee,
    parser_progression_youtubeuploader,
    tuer_arbre_processus,
)
from pipeline_tracker import PipelineTracker

try:
    from ow2_chapters import (
        FICHIER_MAPS_DEFAUT,
        MoteurOCR,
        detecter_chapitres_video,
        lister_maps_sans_traduction_ko,
        mettre_a_jour_description_chapitres,
        synchroniser_maps_overfast,
    )
    CHAPITRES_DISPONIBLES = True
except Exception as _err_chap:
    FICHIER_MAPS_DEFAUT = None
    MoteurOCR = None
    detecter_chapitres_video = None
    lister_maps_sans_traduction_ko = None
    mettre_a_jour_description_chapitres = None
    synchroniser_maps_overfast = None
    CHAPITRES_DISPONIBLES = False
    _CHAPITRES_IMPORT_ERR = str(_err_chap)

try:
    from zoneinfo import ZoneInfo
except ImportError:
    ZoneInfo = None

# ==============================================================================
# 1. CONFIGURATION PORTABLE (WINDOWS / LINUX) & ARBORESCENCE
# ==============================================================================
IS_WINDOWS = platform.system().lower() == "windows"
DIR_ORCHESTRATEUR = os.path.dirname(os.path.abspath(__file__))

CHEMINS = resoudre_chemins_runtime(DIR_ORCHESTRATEUR)
FICHIER_CONFIG = CHEMINS["fichier_config"]
FICHIER_SECRETS = CHEMINS["fichier_secrets"]
FICHIER_CLIENT_SECRETS = CHEMINS["fichier_client_secrets"]
FICHIER_YT_UPLOADER_TOKEN = CHEMINS["fichier_yt_uploader_token"]
FICHIER_YT_CHAPTERS_TOKEN = CHEMINS["fichier_yt_chapters_token"]
FICHIER_STREAMERS = CHEMINS["fichier_streamers"]
FICHIER_HISTORIQUE = CHEMINS["fichier_historique"]
FICHIER_VODS_IGNOREES = CHEMINS["fichier_vods_ignorees"]
FICHIER_VOD_CATALOG = CHEMINS["fichier_vod_catalog"]
FICHIER_STATE = CHEMINS["fichier_state"]
FICHIER_QUOTA = CHEMINS["fichier_quota"]
FICHIER_PID = CHEMINS["fichier_pid"]
FICHIER_LOCK = CHEMINS["fichier_lock"]

CONFIG_DEFAUT = {
    "base_dir": os.path.join(os.path.expanduser("~"), "Videos", "Recordings") if IS_WINDOWS else os.path.expanduser("~/vod_recordings"),
    "cvdv2_dir": os.path.join(DIR_ORCHESTRATEUR, "chzzk-vod-downloader-v2-2.11.2"),
    "vodrecovery_dir": os.path.join(DIR_ORCHESTRATEUR, "VodRecovery"),
    "youtubeuploader_bin": "",
    "heures_attente_post_live": 1.0,
    "max_rattrapage_par_cycle": 2,
    "heures_intervalle_rattrapage": 12,
    "nb_lives_a_conserver": 3,
    "final_vods_max_go": 0.0,
    "disque_seuil_min_go_rattrapage": 30.0,
    "disque_seuil_min_go_live": 10.0,
    "retention_logs_enregistrements_jours": 30,
    "http_timeout_sec": 15,
    "intervalle_surveillance_sec": 300,
    "intervalle_queue_sec": 15,
    "retry_failed_max_tentatives": 5,
    "retry_failed_delais_minutes": [30, 60, 120, 240, 480],
    "retry_quota_delai_minutes": 360,
    "timezone_locale": "Europe/Paris",
    "twitch_recovery_activer_rattrapage_cache": True,
    "twitch_recovery_max_age_jours": 14,
    "twitch_recovery_utiliser_cli_fallback": True,
    "twitch_unmute_vod": True,
    "twitch_recovery_max_workers": 24,
    "auto_chapters_activer": True,
    "auto_chapters_uniquement_public": True,
    "auto_chapters_min_lignes": 2,
    "auto_chapters_profil_live": "auto_live",
    "youtube_quota_journalier": 10000,
    "timeout_dl_global_sec": 10800,
    "timeout_dl_inactivite_sec": 300,
    "timeout_upload_global_sec": 14400,
    "timeout_upload_inactivite_sec": 300,
    "web_ui_activer": True,
    "web_ui_host": "127.0.0.1",
    "web_ui_port": 8080,
    "discord_allow_pytest_notifications": False,
}


def charger_config():
    """Loads config.json and fills missing keys with defaults."""
    cfg = dict(CONFIG_DEFAUT)
    if os.path.exists(FICHIER_CONFIG):
        try:
            with open(FICHIER_CONFIG, "r", encoding="utf-8") as f:
                data = json.load(f)
            if isinstance(data, dict):
                cfg.update(data)
        except Exception as e:
            print(f"[ERROR] Unable to read {FICHIER_CONFIG}: {e}", file=sys.stderr)
    return cfg


CFG = charger_config()

BASE_DIR = resoudre_chemin_portable(
    CFG.get("base_dir"),
    CONFIG_DEFAUT["base_dir"],
    env_var="ORCH_DATA_DIR",
    nom_param="base_dir",
)
CVDV2_DIR = resoudre_chemin_portable(
    CFG.get("cvdv2_dir"),
    CONFIG_DEFAUT["cvdv2_dir"],
    env_var="ORCH_CVDV2_DIR",
    nom_param="cvdv2_dir",
)
VODRECOVERY_DIR = resoudre_chemin_portable(
    CFG.get("vodrecovery_dir"),
    CONFIG_DEFAUT["vodrecovery_dir"],
    env_var="ORCH_VODRECOVERY_DIR",
    nom_param="vodrecovery_dir",
)
YOUTUBEUPLOADER_BIN = resoudre_chemin_portable(
    CFG.get("youtubeuploader_bin"),
    os.path.join(DIR_ORCHESTRATEUR, "youtubeuploader.exe" if IS_WINDOWS else "youtubeuploader"),
    env_var="ORCH_YOUTUBEUPLOADER_BIN",
    nom_param="youtubeuploader_bin",
)

DIR_TEMP_RECORDS = os.path.join(BASE_DIR, "temp_records")
DIR_TEMP_DOWNLOADS = os.path.join(BASE_DIR, "temp_downloads")
DIR_QUEUE = os.path.join(BASE_DIR, "upload_queue")
DIR_FAILED = os.path.join(BASE_DIR, "failed_uploads")
DIR_FINAL = os.path.join(BASE_DIR, "final_vods")
DIR_LOGS = CHEMINS["dir_logs"]
DIR_REC_LOGS = os.path.join(DIR_LOGS, "enregistrements")

HEURES_ATTENTE = float(CFG["heures_attente_post_live"])
MAX_RATTRAPAGE = int(CFG["max_rattrapage_par_cycle"])
HEURES_INTERVALLE_RATTRAPAGE = float(CFG["heures_intervalle_rattrapage"])
NB_LIVES_A_CONSERVER = int(CFG["nb_lives_a_conserver"])
FINAL_VODS_MAX_GO = float(CFG.get("final_vods_max_go", 0.0))
DISQUE_SEUIL_MIN_RATTRAPAGE = float(CFG.get("disque_seuil_min_go_rattrapage", 30.0))
DISQUE_SEUIL_MIN_LIVE = float(CFG.get("disque_seuil_min_go_live", 10.0))
RETENTION_LOGS_REC_JOURS = int(CFG.get("retention_logs_enregistrements_jours", 30))
HTTP_TIMEOUT = int(CFG["http_timeout_sec"])
INTERVALLE_SURVEILLANCE_SEC = int(CFG["intervalle_surveillance_sec"])
INTERVALLE_QUEUE_SEC = int(CFG["intervalle_queue_sec"])
RETRY_FAILED_MAX_TENTATIVES = int(CFG["retry_failed_max_tentatives"])
RETRY_FAILED_DELAIS_MINUTES = list(CFG["retry_failed_delais_minutes"])
RETRY_QUOTA_DELAI_MINUTES = int(CFG["retry_quota_delai_minutes"])
TIMEZONE_LOCALE = str(CFG.get("timezone_locale", "Europe/Paris"))

TWITCH_RECOVERY_ACTIVER_RATTRAPAGE_CACHE = bool(CFG.get("twitch_recovery_activer_rattrapage_cache", True))
TWITCH_RECOVERY_MAX_AGE_JOURS = int(CFG.get("twitch_recovery_max_age_jours", 14))
TWITCH_RECOVERY_UTILISER_CLI_FALLBACK = bool(CFG.get("twitch_recovery_utiliser_cli_fallback", True))
TWITCH_UNMUTE_VOD = bool(CFG.get("twitch_unmute_vod", True))
TWITCH_RECOVERY_MAX_WORKERS = int(CFG.get("twitch_recovery_max_workers", 24))

AUTO_CHAPTERS_ACTIVER = bool(CFG.get("auto_chapters_activer", True))
AUTO_CHAPTERS_UNIQUEMENT_PUBLIC = bool(CFG.get("auto_chapters_uniquement_public", True))
AUTO_CHAPTERS_MIN_LIGNES = int(CFG.get("auto_chapters_min_lignes", 2))
AUTO_CHAPTERS_PROFIL_LIVE = str(CFG.get("auto_chapters_profil_live", "auto_live"))
AUTO_SYNC_MAPS_DEMARRAGE = bool(CFG.get("auto_sync_maps_demarrage", True))
AUTO_SYNC_MAPS_INTERVALLE_JOURS = float(CFG.get("auto_sync_maps_intervalle_jours", 7.0))
TIMEOUT_DL_GLOBAL = int(CFG.get("timeout_dl_global_sec", 10800))
TIMEOUT_DL_INACTIVITE = int(CFG.get("timeout_dl_inactivite_sec", 300))
TIMEOUT_UPLOAD_GLOBAL = int(CFG.get("timeout_upload_global_sec", 14400))
TIMEOUT_UPLOAD_INACTIVITE = int(CFG.get("timeout_upload_inactivite_sec", 300))
WEB_UI_ACTIVER = bool(CFG.get("web_ui_activer", True))
WEB_UI_HOST = str(os.environ.get("ORCH_WEB_HOST", CFG.get("web_ui_host", "127.0.0.1"))).strip() or "127.0.0.1"
WEB_UI_PORT = int(os.environ.get("ORCH_WEB_PORT", CFG.get("web_ui_port", 8080)))
FICHIER_MAPS_OW2 = CHEMINS["fichier_maps"]

_cache_moteurs_ocr = {}
_lock_ocr = threading.Lock()
_lock_sync_maps = threading.Lock()
_etat_sync_maps = {
    "derniere_sync": None,
    "statut": "jamais",
    "ajoutees": [],
    "erreur": "",
}

for dossier in (
    DIR_TEMP_RECORDS,
    DIR_TEMP_DOWNLOADS,
    DIR_QUEUE,
    DIR_FAILED,
    DIR_FINAL,
    DIR_LOGS,
    DIR_REC_LOGS,
):
    os.makedirs(dossier, exist_ok=True)


class LogRingHandler(logging.Handler):
    """Conserve les N derniers logs structurés en RAM et réveille les clients SSE temps réel."""

    def __init__(self, maxlen=1000):
        super().__init__()
        self._cond = threading.Condition()
        self._entries = deque(maxlen=maxlen)
        self._seq = 0

    def emit(self, record):
        try:
            msg = record.getMessage()
            if record.exc_info:
                msg = f"{msg}\n{self.formatter.formatException(record.exc_info) if self.formatter else ''}".strip()
            with self._cond:
                self._seq += 1
                self._entries.append({
                    "id": self._seq,
                    "ts": datetime.fromtimestamp(record.created).strftime("%Y-%m-%d %H:%M:%S"),
                    "level": record.levelname,
                    "thread": record.threadName,
                    "logger": record.name,
                    "message": msg,
                })
                self._cond.notify_all()
        except Exception:
            pass

    def lister(self, since_id=0, limit=300):
        with self._cond:
            if since_id > 0:
                res = [e for e in self._entries if e["id"] > since_id]
            else:
                res = list(self._entries)
            return res[-limit:] if limit and len(res) > limit else res

    def attendre_nouveaux(self, since_id, timeout=15.0):
        with self._cond:
            nouveaux = [e for e in self._entries if e["id"] > since_id]
            if nouveaux:
                return nouveaux
            self._cond.wait(timeout=timeout)
            return [e for e in self._entries if e["id"] > since_id]


# ==============================================================================
# 2. LOGGING UTF-8 ROTATIF, VERROU D'INSTANCE UNIQUE & ARRÊT PROPRE
# ==============================================================================
logger = logging.getLogger("OrchestrateurVOD")
logger.setLevel(logging.INFO)

formatter = logging.Formatter(
    fmt="%(asctime)s [%(levelname)s] [%(threadName)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S"
)

file_handler = RotatingFileHandler(
    os.path.join(DIR_LOGS, "orchestrateur.log"),
    maxBytes=5 * 1024 * 1024,
    backupCount=5,
    encoding="utf-8"
)
file_handler.setFormatter(formatter)

console_handler = logging.StreamHandler(sys.stdout)
console_handler.setFormatter(formatter)

ring_log_handler = LogRingHandler(maxlen=1000)
ring_log_handler.setFormatter(formatter)

logger.addHandler(file_handler)
logger.addHandler(console_handler)
logger.addHandler(ring_log_handler)

class _EvenementComposite:
    """Considéré actif dès que l'un des événements sous-jacents est déclenché (ex: arrêt global OU pause uploads)."""

    def __init__(self, *events):
        self._events = events

    def is_set(self):
        return any(ev.is_set() for ev in self._events)


stop_event = threading.Event()
pause_uploads_event = threading.Event()
arret_upload_event = _EvenementComposite(stop_event, pause_uploads_event)
rattrapage_wake_event = threading.Event()
postlive_wake_event = threading.Event()
_verrou_instance = None
process_registry = ProcessRegistry()

# Initialisation des clients Twitch Helix, Twitch Recovery & Quota Tracker YouTube
twitch_helix = TwitchHelixClient(FICHIER_SECRETS, timeout=HTTP_TIMEOUT)
twitch_recovery = TwitchRecoveryManager(
    vodrecovery_dir=VODRECOVERY_DIR,
    helix_client=twitch_helix,
    http_timeout=HTTP_TIMEOUT,
    unmute_vod=TWITCH_UNMUTE_VOD,
    utiliser_cli_fallback=TWITCH_RECOVERY_UTILISER_CLI_FALLBACK,
    max_workers=TWITCH_RECOVERY_MAX_WORKERS,
    sources=CFG.get("twitch_recovery_sources"),
)
quota_tracker = YouTubeQuotaTracker(
    FICHIER_QUOTA,
    limite_journaliere=int(CFG.get("youtube_quota_journalier", 10000)),
)
discord_notifier = DiscordNotifier(FICHIER_SECRETS, timeout=min(HTTP_TIMEOUT, 10))
discord_notifier.configurer_options(CFG)
system_health = SystemMetricsCollector(BASE_DIR, intervalle_sec=5.0, maxlen=720)
healthcheck_pinger = HealthcheckPinger(
    FICHIER_SECRETS,
    intervalle_sec=int(CFG.get("healthchecks_intervalle_sec", 300)),
)
watcher_monitor = WatcherMonitor(
    read_sources=lambda: CFG.get("twitch_recovery_sources"),
    read_streamers=lambda: charger_streamers().values(),
    notifier=discord_notifier,
)


def est_processus_actif(pid):
    """Vérifie de façon portable (Windows / Linux) si un PID est encore actif."""
    if pid <= 0:
        return False
    if IS_WINDOWS:
        try:
            import ctypes
            PROCESS_QUERY_LIMITED_INFORMATION = 0x1000
            STILL_ACTIVE = 259
            kernel32 = ctypes.windll.kernel32
            handle = kernel32.OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, False, pid)
            if not handle:
                return False
            try:
                exit_code = ctypes.c_ulong()
                if kernel32.GetExitCodeProcess(handle, ctypes.byref(exit_code)):
                    return exit_code.value == STILL_ACTIVE
                return False
            finally:
                kernel32.CloseHandle(handle)
        except Exception:
            return False
    else:
        try:
            os.kill(pid, 0)
            return True
        except ProcessLookupError:
            return False
        except PermissionError:
            return True
        except OSError:
            return False


def initialiser_pid_unique():
    """
    Acquiert un verrou OS atomique (fcntl.flock sous Linux / msvcrt.locking sous Windows)
    et écrit le PID dans orchestrateur.pid (zéro race condition TOCTOU).
    """
    global _verrou_instance
    verrou = VerrouInstanceUnique(FICHIER_LOCK, chemin_pid=FICHIER_PID)
    if not verrou.acquerir():
        ancien_pid = "?"
        if os.path.exists(FICHIER_PID):
            try:
                with open(FICHIER_PID, "r", encoding="utf-8") as f:
                    ancien_pid = f.read().strip() or "?"
            except OSError:
                pass
        logger.error(
            f"An orchestrator instance is already running (active OS lock, PID {ancien_pid}). "
            f"Stopping immediately to avoid duplicates."
        )
        sys.exit(1)

    _verrou_instance = verrou
    atexit.register(nettoyer_pid)
    logger.info(f"Single-instance lock acquired (PID {os.getpid()}) -> {FICHIER_PID}")


def nettoyer_pid():
    """Libère le verrou OS et supprime le fichier PID si cette instance en est propriétaire."""
    global _verrou_instance
    if _verrou_instance is not None:
        _verrou_instance.liberer()
        _verrou_instance = None


_derniere_alerte_disque = {}


def espace_disque_suffisant(min_go, contexte="operation"):
    """Checks that BASE_DIR partition has at least `min_go` GB free."""
    if min_go is None or float(min_go) <= 0:
        return True
    info = obtenir_espace_disque(BASE_DIR)
    libre = float(info.get("libre_go", 0.0))
    if libre >= float(min_go):
        _derniere_alerte_disque.pop(contexte, None)
        return True

    maintenant = time.time()
    if (maintenant - _derniere_alerte_disque.get(contexte, 0.0)) >= 300.0:
        _derniere_alerte_disque[contexte] = maintenant
        logger.error(
            f"[Disk] Insufficient free space for {contexte}: "
            f"{libre:.1f} GB free < threshold {float(min_go):.1f} GB on {info.get('chemin')} "
            f"({info.get('pct_utilise')}% used)."
        )
        discord_notifier.notifier_disque_bas(libre, min_go, contexte=contexte)
    return False


def nettoyer_temporaires_au_demarrage():
    """
    Nettoie les résidus temporaires d'un crash précédent et purge les vieux logs d'enregistrement :
    - `temp_downloads/` (dossiers postlive_* / rattrapage_* abandonnés)
    - `upload_queue/` : fichiers `.tmp*`, `.jpg`, `.meta.json` orphelins (ne touche JAMAIS aux `.mp4` ni `.chapters.txt`)
    - `temp_records/` : fichiers > 24h non référencés dans `en_attente_vod`
    - `logs/enregistrements/` : logs > `RETENTION_LOGS_REC_JOURS` jours
    """
    maintenant = time.time()
    nb_supprimes = 0

    # 1. temp_downloads/
    if os.path.isdir(DIR_TEMP_DOWNLOADS):
        for entree in os.listdir(DIR_TEMP_DOWNLOADS):
            chemin = os.path.join(DIR_TEMP_DOWNLOADS, entree)
            try:
                if os.path.isdir(chemin):
                    shutil.rmtree(chemin, ignore_errors=True)
                else:
                    os.remove(chemin)
                nb_supprimes += 1
            except OSError:
                pass

    # 2. Résidus non-vidéo dans upload_queue/
    if os.path.isdir(DIR_QUEUE):
        for f in os.listdir(DIR_QUEUE):
            if ".tmp" in f or f.endswith((".jpg", ".meta.json")):
                try:
                    os.remove(os.path.join(DIR_QUEUE, f))
                    nb_supprimes += 1
                except OSError:
                    pass

    # 3. Fichiers orphelins > 24h dans temp_records/
    with lock_state:
        chemins_proteges = {
            os.path.abspath(chemin_seg)
            for s in en_attente_vod
            for chemin_seg in liste_fichiers_session(s)
        }
    if os.path.isdir(DIR_TEMP_RECORDS):
        for racine, _dirs, fichiers in os.walk(DIR_TEMP_RECORDS):
            for f in fichiers:
                chemin = os.path.join(racine, f)
                if os.path.abspath(chemin) in chemins_proteges:
                    continue
                try:
                    if (maintenant - os.path.getmtime(chemin)) > 86400:
                        os.remove(chemin)
                        nb_supprimes += 1
                except OSError:
                    pass

    # 4. Purge logs/enregistrements/ > RETENTION_LOGS_REC_JOURS
    if RETENTION_LOGS_REC_JOURS > 0 and os.path.isdir(DIR_REC_LOGS):
        age_max = RETENTION_LOGS_REC_JOURS * 86400
        for f in os.listdir(DIR_REC_LOGS):
            if not f.endswith(".log"):
                continue
            chemin = os.path.join(DIR_REC_LOGS, f)
            try:
                if (maintenant - os.path.getmtime(chemin)) > age_max:
                    os.remove(chemin)
                    nb_supprimes += 1
            except OSError:
                pass

    if nb_supprimes > 0:
        logger.info(f"[Hygiene] {nb_supprimes} obsolete temporary item(s) or log(s) cleaned at startup.")


def gerer_signal_arret(signum, _frame):
    """Triggers a clean shutdown on SIGINT (Ctrl+C) or SIGTERM (systemd)."""
    nom_sig = signal.Signals(signum).name if hasattr(signal, "Signals") else str(signum)
    logger.info(f"Signal {nom_sig} received: shutting down cleanly...")
    stop_event.set()
    postlive_wake_event.set()
    rattrapage_wake_event.set()


# ==============================================================================
# 3. ÉTAT EN MÉMOIRE, VERROUS, TÉLÉMÉTRIE LIVE & PERSISTANCE ATOMIQUE
# ==============================================================================
lock_historique = threading.Lock()
lock_vods_ignorees = threading.Lock()
lock_vod_catalog = threading.Lock()
lock_state = threading.RLock()
lock_rattrapage = threading.Lock()
lock_rattrapage_cible = threading.Lock()

# Tous les accès à ces structures passent par lock_state
enregistrements_en_cours = {}      # { cle_unique: { "processus": Popen, "meta": dict } }
enregistrements_en_demarrage = set()  # Clés en cours d'initialisation (anti-course Rattrapage)
en_attente_vod = []                # Liste de sessions post-live
failed_retries = {}                # { nom_fichier: { "tentatives": int, "prochain_essai": float, ... } }
twitch_recovery_misses = {}        # { broadcast_id: { "echecs": int, "dernier_essai": float, "start_timestamp": float } }
sessions_en_traitement = set()     # Set de session_id en cours de traitement PostLive
upload_actif = None                # Dict temps réel de l'upload/OCR courant (prêt pour Web UI)
telechargements_actifs = {}        # { task_id: { "type": ..., "pct": ..., "vitesse": ..., ... } }
derniers_uploads = []              # Historique récent (max 30) des uploads réussis avec video_id YouTube
uploads_en_pause = False           # Pause manuelle de la file d'upload (Web UI)
mode_drain_actif = False           # Mode maintenance : bloque toute nouvelle capture/DL et notifie quand tout est libre
_drain_notifie = False
_mesures_debit_rec = {}            # { cle_unique: (ts, taille_octets) } pour débit d'écriture live

# Verrou logique "Feu Rouge" : { cle_unique: bool } -> True bloque l'upload des lives récents
statut_rattrapage = {}
_cache_historique = []
_cache_vods_ignorees = {}
_cache_vod_catalog = {}
_file_rattrapage_cible = []        # Liste de {"cle_unique": str, "vod": dict} en attente de rattrapage manuel
_rattrapage_cible_actif = None     # Dict de la VOD en cours de rattrapage manuel (pour Web UI)
_thread_rattrapage_cible = None
pipeline_tracker = PipelineTracker()


def lire_historique():
    """Lit historique_vods.json avec repli .bak et cache mémoire (ne retourne jamais [] sur erreur I/O)."""
    global _cache_historique
    with lock_historique:
        try:
            data, _ = lire_json_avec_secours(
                FICHIER_HISTORIQUE,
                autoriser_backup=True,
                type_attendu=list,
            )
            if data is None:
                return list(_cache_historique)
            _cache_historique = list(data)
            return list(data)
        except LectureJsonErreur as e:
            logger.critical(
                f"[History] Read failed ({e}). Keeping in-memory cache "
                f"({len(_cache_historique)} entries) to prevent duplicates."
            )
            return list(_cache_historique)


def ajouter_historique_multiple(video_ids):
    """Adds one or more VOD IDs to history without ever overwriting an unreadable file."""
    global _cache_historique
    ids_propres = [str(v).strip() for v in video_ids if v and str(v).strip()]
    if not ids_propres:
        return True
    with lock_historique:
        try:
            data, _ = lire_json_avec_secours(
                FICHIER_HISTORIQUE,
                autoriser_backup=True,
                type_attendu=list,
            )
        except LectureJsonErreur as e:
            logger.critical(
                f"[History] WRITE ABORTED to protect {FICHIER_HISTORIQUE} from overwrite "
                f"(unadded IDs: {ids_propres}): {e}"
            )
            return False

        hist = list(data) if data is not None else list(_cache_historique)
        modifie = False
        for vid in ids_propres:
            if vid not in hist:
                hist.append(vid)
                modifie = True
        if modifie:
            try:
                ecrire_json_atomique(FICHIER_HISTORIQUE, hist, garder_backup=True)
                _cache_historique = list(hist)
            except Exception as e:
                logger.error(f"[History] Save failed ({ids_propres}): {e}")
                return False
        else:
            _cache_historique = list(hist)
        return True


def ajouter_historique(video_id):
    return ajouter_historique_multiple([video_id])


def retirer_historique(video_id):
    """Atomically removes an ID from `historique_vods.json` (allowing re-download)."""
    global _cache_historique
    vid = str(video_id or "").strip()
    if not vid:
        raise ValueError("Missing VOD identifier.")
    with lock_historique:
        data, _ = lire_json_avec_secours(
            FICHIER_HISTORIQUE,
            autoriser_backup=True,
            type_attendu=list,
        )
        hist = list(data) if data is not None else list(_cache_historique)
        nouvelle = [x for x in hist if str(x).strip() != vid]
        if len(nouvelle) == len(hist):
            return False, len(hist)
        ecrire_json_atomique(FICHIER_HISTORIQUE, nouvelle, garder_backup=True)
        _cache_historique = list(nouvelle)
        logger.info(f"[History] ID removed manually: {vid} ({len(nouvelle)} remaining).")
        return True, len(nouvelle)


def vod_deja_dans_historique(vod, hist_set):
    """Vérifie si l'ID principal ou l'un des IDs alternatifs (ex: broadcast_id) est déjà archivé."""
    if vod.get("id") in hist_set:
        return True
    for alt in vod.get("alt_ids", []):
        if alt in hist_set:
            return True
    bid = vod.get("broadcast_id")
    if bid and f"twitch_stream_{bid}" in hist_set:
        return True
    return False


def lire_vods_ignorees():
    """Lit `vods_ignorees.json` (VODs marquées Skip par l'utilisateur) avec repli .bak."""
    global _cache_vods_ignorees
    with lock_vods_ignorees:
        try:
            data, _ = lire_json_avec_secours(
                FICHIER_VODS_IGNOREES,
                autoriser_backup=True,
                type_attendu=dict,
            )
            if data is None:
                return dict(_cache_vods_ignorees)
            _cache_vods_ignorees = dict(data)
            return dict(data)
        except LectureJsonErreur as e:
            logger.error(f"[Skip VOD] Read failed ({e}), keeping in-memory cache.")
            return dict(_cache_vods_ignorees)


def obtenir_ids_ignores_set(ignorees_dict=None):
    """Retourne l'ensemble des IDs principaux et alternatifs de toutes les VODs marquées Skip."""
    d = ignorees_dict if isinstance(ignorees_dict, dict) else lire_vods_ignorees()
    ids = set()
    for vid, meta in d.items():
        if vid:
            ids.add(str(vid))
        if isinstance(meta, dict):
            for alt in meta.get("alt_ids", []) or []:
                if alt:
                    ids.add(str(alt))
    return ids


def vod_est_ignoree(vod, skip_set):
    """Vérifie si une VOD (ou l'un de ses alt_ids, ex. broadcast_id Twitch) est marquée Skip."""
    if not skip_set:
        return False
    if str(vod.get("id") or "") in skip_set:
        return True
    for alt_id in vod.get("alt_ids", []) or []:
        if str(alt_id) in skip_set:
            return True
    bid = str(vod.get("broadcast_id") or "").strip()
    if bid and f"twitch_stream_{bid}" in skip_set:
        return True
    return False


def definir_vod_ignoree(vod_id, ignorer=True, meta=None):
    """
    Adds or removes a VOD in `vods_ignorees.json` (atomic write + `.bak`).
    Any skipped VOD is ignored by both automatic and targeted catch-up until unskipped.
    """
    global _cache_vods_ignorees
    vid = str(vod_id or "").strip()
    if not vid:
        raise ValueError("Missing VOD identifier.")

    with lock_vods_ignorees:
        try:
            data, _ = lire_json_avec_secours(
                FICHIER_VODS_IGNOREES,
                autoriser_backup=True,
                type_attendu=dict,
            )
            courant = dict(data) if isinstance(data, dict) else dict(_cache_vods_ignorees)
        except LectureJsonErreur as e:
            raise RuntimeError(f"vods_ignorees.json corrupted, modification aborted: {e}") from e

        info = dict(meta or {})
        alt_ids = [str(a).strip() for a in (info.get("alt_ids") or []) if a and str(a).strip()]
        bid = str(info.get("broadcast_id") or "").strip()
        if bid and f"twitch_stream_{bid}" not in alt_ids:
            alt_ids.append(f"twitch_stream_{bid}")

        if ignorer:
            courant[vid] = {
                "vod_id": vid,
                "alt_ids": alt_ids,
                "cle_unique": str(info.get("cle_unique") or ""),
                "titre": str(info.get("titre") or info.get("title") or "")[:200],
                "url": str(info.get("url") or ""),
                "raison": str(info.get("raison") or "skip_manuel"),
                "date_skip": datetime.now().isoformat(timespec="seconds"),
            }
        else:
            courant.pop(vid, None)
            a_retirer = [
                k for k, m in courant.items()
                if isinstance(m, dict) and (vid in (m.get("alt_ids") or []) or any(a in (m.get("alt_ids") or []) for a in alt_ids))
            ]
            for k in a_retirer:
                courant.pop(k, None)

        ecrire_json_atomique(FICHIER_VODS_IGNOREES, courant, garder_backup=True)
        _cache_vods_ignorees = dict(courant)

    logger.info(f"[Skip VOD] {vid} {'marked as Skip (ignored during catch-up)' if ignorer else 'removed from skipped VODs'}.")
    return courant


def lire_vod_catalog():
    """Reads vod_catalog.json (centralized VOD ledger: original ID, type, download source, YouTube link)."""
    global _cache_vod_catalog
    with lock_vod_catalog:
        try:
            data, _ = lire_json_avec_secours(
                FICHIER_VOD_CATALOG,
                autoriser_backup=True,
                type_attendu=dict,
            )
            if data is None:
                return dict(_cache_vod_catalog)
            _cache_vod_catalog = dict(data)
            return dict(data)
        except LectureJsonErreur as e:
            logger.warning(f"[VOD Catalog] Read failed ({e}), using in-memory cache.")
            return dict(_cache_vod_catalog)


def _extraire_meta_depuis_nom_fichier(nom_fichier):
    """Extrait (prefixe_date, plateforme, nom_streamer, cle_unique) depuis 'YYYYMMDD_HHMM_ptf_Nom.mp4'."""
    base = os.path.basename(str(nom_fichier or "")).rsplit(".", 1)[0]
    parts = base.split("_", 3)
    if len(parts) >= 4:
        pref = f"{parts[0]}_{parts[1]}"
        ptf = parts[2]
        nom = parts[3]
        return pref, ptf, nom, f"{nom}_{ptf}"
    return "", "", "", ""


def enregistrer_entree_vod_catalog(
    fichier,
    cle_unique="",
    streamer_nom="",
    plateforme="",
    vod_ids=None,
    broadcast_id="",
    live_id="",
    stream_id="",
    start_ts=0.0,
    end_ts=0.0,
    duration=0.0,
    titre_original="",
    url_originale="",
    prefixe_date="",
    type_capture="",
    source_dl="",
    statut_upload="en_file",
    taille_mo=0.0,
):
    """Enregistre ou enrichit atomiquement la provenance d'une VOD dans vod_catalog.json."""
    global _cache_vod_catalog
    nom_f = os.path.basename(str(fichier or "").strip())
    if not nom_f:
        return {}
    pref_f, ptf_f, nom_f_s, cle_f = _extraire_meta_depuis_nom_fichier(nom_f)
    ids_propres = []
    for vid in (vod_ids or []):
        s = str(vid or "").strip()
        if s and s not in ids_propres:
            ids_propres.append(s)

    with lock_vod_catalog:
        try:
            data, _ = lire_json_avec_secours(FICHIER_VOD_CATALOG, autoriser_backup=True, type_attendu=dict)
            courant = dict(data) if isinstance(data, dict) else dict(_cache_vod_catalog)
        except LectureJsonErreur:
            courant = dict(_cache_vod_catalog)

        prev = dict(courant.get(nom_f) or {})
        prev_ids = list(prev.get("vod_ids") or [])
        for s in ids_propres:
            if s not in prev_ids:
                prev_ids.append(s)

        bid_val = str(broadcast_id or prev.get("broadcast_id") or "").strip()
        lid_val = str(live_id or stream_id or bid_val or prev.get("live_id") or prev.get("stream_id") or "").strip()
        sid_val = str(stream_id or lid_val or prev.get("stream_id") or "").strip()
        st_utc = normaliser_timestamp_utc(start_ts) if start_ts else normaliser_timestamp_utc(prev.get("start_ts"))
        et_utc = normaliser_timestamp_utc(end_ts) if end_ts else normaliser_timestamp_utc(prev.get("end_ts"))
        dur_val = float(duration or prev.get("duration") or 0.0)
        if dur_val <= 0.0 and st_utc > 0.0 and et_utc > st_utc:
            dur_val = round(et_utc - st_utc, 1)

        entree = {
            "fichier": nom_f,
            "cle_unique": cle_unique or prev.get("cle_unique") or cle_f,
            "streamer_nom": streamer_nom or prev.get("streamer_nom") or nom_f_s,
            "plateforme": plateforme or prev.get("plateforme") or ptf_f,
            "vod_ids": prev_ids,
            "broadcast_id": bid_val,
            "live_id": lid_val,
            "stream_id": sid_val,
            "start_ts": st_utc,
            "end_ts": et_utc,
            "duration": dur_val,
            "titre_original": str(titre_original or prev.get("titre_original") or "")[:240],
            "url_originale": str(url_originale or prev.get("url_originale") or ""),
            "prefixe_date": str(prefixe_date or prev.get("prefixe_date") or pref_f),
            "type_capture": str(type_capture or prev.get("type_capture") or ""),
            "source_dl": str(source_dl or prev.get("source_dl") or ""),
            "statut_upload": str(statut_upload or prev.get("statut_upload") or "en_file"),
            "video_id": str(prev.get("video_id") or ""),
            "url_youtube": str(prev.get("url_youtube") or ""),
            "titre_youtube": str(prev.get("titre_youtube") or ""),
            "chapitres_nb": int(prev.get("chapitres_nb") or 0),
            "visibilite": str(prev.get("visibilite") or ""),
            "taille_mo": float(taille_mo or prev.get("taille_mo") or 0.0),
            "octets_uploades": int(prev.get("octets_uploades") or 0),
            "youtube_deleted": bool(prev.get("youtube_deleted", False)),
            "youtube_deleted_at": str(prev.get("youtube_deleted_at") or ""),
            "date_ajout": prev.get("date_ajout") or datetime.now().isoformat(timespec="seconds"),
            "date_upload": prev.get("date_upload") or "",
        }
        courant[nom_f] = entree

        # Conserve au maximum les 2000 entrées les plus récentes
        if len(courant) > 2000:
            cles_triees = sorted(
                courant.keys(),
                key=lambda k: str((courant[k] or {}).get("date_upload") or (courant[k] or {}).get("date_ajout") or ""),
                reverse=True,
            )[:2000]
            courant = {k: courant[k] for k in cles_triees}

        try:
            ecrire_json_atomique(FICHIER_VOD_CATALOG, courant, garder_backup=True)
            _cache_vod_catalog = dict(courant)
        except Exception as e:
            logger.warning(f"[VOD Catalog] Write error on vod_catalog.json: {e}")
        return entree


def marquer_upload_vod_catalog(
    nom_fichier,
    cle_unique="",
    streamer_nom="",
    plateforme="",
    video_id="",
    url_youtube="",
    titre_youtube="",
    chapitres_nb=0,
    visibilite="",
    taille_mo=0.0,
    statut_upload="uploade",
    octets_uploades=0,
):
    """Met à jour le statut YouTube (video_id, URL, chapitres, date) dans vod_catalog.json."""
    global _cache_vod_catalog
    nom_f = os.path.basename(str(nom_fichier or "").strip())
    if not nom_f:
        return {}
    pref_f, ptf_f, nom_f_s, cle_f = _extraire_meta_depuis_nom_fichier(nom_f)

    with lock_vod_catalog:
        try:
            data, _ = lire_json_avec_secours(FICHIER_VOD_CATALOG, autoriser_backup=True, type_attendu=dict)
            courant = dict(data) if isinstance(data, dict) else dict(_cache_vod_catalog)
        except LectureJsonErreur:
            courant = dict(_cache_vod_catalog)

        prev = dict(courant.get(nom_f) or {})
        entree = {
            "fichier": nom_f,
            "cle_unique": cle_unique or prev.get("cle_unique") or cle_f,
            "streamer_nom": streamer_nom or prev.get("streamer_nom") or nom_f_s,
            "plateforme": plateforme or prev.get("plateforme") or ptf_f,
            "vod_ids": list(prev.get("vod_ids") or []),
            "broadcast_id": str(prev.get("broadcast_id") or ""),
            "live_id": str(prev.get("live_id") or prev.get("stream_id") or prev.get("broadcast_id") or ""),
            "stream_id": str(prev.get("stream_id") or prev.get("live_id") or prev.get("broadcast_id") or ""),
            "start_ts": normaliser_timestamp_utc(prev.get("start_ts")),
            "end_ts": normaliser_timestamp_utc(prev.get("end_ts")),
            "duration": float(prev.get("duration") or 0.0),
            "titre_original": str(prev.get("titre_original") or ""),
            "url_originale": str(prev.get("url_originale") or ""),
            "prefixe_date": str(prev.get("prefixe_date") or pref_f),
            "type_capture": str(prev.get("type_capture") or ""),
            "source_dl": str(prev.get("source_dl") or ""),
            "statut_upload": str(statut_upload or "uploade"),
            "video_id": str(video_id or prev.get("video_id") or ""),
            "url_youtube": str(url_youtube or (f"https://youtu.be/{video_id}" if video_id else prev.get("url_youtube") or "")),
            "titre_youtube": str(titre_youtube or prev.get("titre_youtube") or ""),
            "chapitres_nb": int(chapitres_nb if chapitres_nb is not None else (prev.get("chapitres_nb") or 0)),
            "visibilite": str(visibilite or prev.get("visibilite") or ""),
            "taille_mo": float(taille_mo or prev.get("taille_mo") or 0.0),
            "octets_uploades": int(octets_uploades or prev.get("octets_uploades") or 0),
            "youtube_deleted": False if statut_upload == "uploade" else bool(prev.get("youtube_deleted", False)),
            "youtube_deleted_at": "" if statut_upload == "uploade" else str(prev.get("youtube_deleted_at") or ""),
            "date_ajout": prev.get("date_ajout") or datetime.now().isoformat(timespec="seconds"),
            "date_upload": datetime.now().isoformat(timespec="seconds") if statut_upload == "uploade" else str(prev.get("date_upload") or ""),
        }
        courant[nom_f] = entree
        try:
            ecrire_json_atomique(FICHIER_VOD_CATALOG, courant, garder_backup=True)
            _cache_vod_catalog = dict(courant)
        except Exception as e:
            logger.warning(f"[VOD Catalog] Update error on vod_catalog.json: {e}")
        return entree


def obtenir_upload_confirme(nom_fichier, chemin_video=""):
    """
    Retourne l'ID YouTube déjà obtenu pour ce fichier, ou "" s'il faut l'envoyer.

    Un nouvel envoi reste possible si la vidéo est marquée supprimée de YouTube, si son entrée a été
    retirée du catalogue, ou si un fichier de même nom mais de taille différente l'a remplacée.
    """
    nom_f = os.path.basename(str(nom_fichier or "").strip())
    if not nom_f:
        return ""

    def _supprimee(e):
        return bool(e.get("youtube_deleted")) or e.get("statut_upload") == "supprimee_youtube"

    entree = lire_vod_catalog().get(nom_f)
    entree = entree if isinstance(entree, dict) else {}
    if _supprimee(entree):
        return ""
    with lock_state:
        recents = [dict(u) for u in derniers_uploads if isinstance(u, dict) and u.get("fichier") == nom_f]
    recent = recents[-1] if recents else {}
    if _supprimee(recent):
        return ""

    video_id = str(entree.get("video_id") or recent.get("video_id") or "").strip()
    if not video_id:
        return ""

    if chemin_video and os.path.exists(chemin_video):
        octets = os.path.getsize(chemin_video)
        octets_ref = int(entree.get("octets_uploades") or 0)
        # Entrées antérieures à `octets_uploades` : seule la taille arrondie de l'envoi est connue.
        mo_ref = float(recent.get("taille_mo") or 0.0) if recent.get("video_id") == video_id else 0.0
        if octets_ref:
            autre_contenu = octets != octets_ref
        else:
            autre_contenu = mo_ref > 0 and abs(octets / (1024 * 1024) - mo_ref) > 0.2
        if autre_contenu:
            logger.warning(
                f"[Upload] {nom_f} has the same name as an uploaded video ({video_id}) but a different size: "
                f"treated as a new video."
            )
            return ""
    return video_id


def recordings_couvrant_vod(cle_unique, vod, marge_sec=300.0, seuil=0.95):
    """
    Retourne les Recordings (secours locaux) déjà envoyés, ou en attente d'envoi, qui couvrent ensemble
    au moins `seuil` de cette VOD officielle ; liste vide sinon. Évite que le rattrapage republie un live
    dont la VOD officielle est apparue après l'envoi du secours.
    """
    vod_start, vod_end = extraire_fenetre_vod_utc(vod)
    if vod_start <= 0.0 or vod_end <= vod_start:
        return []
    cle = str(cle_unique or "").strip().lower()
    morceaux = []
    for entree in lire_vod_catalog().values():
        if not isinstance(entree, dict) or entree.get("type_capture") != "recording":
            continue
        if str(entree.get("cle_unique") or "").strip().lower() != cle:
            continue
        if entree.get("youtube_deleted") or entree.get("statut_upload") == "supprimee_youtube":
            continue
        fichier = str(entree.get("fichier") or "")
        if not entree.get("video_id") and not any(
            os.path.exists(os.path.join(d, fichier)) for d in (DIR_QUEUE, DIR_FAILED)
        ):
            continue
        rec_start, rec_end = extraire_fenetre_vod_utc(entree)
        if rec_start <= 0.0 or rec_end <= rec_start:
            continue
        debut = max(vod_start, rec_start - marge_sec)
        fin = min(vod_end, rec_end + marge_sec)
        if fin > debut:
            morceaux.append((debut, fin, fichier))

    couvert, curseur = 0.0, vod_start
    for debut, fin, _ in sorted(morceaux):
        couvert += max(0.0, fin - max(debut, curseur))
        curseur = max(curseur, fin)
    if couvert / (vod_end - vod_start) >= seuil:
        return [f for _, _, f in sorted(morceaux)]
    return []


def _indexer_catalog_et_recents(catalog, recents):
    """Construit des index rapides par vod_id / broadcast_id et par (cle_unique, prefixe_date)."""
    par_id = {}
    par_cle_pref = {}

    # 1. Entrées du catalogue persistant (prioritaires)
    for entree in (catalog or {}).values():
        if not isinstance(entree, dict):
            continue
        for vid in (entree.get("vod_ids") or []):
            s = str(vid).strip()
            if s and (s not in par_id or (entree.get("url_youtube") and not par_id[s].get("url_youtube"))):
                par_id[s] = entree
        bid = str(entree.get("broadcast_id") or "").strip()
        if bid:
            for k in (bid, f"twitch_stream_{bid}"):
                if k not in par_id or (entree.get("url_youtube") and not par_id[k].get("url_youtube")):
                    par_id[k] = entree
        cu = str(entree.get("cle_unique") or "").lower()
        pref = str(entree.get("prefixe_date") or "")
        if cu and pref:
            cp = (cu, pref)
            if cp not in par_cle_pref or (entree.get("url_youtube") and not par_cle_pref[cp].get("url_youtube")):
                par_cle_pref[cp] = entree

    # 2. Complément rétroactif depuis derniers_uploads (vidéos uploadées avant la création de vod_catalog.json)
    for u in (recents or []):
        if not isinstance(u, dict):
            continue
        pref, ptf, nom, cle_f = _extraire_meta_depuis_nom_fichier(u.get("fichier", ""))
        cu = str(u.get("cle_unique") or cle_f).lower()
        if cu and pref and (cu, pref) not in par_cle_pref:
            par_cle_pref[(cu, pref)] = {
                "fichier": u.get("fichier", ""),
                "cle_unique": u.get("cle_unique") or cle_f,
                "streamer_nom": nom,
                "plateforme": ptf,
                "vod_ids": [],
                "broadcast_id": "",
                "titre_original": "",
                "url_originale": "",
                "prefixe_date": pref,
                "type_capture": u.get("type_capture", ""),
                "source_dl": u.get("source_dl", ""),
                "statut_upload": "uploade" if u.get("video_id") or u.get("url_youtube") else "",
                "video_id": u.get("video_id", ""),
                "url_youtube": u.get("url_youtube", ""),
                "titre_youtube": u.get("titre", ""),
                "chapitres_nb": int(u.get("chapitres_nb") or 0),
                "visibilite": u.get("visibilite", ""),
                "taille_mo": float(u.get("taille_mo") or 0.0),
                "date_ajout": u.get("date", ""),
                "date_upload": u.get("date", ""),
            }
    return par_id, par_cle_pref


def lister_vod_catalog_enrichi():
    """Retourne la liste chronologique centralisée de toutes les VODs archivées/uploadées (vod_catalog + derniers_uploads)."""
    catalog = lire_vod_catalog()
    with lock_state:
        recents = [dict(u) for u in derniers_uploads]
        fails = set(failed_retries.keys())
    queue_set = set(os.listdir(DIR_QUEUE)) if os.path.isdir(DIR_QUEUE) else set()

    fusion = {}
    for fn, e in catalog.items():
        if not isinstance(e, dict):
            continue
        item = dict(e)
        if not item.get("url_youtube"):
            if fn in queue_set:
                item["statut_upload"] = "en_file"
            elif fn in fails:
                item["statut_upload"] = "en_echec"
        fusion[fn] = item

    for u in recents:
        fn = os.path.basename(str(u.get("fichier") or ""))
        if not fn:
            continue
        if fn in fusion:
            if u.get("url_youtube") and not fusion[fn].get("url_youtube"):
                fusion[fn]["video_id"] = u.get("video_id", "")
                fusion[fn]["url_youtube"] = u.get("url_youtube", "")
                if not fusion[fn].get("youtube_deleted"):
                    fusion[fn]["statut_upload"] = "uploade"
                fusion[fn]["chapitres_nb"] = int(u.get("chapitres_nb") or fusion[fn].get("chapitres_nb") or 0)
            if u.get("youtube_deleted") and not fusion[fn].get("youtube_deleted"):
                fusion[fn]["youtube_deleted"] = True
                fusion[fn]["youtube_deleted_at"] = str(u.get("youtube_deleted_at") or fusion[fn].get("youtube_deleted_at") or "")
                fusion[fn]["statut_upload"] = "supprimee_youtube"
            continue
        pref, ptf, nom, cle_f = _extraire_meta_depuis_nom_fichier(fn)
        est_suppr = bool(u.get("youtube_deleted", False))
        fusion[fn] = {
            "fichier": fn,
            "cle_unique": u.get("cle_unique") or cle_f,
            "streamer_nom": nom,
            "plateforme": ptf,
            "vod_ids": [],
            "broadcast_id": "",
            "titre_original": "",
            "url_originale": "",
            "prefixe_date": pref,
            "type_capture": u.get("type_capture", ""),
            "source_dl": u.get("source_dl", ""),
            "statut_upload": "supprimee_youtube" if est_suppr else "uploade",
            "video_id": u.get("video_id", ""),
            "url_youtube": u.get("url_youtube", ""),
            "titre_youtube": u.get("titre", ""),
            "chapitres_nb": int(u.get("chapitres_nb") or 0),
            "visibilite": u.get("visibilite", ""),
            "taille_mo": float(u.get("taille_mo") or 0.0),
            "youtube_deleted": est_suppr,
            "youtube_deleted_at": str(u.get("youtube_deleted_at") or ""),
            "date_ajout": u.get("date", ""),
            "date_upload": u.get("date", ""),
        }

    liste = list(fusion.values())
    liste.sort(
        key=lambda x: (str(x.get("prefixe_date") or ""), str(x.get("date_upload") or x.get("date_ajout") or "")),
        reverse=True,
    )
    return liste


def supprimer_entree_catalog_upload(fichier="", video_id=""):
    """
    Retire proprement et atomiquement (+ .bak) une entrée de `vod_catalog.json`
    et de `derniers_uploads` (en mémoire + `state.json`), sans altérer `historique_vods.json`.
    """
    global _cache_vod_catalog
    nom_f = os.path.basename(str(fichier or "").strip())
    vid = str(video_id or "").strip()
    if not nom_f and not vid:
        raise ValueError("Missing filename or YouTube video_id.")

    suppr_catalog = 0
    with lock_vod_catalog:
        try:
            data, _ = lire_json_avec_secours(FICHIER_VOD_CATALOG, autoriser_backup=True, type_attendu=dict)
            courant = dict(data) if isinstance(data, dict) else dict(_cache_vod_catalog)
        except LectureJsonErreur as e:
            raise RuntimeError(f"vod_catalog.json unreadable, removal aborted: {e}") from e

        cles_a_retirer = []
        for k, entree in courant.items():
            if nom_f and k == nom_f:
                cles_a_retirer.append(k)
            elif vid and isinstance(entree, dict) and str(entree.get("video_id") or "").strip() == vid:
                cles_a_retirer.append(k)
        for k in cles_a_retirer:
            courant.pop(k, None)
        suppr_catalog = len(cles_a_retirer)
        if suppr_catalog > 0:
            ecrire_json_atomique(FICHIER_VOD_CATALOG, courant, garder_backup=True)
            _cache_vod_catalog = dict(courant)

    suppr_recents = 0
    with lock_state:
        avant = len(derniers_uploads)
        derniers_uploads[:] = [
            u for u in derniers_uploads
            if not (
                (nom_f and os.path.basename(str(u.get("fichier") or "")) == nom_f)
                or (vid and str(u.get("video_id") or "").strip() == vid)
            )
        ]
        suppr_recents = avant - len(derniers_uploads)
    if suppr_recents > 0:
        sauvegarder_etat()

    trouve = (suppr_catalog + suppr_recents) > 0
    if trouve:
        logger.info(
            f"[VOD Catalog] Entry removed manually (fichier={nom_f or '-'}, video_id={vid or '-'}): "
            f"catalog={suppr_catalog}, recent_uploads={suppr_recents}."
        )
    return {
        "ok": True,
        "trouve": trouve,
        "removed_catalog": suppr_catalog,
        "removed_recent": suppr_recents,
        "fichier": nom_f,
        "video_id": vid,
    }


def purger_entrees_supprimees_youtube():
    """
    Purge atomiquement (+ .bak) toutes les entrées marquées `youtube_deleted=True`
    dans `vod_catalog.json` et dans `derniers_uploads` (mémoire + `state.json`).
    """
    global _cache_vod_catalog
    purges_cat = 0
    with lock_vod_catalog:
        try:
            data, _ = lire_json_avec_secours(FICHIER_VOD_CATALOG, autoriser_backup=True, type_attendu=dict)
            courant = dict(data) if isinstance(data, dict) else dict(_cache_vod_catalog)
        except LectureJsonErreur as e:
            raise RuntimeError(f"vod_catalog.json unreadable, purge aborted: {e}") from e

        cles_suppr = [
            k for k, e in courant.items()
            if isinstance(e, dict) and (e.get("youtube_deleted") or e.get("statut_upload") == "supprimee_youtube")
        ]
        for k in cles_suppr:
            courant.pop(k, None)
        purges_cat = len(cles_suppr)
        if purges_cat > 0:
            ecrire_json_atomique(FICHIER_VOD_CATALOG, courant, garder_backup=True)
            _cache_vod_catalog = dict(courant)

    purges_rec = 0
    with lock_state:
        avant = len(derniers_uploads)
        derniers_uploads[:] = [
            u for u in derniers_uploads
            if not (isinstance(u, dict) and u.get("youtube_deleted"))
        ]
        purges_rec = avant - len(derniers_uploads)
    if purges_rec > 0:
        sauvegarder_etat()

    logger.info(f"[VOD Catalog] Purged YouTube-deleted entries: catalog={purges_cat}, recent_uploads={purges_rec}.")
    return {
        "ok": True,
        "purged_catalog": purges_cat,
        "purged_recent": purges_rec,
        "purged_total": max(purges_cat, purges_rec),
    }


def marquer_statuts_youtube_catalog(ids_existants, ids_supprimes):
    """
    Met à jour atomiquement (+ .bak) le drapeau `youtube_deleted` dans `vod_catalog.json`
    et dans `derniers_uploads` (mémoire + `state.json`).
    """
    global _cache_vod_catalog
    exist_set = {str(x).strip() for x in (ids_existants or []) if str(x).strip()}
    del_set = {str(x).strip() for x in (ids_supprimes or []) if str(x).strip()}
    horodatage = datetime.now(timezone.utc).isoformat(timespec="seconds")

    mod_cat = 0
    with lock_vod_catalog:
        try:
            data, _ = lire_json_avec_secours(FICHIER_VOD_CATALOG, autoriser_backup=True, type_attendu=dict)
            courant = dict(data) if isinstance(data, dict) else dict(_cache_vod_catalog)
        except LectureJsonErreur as e:
            raise RuntimeError(f"vod_catalog.json unreadable, sync update aborted: {e}") from e

        for fn, entree in courant.items():
            if not isinstance(entree, dict):
                continue
            vid = str(entree.get("video_id") or "").strip()
            if not vid:
                continue
            if vid in del_set:
                if not entree.get("youtube_deleted") or entree.get("statut_upload") != "supprimee_youtube":
                    entree["youtube_deleted"] = True
                    entree["youtube_deleted_at"] = entree.get("youtube_deleted_at") or horodatage
                    entree["statut_upload"] = "supprimee_youtube"
                    mod_cat += 1
            elif vid in exist_set:
                if entree.get("youtube_deleted") or entree.get("statut_upload") == "supprimee_youtube":
                    entree["youtube_deleted"] = False
                    entree["youtube_deleted_at"] = ""
                    entree["statut_upload"] = "uploade"
                    mod_cat += 1

        if mod_cat > 0:
            ecrire_json_atomique(FICHIER_VOD_CATALOG, courant, garder_backup=True)
            _cache_vod_catalog = dict(courant)

    mod_rec = 0
    with lock_state:
        for u in derniers_uploads:
            if not isinstance(u, dict):
                continue
            vid = str(u.get("video_id") or "").strip()
            if not vid:
                continue
            if vid in del_set and not u.get("youtube_deleted"):
                u["youtube_deleted"] = True
                u["youtube_deleted_at"] = horodatage
                mod_rec += 1
            elif vid in exist_set and u.get("youtube_deleted"):
                u["youtube_deleted"] = False
                u["youtube_deleted_at"] = ""
                mod_rec += 1
    if mod_rec > 0:
        sauvegarder_etat()

    return {"updated_catalog": mod_cat, "updated_recent": mod_rec}


def creer_client_youtube_oauth_non_interactif(fichier_token=None):
    """
    Crée un client YouTube Data API v3 authentifié exclusivement avec les credentials OAuth
    du propriétaire de la chaîne (jamais d'accès anonyme/clé API, pour ne pas confondre
    les vidéos privées avec des vidéos supprimées) et sans jamais ouvrir de flux OAuth interactif.
    """
    token_path = fichier_token or FICHIER_YT_CHAPTERS_TOKEN
    if not token_path or not os.path.isfile(token_path):
        raise RuntimeError(
            "YouTube OAuth token is missing. Authenticate with owner OAuth credentials "
            "(yt_chapters_token.json) before running YouTube Sync."
        )
    try:
        from google.auth.transport.requests import Request
        from google.oauth2.credentials import Credentials
        from googleapiclient.discovery import build
    except ImportError as e:
        raise RuntimeError("Google API libraries are not installed (pip install -r requirements.txt).") from e

    scopes = ["https://www.googleapis.com/auth/youtube"]
    try:
        creds = Credentials.from_authorized_user_file(token_path, scopes)
    except Exception as e:
        raise RuntimeError(f"YouTube OAuth token is invalid or unreadable: {e}") from e

    if not creds or not creds.valid:
        if creds and creds.expired and creds.refresh_token:
            try:
                creds.refresh(Request())
                ecrire_texte_atomique(token_path, creds.to_json(), permissions=0o600)
            except Exception as e:
                raise RuntimeError(
                    f"YouTube OAuth token expired and could not be refreshed: {e}. "
                    "Re-authenticate with owner OAuth credentials."
                ) from e
        else:
            raise RuntimeError(
                "YouTube OAuth token is expired or lacks a refresh token. "
                "Re-authenticate with owner OAuth credentials before running YouTube Sync."
            )

    return build("youtube", "v3", credentials=creds)


def verifier_ids_youtube_en_lot(video_ids, youtube_client=None, fichier_token=None, quota_source="web_ui"):
    """
    Vérifie l'existence d'une liste de `video_id` via `videos.list(part="status")`
    par paquets de 50 IDs (1 unité de quota par paquet).
    N'altère aucun fichier d'état. En cas d'erreur réseau, quota ou auth sur un paquet,
    lève une exception immédiatement afin qu'aucune donnée locale ne soit modifiée.
    """
    ids_uniques = []
    vus = set()
    for raw in (video_ids or []):
        vid = str(raw or "").strip()
        if vid and vid not in vus:
            vus.add(vid)
            ids_uniques.append(vid)

    if not ids_uniques:
        return {"checked": 0, "batches": 0, "existing_ids": [], "deleted_ids": []}

    yt = youtube_client if youtube_client is not None else creer_client_youtube_oauth_non_interactif(fichier_token=fichier_token)
    existants = set()
    batches = 0

    for i in range(0, len(ids_uniques), 50):
        lot = ids_uniques[i:i + 50]
        resp = yt.videos().list(part="status", id=",".join(lot)).execute()
        batches += 1
        try:
            quota_tracker.enregistrer_consommation(quota_source, "videos.list", 1)
        except Exception:
            pass
        if not isinstance(resp, dict) or "items" not in resp:
            raise RuntimeError("Unexpected YouTube API response while checking video status.")
        for item in resp.get("items") or []:
            if isinstance(item, dict) and item.get("id"):
                existants.add(str(item["id"]).strip())

    ids_existants = [vid for vid in ids_uniques if vid in existants]
    ids_supprimes = [vid for vid in ids_uniques if vid not in existants]
    return {
        "checked": len(ids_uniques),
        "batches": batches,
        "existing_ids": ids_existants,
        "deleted_ids": ids_supprimes,
    }


def synchroniser_statut_youtube(youtube_client=None, fichier_token=None):
    """
    Synchronise à la demande les `video_id` locaux (`vod_catalog.json` + `derniers_uploads`)
    avec YouTube Data API v3 (`videos.list`, part=`status`, paquets de 50).
    En cas d'erreur réseau, quota ou auth, ne modifie/supprime rien.
    """
    catalog = lire_vod_catalog()
    with lock_state:
        recents = [dict(u) for u in derniers_uploads]

    tous_ids = []
    for entree in catalog.values():
        if isinstance(entree, dict) and entree.get("video_id"):
            tous_ids.append(str(entree["video_id"]).strip())
    for u in recents:
        if isinstance(u, dict) and u.get("video_id"):
            tous_ids.append(str(u["video_id"]).strip())

    res_api = verifier_ids_youtube_en_lot(
        tous_ids,
        youtube_client=youtube_client,
        fichier_token=fichier_token,
        quota_source="web_ui",
    )
    if res_api["checked"] == 0:
        return {
            "ok": True,
            "checked": 0,
            "batches": 0,
            "existing": 0,
            "deleted": 0,
            "deleted_ids": [],
            "updated_catalog": 0,
            "updated_recent": 0,
        }

    maj = marquer_statuts_youtube_catalog(res_api["existing_ids"], res_api["deleted_ids"])
    logger.info(
        f"[YouTube Sync] Checked {res_api['checked']} video(s) in {res_api['batches']} batch(es): "
        f"{len(res_api['existing_ids'])} existing, {len(res_api['deleted_ids'])} deleted."
    )
    return {
        "ok": True,
        "checked": res_api["checked"],
        "batches": res_api["batches"],
        "existing": len(res_api["existing_ids"]),
        "deleted": len(res_api["deleted_ids"]),
        "deleted_ids": res_api["deleted_ids"],
        **maj,
    }


DELAI_GRACE_CRASH_SEC = 300          # Grâce après crash : le live peut reprendre
FENETRE_RATTACHEMENT_SEC = 30 * 60   # Écart max segment récupéré -> reprise du live


def liste_fichiers_session(session):
    """Segments d'une session (rétrocompatible avec l'ancien champ `fichier_local`)."""
    fichiers = [p for p in (session.get("fichiers_locaux") or []) if p]
    ancien = session.get("fichier_local")
    if not fichiers and ancien:
        fichiers = [ancien]
    elif ancien and ancien not in fichiers:
        fichiers.append(ancien)
    return fichiers


def fichiers_segments_meta(meta):
    """Segments d'un enregistrement actif : préfixe récupéré + fichier en cours."""
    segments = [p for p in (meta.get("fichiers_locaux_prefixe") or []) if p]
    f_actif = meta.get("fichier_actif")
    if f_actif and f_actif not in segments:
        segments.append(f_actif)
    return segments


def session_bloquee_waiting_room(session, maintenant=None):
    """True si la session ne doit pas encore être finalisée (live actif ou grâce post-crash)."""
    maintenant = time.time() if maintenant is None else maintenant
    cle = session.get("cle_unique")
    if cle in enregistrements_en_cours or cle in enregistrements_en_demarrage:
        return True
    return maintenant < float(session.get("recovery_grace_until", 0) or 0)


def suite_du_meme_live_en_attente(session):
    """
    True si une session plus récente du même live attend encore sa VOD (coupure puis reprise du stream).
    La VOD officielle couvre alors souvent les deux morceaux : le premier ne doit pas être envoyé avant.
    """
    fin = float(session.get("end_ts") or session.get("heure_fin") or 0)
    live_id = str(session.get("live_id") or "").strip()
    with lock_state:
        for s in en_attente_vod:
            if s.get("session_id") == session.get("session_id") or s.get("cle_unique") != session.get("cle_unique"):
                continue
            # Ordre par heure de fin : sur Twitch, les deux morceaux partagent la même heure de début.
            if float(s.get("end_ts") or s.get("heure_fin") or 0) <= fin:
                continue
            debut_s = float(s.get("debut_timestamp") or 0)
            live_id_s = str(s.get("live_id") or "").strip()
            if live_id and live_id_s:
                if live_id == live_id_s:
                    return True
            elif abs(debut_s - fin) < FENETRE_RATTACHEMENT_SEC:
                return True
    return False


def rattacher_session_crash_recuperee(cle_unique, twitch_bid, debut_ts):
    """
    Cherche (et retire de en_attente_vod) une session `crash_recovered` correspondant au même live.
    À appeler sous lock_state. Retourne la session ou None.
    """
    for s in en_attente_vod:
        if not s.get("crash_recovered") or s.get("cle_unique") != cle_unique:
            continue
        bid_s = str(s.get("twitch_broadcast_id", "") or "").strip()
        if bid_s and twitch_bid:
            meme_live = bid_s == twitch_bid
        else:
            meme_live = abs(float(debut_ts) - float(s.get("heure_fin", 0) or 0)) < FENETRE_RATTACHEMENT_SEC
        if meme_live:
            en_attente_vod.remove(s)
            return s
    return None


def sauvegarder_etat():
    """Sauvegarde de façon thread-safe et atomique (+ .bak) l'état global dans state.json."""
    with lock_state:
        actifs_serialisables = {
            cle: dict(info["meta"]) for cle, info in enregistrements_en_cours.items()
        }
        etat = {
            "enregistrements_actifs": actifs_serialisables,
            "en_attente_vod": [dict(s) for s in en_attente_vod],
            "failed_retries": {k: dict(v) for k, v in failed_retries.items()},
            "twitch_recovery_misses": {k: dict(v) for k, v in twitch_recovery_misses.items()},
            "derniers_uploads": [dict(u) for u in derniers_uploads[-30:]],
            "uploads_en_pause": bool(uploads_en_pause),
            "pipeline_history": pipeline_tracker.export_history_for_state(),
        }
        try:
            ecrire_json_atomique(FICHIER_STATE, etat, garder_backup=True)
        except Exception as e:
            logger.error(f"Failed to save state.json: {e}")


def obtenir_snapshot_statut():
    """
    Retourne un instantané complet et JSON-sérialisable de l'état temps réel
    (enregistrements actifs avec taille/débit disque, upload/OCR en cours, téléchargements,
    file d'upload, retries, quota YouTube, espace disque et derniers uploads).
    """
    maintenant = time.time()
    with lock_state:
        recs = {}
        for cle, info in enregistrements_en_cours.items():
            meta = dict(info["meta"])
            f_actif = meta.get("fichier_actif", "")
            taille = os.path.getsize(f_actif) if f_actif and os.path.exists(f_actif) else 0
            duree_ecoulee = max(0, int(maintenant - float(meta.get("debut_timestamp") or maintenant)))
            hist_rec = _mesures_debit_rec.setdefault(cle, deque(maxlen=40))
            if not hist_rec or (maintenant - hist_rec[-1][0]) >= 1.5:
                hist_rec.append((maintenant, taille))
            # Fenêtre glissante ~20s pour un débit lissé stable malgré les flushes HLS par paquets
            while len(hist_rec) > 2 and (maintenant - hist_rec[0][0]) > 25.0:
                hist_rec.popleft()

            debit_mbps = 0.0
            if len(hist_rec) >= 2:
                dt = hist_rec[-1][0] - hist_rec[0][0]
                d_octets = hist_rec[-1][1] - hist_rec[0][1]
                if dt >= 2.0 and d_octets > 0:
                    debit_mbps = round((d_octets * 8.0) / (dt * 1_000_000.0), 2)
            if debit_mbps <= 0.0 and duree_ecoulee >= 5 and taille > 0:
                debit_mbps = round((taille * 8.0) / (duree_ecoulee * 1_000_000.0), 2)
            meta["taille_octets"] = taille
            meta["taille_mo"] = round(taille / (1024 * 1024), 1)
            meta["debit_mbps"] = debit_mbps
            meta["duree_ecoulee_sec"] = duree_ecoulee
            recs[cle] = meta

            jid_rec = pipeline_tracker.find_by_cle_recording(cle)
            if jid_rec:
                pipeline_tracker.update_progress(
                    jid_rec,
                    "recording",
                    percent=None,
                    speed=f"{debit_mbps:.2f} Mbps" if debit_mbps > 0 else "",
                    downloaded_bytes=taille,
                    total_bytes=None,
                    eta_sec=None,
                    indeterminate=True,
                )

        # Nettoie les anciennes clés de mesure débit
        for k_old in list(_mesures_debit_rec.keys()):
            if k_old not in recs:
                _mesures_debit_rec.pop(k_old, None)

        upload_courant = dict(upload_actif) if isinstance(upload_actif, dict) else None
        dls_courants = {k: dict(v) for k, v in telechargements_actifs.items()}
        attente = []
        for s in en_attente_vod:
            item = dict(s)
            item["en_traitement"] = item.get("session_id") in sessions_en_traitement
            item["verifier_maintenant"] = bool(item.get("verifier_maintenant", False))
            attente.append(item)
        retries = {k: dict(v) for k, v in failed_retries.items()}
        recents = [dict(u) for u in derniers_uploads[-30:]]
        en_pause = bool(uploads_en_pause)
        en_drain = bool(mode_drain_actif)

    drain_pret = verifier_notification_drain_pret() if en_drain else False

    with lock_rattrapage:
        feux_rouges = [k for k, v in statut_rattrapage.items() if v]

    queue_files = []
    if os.path.isdir(DIR_QUEUE):
        for f in sorted(os.listdir(DIR_QUEUE)):
            if f.endswith(".mp4"):
                p = os.path.join(DIR_QUEUE, f)
                taille = os.path.getsize(p) if os.path.exists(p) else 0
                queue_files.append({
                    "fichier": f,
                    "taille_mo": round(taille / (1024 * 1024), 1),
                    "a_cache_chapitres": os.path.isfile(chemin_cache_chapitres(p)),
                })

    return {
        "timestamp": maintenant,
        "mode_daemon": True,
        "pid": os.getpid(),
        "os": platform.system(),
        "uploads_en_pause": en_pause,
        "mode_drain": en_drain,
        "drain_pret": drain_pret,
        "feux_rouges": feux_rouges,
        "enregistrements_actifs": recs,
        "upload_actif": upload_courant,
        "telechargements_actifs": dls_courants,
        "en_attente_vod": attente,
        "upload_queue": queue_files,
        "failed_retries": retries,
        "derniers_uploads": recents,
        "quota_youtube": quota_tracker.obtenir_resume(maintenant=maintenant),
        "espace_disque": obtenir_espace_disque(BASE_DIR),
        "sous_processus_actifs": process_registry.lister_actifs(),
        "sync_maps": dict(_etat_sync_maps),
        "maps_sans_ko": lister_maps_sans_traduction_ko(FICHIER_MAPS_OW2) if lister_maps_sans_traduction_ko else [],
        "discord": discord_notifier.statut_configuration(),
        "rattrapage_cible": {
            "actif": dict(_rattrapage_cible_actif) if _rattrapage_cible_actif else None,
            "en_attente": len(_file_rattrapage_cible),
        },
        "pipeline_jobs": pipeline_tracker.export_snapshot(now=maintenant),
    }


exporter_etat_memoire = obtenir_snapshot_statut


def definir_pause_uploads(en_pause):
    """Active ou lève la pause manuelle de la file d'upload YouTube (interrompt immédiatement OCR/upload en cours et persiste l'état)."""
    global uploads_en_pause
    with lock_state:
        uploads_en_pause = bool(en_pause)
        if uploads_en_pause:
            pause_uploads_event.set()
        else:
            pause_uploads_event.clear()
    sauvegarder_etat()
    logger.info(f"[Control] YouTube upload queue {'PAUSED (active interruption)' if uploads_en_pause else 'RESUMED'}.")
    return uploads_en_pause


def est_drain_pret():
    """Retourne True si le mode drain est actif et qu'aucun live, téléchargement ou upload ne tourne."""
    with lock_state:
        if not mode_drain_actif:
            return False
        if enregistrements_en_cours or enregistrements_en_demarrage or telechargements_actifs or upload_actif:
            return False
    with lock_rattrapage_cible:
        if _rattrapage_cible_actif:
            return False
    return True


def verifier_notification_drain_pret():
    """Vérifie si le mode drain est prêt pour redémarrage et envoie une notification Discord unique."""
    global _drain_notifie
    if not est_drain_pret():
        return False
    a_notifier = False
    with lock_state:
        if mode_drain_actif and not _drain_notifie:
            _drain_notifie = True
            a_notifier = True
    if a_notifier:
        logger.info("[Drain] All activities finished: safe restart possible.")
        try:
            disque = obtenir_espace_disque(BASE_DIR)
            discord_notifier.notifier_demarrage_arret(
                "ready for restart (drain mode completed)",
                f"{platform.system()} (PID {os.getpid()})",
                disque.get("libre_go", 0.0),
            )
        except Exception:
            pass
    return True


def definir_mode_drain(actif):
    """Enables or disables drain mode (blocks any new capture or catch-up)."""
    global mode_drain_actif, _drain_notifie
    with lock_state:
        mode_drain_actif = bool(actif)
        _drain_notifie = False
    logger.info(
        "[Control] Drain mode ENABLED (no new capture or catch-up will start)."
        if mode_drain_actif
        else "[Control] Drain mode DISABLED (normal monitoring resumed)."
    )
    pret = verifier_notification_drain_pret() if mode_drain_actif else False
    return {"mode_drain": mode_drain_actif, "drain_pret": pret}


def demander_rattrapage_immediat():
    """Wakes up the catch-up thread immediately to start a cycle."""
    logger.info("[Control] Immediate catch-up cycle requested.")
    rattrapage_wake_event.set()
    return True


def session_prete_pour_post_live(session, maintenant=None):
    """Returns True when a pending session is ready for post-live VOD verification."""
    if maintenant is None:
        maintenant = time.time()
    if bool(session.get("verifier_maintenant")):
        return True
    if session_bloquee_waiting_room(session, maintenant):
        return False
    if suite_du_meme_live_en_attente(session):
        return False
    return (maintenant - float(session["heure_fin"])) >= (HEURES_ATTENTE * 3600)


def forcer_verification_vod(session_id):
    """
    Marks a pending post-live session for immediate VOD verification and wakes the main loop.
    Preserves `heure_fin` and `end_ts` so VOD time-window matching remains accurate.
    Returns (ok: bool, http_status: int, message: str).
    """
    sid = str(session_id or "").strip()
    if not sid:
        return False, 400, "Missing session_id."

    with lock_state:
        if sid in sessions_en_traitement:
            return False, 409, f"VOD verification is already in progress for session {sid}."
        cible = None
        for s in en_attente_vod:
            if s.get("session_id") == sid:
                cible = s
                break
        if cible is None:
            return False, 404, f"Pending session not found: {sid}."
        if bool(cible.get("verifier_maintenant")):
            return False, 409, f"Immediate VOD verification is already queued for session {sid}."
        cible["verifier_maintenant"] = True
        cible["prochain_essai_ts"] = 0.0
        cle = cible.get("cle_unique", sid)

    sauvegarder_etat()
    postlive_wake_event.set()
    logger.info(f"[Control] Immediate VOD check requested for {cle} (session {sid}).")
    return True, 200, f"Immediate VOD check triggered for {cle}."


def _attendre_prochain_cycle(delai_sec):
    """Interruptible wait for the main loop: wakes immediately on stop_event or postlive_wake_event."""
    if stop_event.is_set():
        return
    if postlive_wake_event.is_set():
        postlive_wake_event.clear()
        return
    echeance = time.monotonic() + max(0.0, float(delai_sec))
    while not stop_event.is_set():
        restant = echeance - time.monotonic()
        if restant <= 0:
            break
        if postlive_wake_event.wait(timeout=min(0.1, restant)):
            postlive_wake_event.clear()
            break


def relancer_failed_maintenant(nom_fichier):
    """Immediately moves a file from failed_uploads back into upload_queue."""
    nom_sur = os.path.basename(str(nom_fichier or "").strip())
    if not nom_sur or not nom_sur.endswith(".mp4"):
        return False, "Invalid filename"
    src = os.path.join(DIR_FAILED, nom_sur)
    dst = os.path.join(DIR_QUEUE, nom_sur)
    if not os.path.isfile(src):
        return False, f"File not found in failed_uploads: {nom_sur}"
    try:
        deplacer_vers_queue_atomique(src, dst, eviter_collision=False)
        with lock_state:
            if nom_sur in failed_retries:
                failed_retries[nom_sur]["tentatives"] = 0
                failed_retries[nom_sur]["prochain_essai"] = 0.0
                failed_retries[nom_sur]["quota"] = False
        sauvegarder_etat()
        logger.info(f"[Control] Manual immediate requeue into upload queue: {nom_sur}")
        return True, f"{nom_sur} requeued into upload_queue"
    except Exception as e:
        return False, str(e)


def arreter_enregistrement_streamer(cle_unique):
    """Stops an active live recording cleanly and moves the file to the PostLive waiting room."""
    with lock_state:
        info = enregistrements_en_cours.pop(cle_unique, None)
    if not info:
        return False, f"No active recording for {cle_unique}"

    proc = info["processus"]
    meta = info["meta"]
    logger.info(f"[Control] Manual stop requested for recording {cle_unique} (PID {proc.pid})...")
    tuer_arbre_processus(proc)
    f_actif = meta["fichier_actif"]
    if os.path.exists(f_actif) and os.path.getsize(f_actif) > 1024:
        fin_ts = time.time()
        session_id = f"{meta['prefixe_date']}_{cle_unique}_{int(fin_ts)}"
        debut_utc = normaliser_timestamp_utc(meta.get("start_ts") or meta.get("debut_timestamp"))
        lid = str(meta.get("live_id") or meta.get("stream_id") or meta.get("twitch_broadcast_id") or "").strip()
        with lock_state:
            en_attente_vod.append({
                "session_id": session_id,
                "cle_unique": cle_unique,
                "nom": meta["nom"],
                "plateforme": meta["plateforme"],
                "id_chaine": meta["id_chaine"],
                "prefixe_date": meta["prefixe_date"],
                "debut_timestamp": debut_utc,
                "heure_fin": fin_ts,
                "start_ts": debut_utc,
                "end_ts": fin_ts,
                "live_id": lid,
                "stream_id": lid,
                "fichier_local": f_actif,
                "fichiers_locaux": fichiers_segments_meta(meta),
                "twitch_broadcast_id": meta.get("twitch_broadcast_id", ""),
                "twitch_started_timestamp": meta.get("twitch_started_timestamp", 0.0),
            })
        sauvegarder_etat()
        return True, f"Recording {cle_unique} stopped and moved to PostLive waiting room"
    sauvegarder_etat()
    return True, f"Recording {cle_unique} stopped (empty or unusable file)"


def recharger_parametres_config():
    """Recharge à chaud les paramètres numériques/booléens de config.json sans redémarrer."""
    global CFG, HEURES_ATTENTE, MAX_RATTRAPAGE, HEURES_INTERVALLE_RATTRAPAGE, NB_LIVES_A_CONSERVER
    global FINAL_VODS_MAX_GO, DISQUE_SEUIL_MIN_RATTRAPAGE, DISQUE_SEUIL_MIN_LIVE, RETENTION_LOGS_REC_JOURS
    global HTTP_TIMEOUT, INTERVALLE_SURVEILLANCE_SEC, INTERVALLE_QUEUE_SEC, RETRY_FAILED_MAX_TENTATIVES
    global RETRY_FAILED_DELAIS_MINUTES, RETRY_QUOTA_DELAI_MINUTES, TIMEZONE_LOCALE
    global TWITCH_RECOVERY_ACTIVER_RATTRAPAGE_CACHE, TWITCH_RECOVERY_MAX_AGE_JOURS
    global TWITCH_RECOVERY_UTILISER_CLI_FALLBACK, TWITCH_UNMUTE_VOD, TWITCH_RECOVERY_MAX_WORKERS
    global AUTO_CHAPTERS_ACTIVER, AUTO_CHAPTERS_UNIQUEMENT_PUBLIC, AUTO_CHAPTERS_MIN_LIGNES, AUTO_CHAPTERS_PROFIL_LIVE
    global AUTO_SYNC_MAPS_DEMARRAGE, AUTO_SYNC_MAPS_INTERVALLE_JOURS
    global TIMEOUT_DL_GLOBAL, TIMEOUT_DL_INACTIVITE, TIMEOUT_UPLOAD_GLOBAL, TIMEOUT_UPLOAD_INACTIVITE

    CFG = charger_config()
    HEURES_ATTENTE = float(CFG["heures_attente_post_live"])
    MAX_RATTRAPAGE = int(CFG["max_rattrapage_par_cycle"])
    HEURES_INTERVALLE_RATTRAPAGE = float(CFG["heures_intervalle_rattrapage"])
    NB_LIVES_A_CONSERVER = int(CFG["nb_lives_a_conserver"])
    FINAL_VODS_MAX_GO = float(CFG.get("final_vods_max_go", 0.0))
    DISQUE_SEUIL_MIN_RATTRAPAGE = float(CFG.get("disque_seuil_min_go_rattrapage", 30.0))
    DISQUE_SEUIL_MIN_LIVE = float(CFG.get("disque_seuil_min_go_live", 10.0))
    RETENTION_LOGS_REC_JOURS = int(CFG.get("retention_logs_enregistrements_jours", 30))
    HTTP_TIMEOUT = int(CFG["http_timeout_sec"])
    INTERVALLE_SURVEILLANCE_SEC = int(CFG["intervalle_surveillance_sec"])
    INTERVALLE_QUEUE_SEC = int(CFG["intervalle_queue_sec"])
    RETRY_FAILED_MAX_TENTATIVES = int(CFG["retry_failed_max_tentatives"])
    RETRY_FAILED_DELAIS_MINUTES = list(CFG["retry_failed_delais_minutes"])
    RETRY_QUOTA_DELAI_MINUTES = int(CFG["retry_quota_delai_minutes"])
    TIMEZONE_LOCALE = str(CFG.get("timezone_locale", "Europe/Paris"))
    TWITCH_RECOVERY_ACTIVER_RATTRAPAGE_CACHE = bool(CFG.get("twitch_recovery_activer_rattrapage_cache", True))
    TWITCH_RECOVERY_MAX_AGE_JOURS = int(CFG.get("twitch_recovery_max_age_jours", 14))
    TWITCH_RECOVERY_UTILISER_CLI_FALLBACK = bool(CFG.get("twitch_recovery_utiliser_cli_fallback", True))
    TWITCH_UNMUTE_VOD = bool(CFG.get("twitch_unmute_vod", True))
    TWITCH_RECOVERY_MAX_WORKERS = int(CFG.get("twitch_recovery_max_workers", 24))
    AUTO_CHAPTERS_ACTIVER = bool(CFG.get("auto_chapters_activer", True))
    AUTO_CHAPTERS_UNIQUEMENT_PUBLIC = bool(CFG.get("auto_chapters_uniquement_public", True))
    AUTO_CHAPTERS_MIN_LIGNES = int(CFG.get("auto_chapters_min_lignes", 2))
    AUTO_CHAPTERS_PROFIL_LIVE = str(CFG.get("auto_chapters_profil_live", "auto_live"))
    AUTO_SYNC_MAPS_DEMARRAGE = bool(CFG.get("auto_sync_maps_demarrage", True))
    AUTO_SYNC_MAPS_INTERVALLE_JOURS = float(CFG.get("auto_sync_maps_intervalle_jours", 7.0))
    TIMEOUT_DL_GLOBAL = int(CFG.get("timeout_dl_global_sec", 10800))
    TIMEOUT_DL_INACTIVITE = int(CFG.get("timeout_dl_inactivite_sec", 300))
    TIMEOUT_UPLOAD_GLOBAL = int(CFG.get("timeout_upload_global_sec", 14400))
    TIMEOUT_UPLOAD_INACTIVITE = int(CFG.get("timeout_upload_inactivite_sec", 300))
    quota_tracker.limite_journaliere = max(1000, int(CFG.get("youtube_quota_journalier", 10000)))
    twitch_recovery.unmute_vod = TWITCH_UNMUTE_VOD
    twitch_recovery.utiliser_cli_fallback = TWITCH_RECOVERY_UTILISER_CLI_FALLBACK
    twitch_recovery.max_workers = max(4, min(TWITCH_RECOVERY_MAX_WORKERS, 64))
    twitch_recovery.configurer_sources(CFG.get("twitch_recovery_sources"))
    discord_notifier.configurer_options(CFG)
    healthcheck_pinger.intervalle_sec = max(60, int(CFG.get("healthchecks_intervalle_sec", 300)))
    logger.info("[Config] Parameters from config.json hot-reloaded.")
    return CFG


def charger_etat_au_demarrage():
    """Restores waiting room, retries, recovery cache, and interrupted recordings."""
    try:
        etat, depuis_bak = lire_json_avec_secours(
            FICHIER_STATE,
            autoriser_backup=True,
            type_attendu=dict,
        )
    except LectureJsonErreur as e:
        logger.critical(f"[Recovery] state.json and its backup are unreadable: {e}")
        if os.path.exists(FICHIER_STATE):
            quarantaine = f"{FICHIER_STATE}.corrupt.{int(time.time())}"
            try:
                shutil.copyfile(FICHIER_STATE, quarantaine)
                logger.warning(f"[Recovery] Quarantine copy preserved: {quarantaine}")
            except Exception:
                pass
        return

    if etat is None:
        return

    if depuis_bak:
        logger.warning("[Recovery] State restored from state.json.bak after a corrupted state.json.")

    try:
        global uploads_en_pause
        maintenant = time.time()
        with lock_state:
            uploads_en_pause = bool(etat.get("uploads_en_pause", False))
            if uploads_en_pause:
                pause_uploads_event.set()
                logger.info("[Recovery] Upload queue restored in manual PAUSE mode.")
            else:
                pause_uploads_event.clear()

            en_attente_vod.clear()
            en_attente_vod.extend(etat.get("en_attente_vod", []))

            derniers_uploads.clear()
            raw_recent = etat.get("derniers_uploads", [])
            if isinstance(raw_recent, list):
                derniers_uploads.extend([u for u in raw_recent if isinstance(u, dict)][-30:])

            pipeline_tracker.load_history_from_state(etat.get("pipeline_history", []))

            failed_retries.clear()
            raw_retries = etat.get("failed_retries", {})
            if isinstance(raw_retries, dict):
                for nom_f, meta_r in raw_retries.items():
                    # Conserve le suivi si le fichier est dans failed_uploads OU déjà réinjecté en upload_queue
                    if (
                        os.path.exists(os.path.join(DIR_FAILED, nom_f))
                        or os.path.exists(os.path.join(DIR_QUEUE, nom_f))
                    ):
                        failed_retries[nom_f] = meta_r

            twitch_recovery_misses.clear()
            raw_misses = etat.get("twitch_recovery_misses", {})
            if isinstance(raw_misses, dict):
                # Purge automatique des entrées de plus de 65 jours
                for bid, meta_m in raw_misses.items():
                    ts_m = float(meta_m.get("start_timestamp") or meta_m.get("dernier_essai") or 0)
                    if ts_m == 0 or (maintenant - ts_m) <= (65 * 86400):
                        twitch_recovery_misses[bid] = meta_m

            interrompus = etat.get("enregistrements_actifs", {})
            fichiers_deja_en_attente = {s.get("fichier_local") for s in en_attente_vod}

            for cle, meta in interrompus.items():
                candidats = []
                for champ in ("fichier_actif", "fichier_sortie", "fichier_secours"):
                    chemin = meta.get(champ, "")
                    if chemin and chemin not in candidats:
                        candidats.append(chemin)

                fichier_valide = None
                for candidat in candidats:
                    if os.path.exists(candidat) and os.path.getsize(candidat) > 1024:
                        fichier_valide = candidat
                        break

                if fichier_valide and fichier_valide not in fichiers_deja_en_attente:
                    logger.warning(f"[Crash Recovery] Interrupted recording recovered for {cle}: {fichier_valide}")
                    fin_ts = time.time()
                    debut_utc = normaliser_timestamp_utc(meta.get("start_ts") or meta.get("debut_timestamp"))
                    lid = str(meta.get("live_id") or meta.get("stream_id") or meta.get("twitch_broadcast_id") or "").strip()
                    en_attente_vod.append({
                        "session_id": f"{meta['prefixe_date']}_{cle}_{int(fin_ts)}",
                        "cle_unique": cle,
                        "nom": meta["nom"],
                        "plateforme": meta["plateforme"],
                        "id_chaine": meta["id_chaine"],
                        "prefixe_date": meta["prefixe_date"],
                        "debut_timestamp": debut_utc,
                        "heure_fin": fin_ts,
                        "start_ts": debut_utc,
                        "end_ts": fin_ts,
                        "live_id": lid,
                        "stream_id": lid,
                        "fichier_local": fichier_valide,
                        "fichiers_locaux": [
                            p for p in (meta.get("fichiers_locaux_prefixe") or []) if p and p != fichier_valide
                        ] + [fichier_valide],
                        "crash_recovered": True,
                        "recovery_grace_until": fin_ts + DELAI_GRACE_CRASH_SEC,
                        "twitch_broadcast_id": meta.get("twitch_broadcast_id", ""),
                        "twitch_started_timestamp": meta.get("twitch_started_timestamp", 0.0),
                    })
                    fichiers_deja_en_attente.add(fichier_valide)

            pipeline_tracker.reconcile_waiting_sessions(en_attente_vod)

        sauvegarder_etat()
        with lock_state:
            if en_attente_vod:
                logger.info(f"[Recovery] {len(en_attente_vod)} session(s) restored to waiting room.")
            if failed_retries:
                logger.info(f"[Recovery] {len(failed_retries)} file(s) pending retry in failed_uploads/upload_queue.")
    except Exception as e:
        logger.error(f"Failed to restore state.json: {e}", exc_info=True)


def charger_streamers():
    """Loads streamers.json and indexes each entry by unique key '{nom}_{plateforme}'."""
    streamers_map = {}
    try:
        with open(FICHIER_STREAMERS, "r", encoding="utf-8") as f:
            data = json.load(f)
        for s in data.get("streamers", []):
            cle_unique = f"{s['nom']}_{s['plateforme']}"
            streamers_map[cle_unique] = s
    except Exception as e:
        logger.error(f"Error reading streamers.json: {e}")
    return streamers_map


# ==============================================================================
# 4. OUTILS RÉSEAU, DATES, LOGS SOUS-PROCESSUS & DÉTECTION VOD (CHZZK + TWITCH)
# ==============================================================================

def obtenir_tz_locale():
    """Retourne la timezone configurée (Europe/Paris) ou None (heure système) si indisponible."""
    if ZoneInfo is not None:
        try:
            return ZoneInfo(TIMEZONE_LOCALE)
        except Exception:
            return None
    return None


def obtenir_heure_prefixe(plateforme, timestamp_source=None):
    """CHZZK = Heure de Séoul (UTC+9) | Twitch = Heure locale (Europe/Paris)."""
    if plateforme == "chzzk":
        kst = timezone(timedelta(hours=9))
        dt = datetime.fromtimestamp(timestamp_source, tz=kst) if timestamp_source else datetime.now(kst)
        return dt.strftime("%Y%m%d_%H%M")
    tz_loc = obtenir_tz_locale()
    dt = datetime.fromtimestamp(timestamp_source, tz=tz_loc) if timestamp_source else datetime.now(tz_loc)
    return dt.strftime("%Y%m%d_%H%M")


def formater_date_affichage(nom_fichier):
    """Transforme '20261128_1830_chzzk_Xzi.mp4' en '28 11 2026' pour YouTube."""
    try:
        date_str = nom_fichier.split("_")[0]
        if len(date_str) == 8 and date_str.isdigit():
            return f"{date_str[6:8]} {date_str[4:6]} {date_str[0:4]}"
    except Exception:
        pass
    return datetime.now().strftime("%d %m %Y")


def parse_publish_date_kst(publish_date_str):
    """Convertit 'YYYY-MM-DD HH:MM:SS' (KST UTC+9) en timestamp Unix UTC."""
    try:
        kst = timezone(timedelta(hours=9))
        dt = datetime.strptime(publish_date_str.strip(), "%Y-%m-%d %H:%M:%S").replace(tzinfo=kst)
        return dt.astimezone(timezone.utc).timestamp()
    except Exception:
        return 0.0


def normaliser_timestamp_utc(valeur, default_tz=timezone.utc):
    """
    Normalise un horodatage (float/int Unix, datetime, ISO-8601 avec ou sans fuseau,
    ou date CHZZK 'YYYY-MM-DD HH:MM:SS') en timestamp Unix UTC (float >= 0.0).
    """
    if valeur is None or valeur == "":
        return 0.0
    if isinstance(valeur, (int, float)):
        v = float(valeur)
        return v if v > 0.0 else 0.0
    if isinstance(valeur, datetime):
        dt = valeur if valeur.tzinfo is not None else valeur.replace(tzinfo=default_tz)
        return dt.astimezone(timezone.utc).timestamp()
    if isinstance(valeur, str):
        s = valeur.strip()
        if not s:
            return 0.0
        try:
            v = float(s)
            return v if v > 0.0 else 0.0
        except ValueError:
            pass
        iso = s[:-1] + "+00:00" if s.endswith("Z") else s
        try:
            dt = datetime.fromisoformat(iso)
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=default_tz)
            return dt.astimezone(timezone.utc).timestamp()
        except ValueError:
            pass
        for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S"):
            try:
                dt = datetime.strptime(s, fmt).replace(tzinfo=default_tz)
                return dt.astimezone(timezone.utc).timestamp()
            except ValueError:
                continue
    return 0.0


def extraire_fenetre_vod_utc(vod, session_start_ts=0.0, session_end_ts=0.0):
    """
    Extrait la fenêtre temporelle UTC `(vod_start_ts, vod_end_ts)` d'une VOD (Twitch, CHZZK ou entrée catalogue).
    Prend en charge les dates CHZZK en KST (UTC+9) et les champs `start_ts`/`end_ts` ou `timestamp`+`duration`.
    """
    if not isinstance(vod, dict):
        return 0.0, 0.0

    ptf = str(vod.get("plateforme") or vod.get("source") or "").lower()
    tz_defaut = timezone(timedelta(hours=9)) if "chzzk" in ptf else timezone.utc

    start_ts = normaliser_timestamp_utc(vod.get("start_ts"), default_tz=tz_defaut)
    end_ts = normaliser_timestamp_utc(vod.get("end_ts"), default_tz=tz_defaut)
    duration = float(vod.get("duration") or 0.0)

    if start_ts > 0.0 and end_ts > 0.0:
        return start_ts, max(start_ts, end_ts)

    ts = normaliser_timestamp_utc(vod.get("timestamp"), default_tz=tz_defaut)
    if ts <= 0.0 and vod.get("publishDate"):
        ts = normaliser_timestamp_utc(vod.get("publishDate"), default_tz=timezone(timedelta(hours=9)))

    ts_type = str(vod.get("ts_type") or ("publish" if "chzzk" in ptf else "start")).lower()
    if ts > 0.0:
        if ts_type == "publish":
            if duration > 0.0:
                vod_end = ts
                vod_start = max(0.0, ts - duration)
            else:
                vod_start = ts
                vod_end = ts
        else:
            vod_start = ts
            vod_end = ts + duration if duration > 0.0 else ts
        if start_ts > 0.0:
            vod_start = start_ts
        if end_ts > 0.0:
            vod_end = end_ts
        return vod_start, max(vod_start, vod_end)

    if start_ts > 0.0:
        return start_ts, start_ts + duration if duration > 0.0 else start_ts
    if end_ts > 0.0:
        return max(0.0, end_ts - duration) if duration > 0.0 else end_ts, end_ts

    s_start = normaliser_timestamp_utc(session_start_ts)
    s_end = normaliser_timestamp_utc(session_end_ts)
    if s_start > 0.0:
        return s_start, max(s_start, s_end) if s_end > 0.0 else s_start
    return 0.0, 0.0


def _ids_session_live(obj):
    """Extrait l'ensemble normalisé des identifiants de session live (live_id, stream_id, broadcast_id)."""
    if not isinstance(obj, dict):
        return set()
    ids = set()
    for champ in ("live_id", "stream_id", "broadcast_id", "twitch_broadcast_id"):
        val = str(obj.get(champ) or "").strip()
        if val:
            ids.add(val)
    return ids


def trouver_clean_vod_couvrant_recording(
    session,
    catalog=None,
    vods_en_ligne=None,
    hist_set=None,
    marge_sec=300.0,
    seuil_chevauchement=0.80,
):
    """
    Vérifie si une Clean VOD (déjà enregistrée dans vod_catalog.json en file/uploadée
    ou déjà archivée dans historique_vods.json pour le même streamer) couvre déjà ce Recording.

    Critères :
      - même `live_id` / `stream_id` / `broadcast_id` non vide, OU
      - chevauchement temporel UTC >= 80 % de la durée du Recording dans `[vod_start - 5 min, vod_end + 5 min]`.
      - Garde-fou durée <= 0 (crash instantané) : couvert si `rec_start` est dans `[vod_start - 5 min, vod_end + 5 min]`.

    Retourne un dict descriptif si couvert, sinon None.
    """
    if not isinstance(session, dict):
        return None

    cle_unique = str(session.get("cle_unique") or "").strip().lower()
    ptf = str(session.get("plateforme") or "").strip().lower()
    tz_defaut = timezone(timedelta(hours=9)) if ptf == "chzzk" else timezone.utc

    rec_ids = _ids_session_live(session)
    rec_start = normaliser_timestamp_utc(
        session.get("start_ts") if session.get("start_ts") is not None else session.get("debut_timestamp"),
        default_tz=tz_defaut,
    )
    rec_end = normaliser_timestamp_utc(
        session.get("end_ts") if session.get("end_ts") is not None else session.get("heure_fin"),
        default_tz=tz_defaut,
    )

    cat = catalog if isinstance(catalog, dict) else lire_vod_catalog()
    candidats = []

    # 1. Clean VODs du catalogue persistant (en file, en cours d'upload ou déjà uploadées)
    for entree in (cat or {}).values():
        if not isinstance(entree, dict):
            continue
        if str(entree.get("type_capture") or "") not in ("vod_propre", "vod_recuperee"):
            continue
        cu_e = str(entree.get("cle_unique") or "").strip().lower()
        if cle_unique and cu_e and cu_e != cle_unique:
            continue
        vod_start, vod_end = extraire_fenetre_vod_utc(entree)
        vod_label = (
            (entree.get("vod_ids") or [None])[0]
            or entree.get("live_id")
            or entree.get("broadcast_id")
            or entree.get("fichier")
            or "unknown"
        )
        candidats.append({
            "vod_id": str(vod_label),
            "live_ids": _ids_session_live(entree),
            "start_ts": vod_start,
            "end_ts": vod_end,
            "entry": entree,
        })

    # 2. Clean VODs déjà dans l'historique retournées par l'API (filet de sécurité rétroactif)
    if vods_en_ligne and hist_set:
        for v in vods_en_ligne:
            if not isinstance(v, dict) or not vod_deja_dans_historique(v, hist_set):
                continue
            vod_start, vod_end = extraire_fenetre_vod_utc(v)
            candidats.append({
                "vod_id": str(v.get("id") or v.get("broadcast_id") or "unknown"),
                "live_ids": _ids_session_live(v),
                "start_ts": vod_start,
                "end_ts": vod_end,
                "entry": v,
            })

    for cand in candidats:
        # Critère 1 : même live_id / stream_id / broadcast_id
        communs = rec_ids & cand["live_ids"]
        if communs:
            id_match = sorted(communs)[0]
            return {
                "vod_id": cand["vod_id"],
                "raison": f"matching live_id={id_match}",
                "overlap_ratio": 1.0,
                "entry": cand["entry"],
            }

        # Critère 2 : chevauchement temporel UTC dans [vod_start - marge, vod_end + marge]
        vod_start = cand["start_ts"]
        vod_end = cand["end_ts"]
        if rec_start <= 0.0 or vod_start <= 0.0 or vod_end <= 0.0:
            continue
        win_start = vod_start - float(marge_sec)
        win_end = vod_end + float(marge_sec)

        if rec_end <= rec_start:
            # Garde-fou durée <= 0 (crash instantané) : pas de division par zéro
            if win_start <= rec_start <= win_end:
                return {
                    "vod_id": cand["vod_id"],
                    "raison": "instant recording start within Clean VOD window (±5 min)",
                    "overlap_ratio": 1.0,
                    "entry": cand["entry"],
                }
            continue

        rec_dur = rec_end - rec_start
        overlap = max(0.0, min(rec_end, win_end) - max(rec_start, win_start))
        ratio = overlap / rec_dur
        if ratio >= float(seuil_chevauchement):
            return {
                "vod_id": cand["vod_id"],
                "raison": f"temporal overlap {ratio * 100:.1f}% (>= {seuil_chevauchement * 100:.0f}%)",
                "overlap_ratio": ratio,
                "entry": cand["entry"],
            }

    return None


def obtenir_duree_locale(chemin_fichier):
    cmd = [
        "ffprobe", "-v", "error",
        "-show_entries", "format=duration",
        "-of", "default=noprint_wrappers=1:nokey=1",
        chemin_fichier
    ]
    try:
        out = subprocess.check_output(cmd, text=True, timeout=30, stderr=subprocess.PIPE).strip()
        return float(out)
    except Exception as e:
        logger.warning(f"Unable to read local duration of {chemin_fichier}: {e}")
        return 0.0


def chemin_cache_chapitres(chemin_video):
    """Path to the `.chapters.txt` sidecar file caching OCR results for a VOD."""
    base = chemin_video.rsplit(".", 1)[0] if "." in os.path.basename(chemin_video) else chemin_video
    return f"{base}.chapters.txt"


def deplacer_sidecar_chapitres(source_video, destination_video):
    """Moves the `.chapters.txt` sidecar alongside its video (e.g. upload_queue <-> failed_uploads)."""
    src_chap = chemin_cache_chapitres(source_video)
    dst_chap = chemin_cache_chapitres(destination_video)
    if os.path.isfile(src_chap) and os.path.abspath(src_chap) != os.path.abspath(dst_chap):
        try:
            shutil.move(src_chap, dst_chap)
        except Exception as e:
            logger.debug(f"Unable to move chapters cache {src_chap}: {e}")


def supprimer_sidecar_chapitres(chemin_video):
    """Supprime le sidecar `.chapters.txt` une fois la vidéo archivée."""
    chap = chemin_cache_chapitres(chemin_video)
    if os.path.isfile(chap):
        try:
            os.remove(chap)
        except OSError:
            pass


def resoudre_destination_sans_collision(destination_finale):
    """
    Évite tout écrasement silencieux si un fichier de même nom existe déjà.
    Insère `-2`, `-3`, ... après l'horodatage (`YYYYMMDD_HHMM-2_ptf_nom.mp4`) afin de
    préserver intégralement le parsing `split('_', 3)` et l'extraction de la date.
    """
    if not os.path.exists(destination_finale):
        return destination_finale

    dossier = os.path.dirname(destination_finale)
    nom_fichier = os.path.basename(destination_finale)
    base, ext = os.path.splitext(nom_fichier)
    parties = base.split("_", 3)

    for idx in range(2, 1000):
        if len(parties) == 4 and len(parties[0]) == 8 and parties[0].isdigit():
            candidat_nom = f"{parties[0]}_{parties[1]}-{idx}_{parties[2]}_{parties[3]}{ext}"
        else:
            candidat_nom = f"{base}_{idx}{ext}"
        candidat = os.path.join(dossier, candidat_nom)
        if not os.path.exists(candidat):
            logger.warning(f"[Anti-collision] {nom_fichier} already exists -> renamed to {candidat_nom}")
            return candidat

    return os.path.join(dossier, f"{base}_{int(time.time())}{ext}")


def deplacer_vers_queue_atomique(source, destination_finale, eviter_collision=True):
    """Déplace vers un fichier temporaire unique puis renomme atomiquement en `.mp4`."""
    dest = resoudre_destination_sans_collision(destination_finale) if eviter_collision else destination_finale
    tmp_dest = f"{dest}.tmp.{os.getpid()}.{threading.get_ident()}"
    try:
        shutil.move(source, tmp_dest)
        os.replace(tmp_dest, dest)
    except Exception:
        if os.path.exists(tmp_dest):
            try:
                os.remove(tmp_dest)
            except OSError:
                pass
        raise
    deplacer_sidecar_chapitres(source, dest)
    return dest


def obtenir_info_live_chzzk(streamer):
    """Interroge l'API polling v2 CHZZK et retourne les métadonnées live (dont live_id) si OPEN, sinon None."""
    id_chaine = streamer["id_ou_url"]
    url = f"https://api.chzzk.naver.com/polling/v2/channels/{id_chaine}/live-status"
    try:
        r = requests.get(url, headers={"User-Agent": "Mozilla/5.0"}, timeout=HTTP_TIMEOUT)
        if r.status_code != 200:
            logger.debug(f"CHZZK live API HTTP {r.status_code} ({streamer['nom']})")
            return None
        resp = r.json()
        if not isinstance(resp, dict):
            return None
        content = resp.get("content") or {}
        if isinstance(content, dict) and content.get("status") == "OPEN":
            live_id = str(content.get("liveId") or content.get("chatChannelId") or "").strip()
            return {
                "live_id": live_id,
                "title": str(content.get("liveTitle") or ""),
            }
        return None
    except Exception as e:
        logger.debug(f"CHZZK live API error ({streamer['nom']}): {e}")
        return None


def verifier_live_chzzk(streamer):
    return obtenir_info_live_chzzk(streamer) is not None


def verifier_live_twitch_ytdlp(streamer):
    id_chaine = streamer["id_ou_url"]
    url = f"https://www.twitch.tv/{id_chaine}"
    cmd = ["yt-dlp", "--skip-download", "--no-warnings", "--print", "%(is_live)s", url]
    try:
        res = subprocess.run(cmd, capture_output=True, text=True, timeout=25)
        return res.returncode == 0 and res.stdout.strip() == "True"
    except Exception as e:
        logger.debug(f"Twitch yt-dlp live check error ({streamer['nom']}): {e}")
        return False


def verifier_lives_batch(streamers_a_verifier):
    """
    Vérifie quels streamers sont en live.
    - Twitch : 1 seul appel batch Twitch Helix (avec capture broadcast_id + started_at),
               ou repli yt-dlp si Helix n'est pas configuré / indisponible.
    - CHZZK  : API polling v2 par chaîne.
    Retourne { cle_unique: info_live_dict }.
    """
    lives_detectes = {}

    twitch_items = [(cle, s) for cle, s in streamers_a_verifier.items() if s["plateforme"] == "twitch"]
    chzzk_items = [(cle, s) for cle, s in streamers_a_verifier.items() if s["plateforme"] == "chzzk"]

    # 1. Batch Twitch Helix
    if twitch_items:
        logins = [s["id_ou_url"].strip().lower() for _, s in twitch_items]
        helix_lives = twitch_helix.verifier_lives_batch(logins)
        if helix_lives is not None:
            for cle, s in twitch_items:
                login_low = s["id_ou_url"].strip().lower()
                if login_low in helix_lives:
                    lives_detectes[cle] = helix_lives[login_low]
        else:
            # Repli yt-dlp si Helix non configuré ou en panne réseau
            for cle, s in twitch_items:
                if stop_event.is_set():
                    break
                if verifier_live_twitch_ytdlp(s):
                    lives_detectes[cle] = {}

    # 2. CHZZK
    for cle, s in chzzk_items:
        if stop_event.is_set():
            break
        info_chzzk = obtenir_info_live_chzzk(s)
        if info_chzzk is not None:
            lives_detectes[cle] = info_chzzk

    return lives_detectes


def lister_vods_twitch_ytdlp(streamer, limite=10):
    """Repli yt-dlp pour lister les VODs publiques Twitch si Helix est indisponible."""
    id_chaine = streamer["id_ou_url"]
    url = f"https://www.twitch.tv/{id_chaine}/videos?filter=archives&sort=time"
    cmd = [
        "yt-dlp", "--skip-download", "--no-warnings",
        "--playlist-end", str(limite),
        "--dump-json", url
    ]
    resultats = []
    try:
        res = subprocess.run(cmd, capture_output=True, text=True, timeout=60, encoding="utf-8", errors="replace")
        tz_loc = obtenir_tz_locale()
        for ligne in res.stdout.splitlines():
            if not ligne.strip():
                continue
            data = json.loads(ligne)
            if data.get("is_live"):
                continue
            raw_id = str(data.get("id", "")).lstrip("v")
            if not raw_id:
                continue
            ts = float(data.get("timestamp") or data.get("release_timestamp") or 0)
            if ts > 0:
                pref = datetime.fromtimestamp(ts, tz=tz_loc).strftime("%Y%m%d_%H%M")
            else:
                pref = obtenir_heure_prefixe("twitch")
            resultats.append({
                "id": f"twitch_{raw_id}",
                "alt_ids": [],
                "broadcast_id": "",
                "url": data.get("webpage_url") or f"https://www.twitch.tv/videos/{raw_id}",
                "duration": float(data.get("duration") or 0),
                "timestamp": ts,
                "ts_type": "start",
                "prefixe_date": pref,
                "source": "twitch_public",
                "title": str(data.get("title") or ""),
                "category": "",
            })
    except Exception as e:
        logger.error(f"Twitch yt-dlp VOD listing error ({streamer['nom']}): {e}")
    return resultats


def lister_vods_en_ligne(streamer, limite=10):
    """
    Returns a normalized list of recent public VODs (CHZZK or Twitch).
    For Twitch, uses Twitch Helix first (fast + includes stream_id), otherwise yt-dlp.
    """
    ptf = streamer["plateforme"]
    id_chaine = streamer["id_ou_url"]
    resultats = []

    if ptf == "chzzk":
        url = f"https://api.chzzk.naver.com/service/v1/channels/{id_chaine}/videos?sortType=LATEST&videoType=REPLAY&size={limite}"
        try:
            r = requests.get(url, headers={"User-Agent": "Mozilla/5.0"}, timeout=HTTP_TIMEOUT)
            if r.status_code != 200:
                logger.warning(f"CHZZK VODs API HTTP {r.status_code} ({streamer['nom']})")
                return []
            resp = r.json()
            content = (resp.get("content") or {}) if isinstance(resp, dict) else {}
            data_list = content.get("data") if isinstance(content, dict) else None
            if not data_list:
                return []
            for v in data_list:
                if not isinstance(v, dict):
                    continue
                vid = valider_identifiant_numerique(v.get("videoNo"))
                if not vid:
                    continue
                pub_str = v.get("publishDate", "")
                ts = parse_publish_date_kst(pub_str)
                try:
                    pref = pub_str.replace("-", "").replace(" ", "_").replace(":", "")[:13]
                    if len(pref) != 13:
                        pref = obtenir_heure_prefixe("chzzk")
                except Exception:
                    pref = obtenir_heure_prefixe("chzzk")
                vod_live_id = str(v.get("liveId") or v.get("liveNo") or "").strip()
                resultats.append({
                    "id": vid,
                    "alt_ids": [f"chzzk_live_{vod_live_id}"] if vod_live_id else [],
                    "broadcast_id": "",
                    "live_id": vod_live_id,
                    "url": f"https://chzzk.naver.com/video/{vid}",
                    "duration": float(v.get("duration", 0)),
                    "timestamp": ts,
                    "publishDate": pub_str,
                    "ts_type": "publish",
                    "prefixe_date": pref,
                    "source": "chzzk",
                    "title": str(v.get("videoTitle") or ""),
                    "category": str(v.get("videoCategoryValue") or v.get("videoCategory") or ""),
                })
        except Exception as e:
            logger.error(f"CHZZK VOD listing error ({streamer['nom']}): {e}")
        return resultats

    elif ptf == "twitch":
        tz_loc = obtenir_tz_locale()
        vods_helix = twitch_helix.lister_vods_publiques(id_chaine, limite=limite, tz_loc=tz_loc)
        if vods_helix is not None:
            return vods_helix
        return lister_vods_twitch_ytdlp(streamer, limite=limite)

    return resultats


def est_miss_twitch_expire(broadcast_id):
    """Évite de rescanner en boucle un stream caché déjà purgé des serveurs CloudFront."""
    if not broadcast_id:
        return False
    maintenant = time.time()
    with lock_state:
        info = twitch_recovery_misses.get(str(broadcast_id))
    if not info:
        return False
    echecs = int(info.get("echecs", 0))
    start_ts = float(info.get("start_timestamp", 0))
    # Si le stream a plus de 48h et a déjà échoué 2 fois -> considéré purgé/expiré
    if start_ts > 0 and (maintenant - start_ts) > (48 * 3600) and echecs >= 2:
        return True
    # Sinon, au bout de 4 échecs cumulés -> expiré
    if echecs >= 4:
        return True
    return False


def enregistrer_miss_twitch(broadcast_id, start_timestamp):
    if not broadcast_id:
        return
    bid = str(broadcast_id)
    with lock_state:
        prev = twitch_recovery_misses.get(bid, {"echecs": 0})
        twitch_recovery_misses[bid] = {
            "echecs": int(prev.get("echecs", 0)) + 1,
            "dernier_essai": time.time(),
            "start_timestamp": float(start_timestamp or prev.get("start_timestamp", 0)),
        }
    sauvegarder_etat()


def lister_vods_rattrapage_twitch(streamer, hist_set, limite=20, inclure_toutes=False):
    """
    Combine VODs publiques Twitch + streams cachés/non publiés (api.vodvod.top),
    en dédupliquant par broadcast_id et par fenêtre temporelle (±10 min).
    Si `inclure_toutes=True` (scan Web UI), conserve aussi les streams cachés déjà archivés
    pour afficher leur statut réel à l'utilisateur.
    """
    vods_publiques = lister_vods_en_ligne(streamer, limite=limite)
    toutes = list(vods_publiques)

    if not TWITCH_RECOVERY_ACTIVER_RATTRAPAGE_CACHE:
        return toutes

    tz_loc = obtenir_tz_locale()
    login = streamer["id_ou_url"].strip().lower()
    streams_caches = twitch_recovery.lister_streams_caches_multi_sources(
        login=login,
        max_age_jours=TWITCH_RECOVERY_MAX_AGE_JOURS,
        tz_loc=tz_loc,
    )

    bids_publics = {v.get("broadcast_id") for v in vods_publiques if v.get("broadcast_id")}
    ts_publics = [float(v.get("timestamp", 0)) for v in vods_publiques if float(v.get("timestamp", 0)) > 0]

    for sc in streams_caches:
        bid = sc.get("broadcast_id", "")
        sc_ts = float(sc.get("timestamp", 0))

        # Déduplication avec les VODs publiques déjà listées
        if bid and bid in bids_publics:
            continue
        if sc_ts > 0 and any(abs(sc_ts - pub_ts) <= 600 for pub_ts in ts_publics):
            continue
        if not inclure_toutes and vod_deja_dans_historique(sc, hist_set):
            continue
        if not inclure_toutes and est_miss_twitch_expire(bid):
            continue

        toutes.append(sc)

    toutes.sort(key=lambda x: float(x.get("timestamp", 0)), reverse=True)
    return toutes


def vod_correspond_a_session(vod, debut_ts, heure_fin, duree_locale, twitch_broadcast_id=""):
    """
    Détermine si une VOD officielle correspond à la session enregistrée,
    avec priorité absolue au broadcast_id Twitch si disponible.
    """
    if twitch_broadcast_id and vod.get("broadcast_id") and str(vod["broadcast_id"]) == str(twitch_broadcast_id):
        return True

    duree_vod = vod.get("duration", 0.0)
    if duree_locale > 0 and duree_vod < (duree_locale - 300):
        return False

    ts = vod.get("timestamp", 0.0)
    if ts <= 0:
        return True

    ts_type = vod.get("ts_type", "publish")
    if ts_type == "start":
        vod_start = ts
        vod_end = ts + duree_vod
        return (vod_start <= (heure_fin + 600)) and (vod_end >= (debut_ts - 600))
    else:
        fenetre_max = heure_fin + max(HEURES_ATTENTE * 3600, 3600) + 7200
        return (debut_ts - 600) <= ts <= fenetre_max


def telecharger_vod_isolee(plateforme, url_vod, dossier_cible, task_id=None, meta_dl=None, on_progress=None):
    """
    Télécharge une VOD publique dans un dossier vide dédié (CvDv2 pour CHZZK, yt-dlp pour Twitch)
    via exécution streamée avec timeouts, annulation propre et télémétrie temps réel.
    """
    os.makedirs(dossier_cible, exist_ok=True)
    cle_tache = task_id or f"dl_{plateforme}_{int(time.time())}"
    info_base = dict(meta_dl or {})
    info_base.setdefault("plateforme", plateforme)
    info_base.setdefault("outil", "CvDv2" if plateforme == "chzzk" else "yt-dlp")
    info_base["debut_ts"] = time.time()
    info_base.setdefault("pct", None)

    with lock_state:
        telechargements_actifs[cle_tache] = info_base

    prog_state = {"seen_stdout": False}

    def _dispatch_progress(prog, from_stdout=True):
        if not prog:
            return
        if from_stdout:
            prog_state["seen_stdout"] = True
        with lock_state:
            if cle_tache in telechargements_actifs:
                telechargements_actifs[cle_tache].update(prog)
        if on_progress is not None:
            try:
                on_progress(prog)
            except Exception as e:
                logger.debug(f"[DL] on_progress callback error ({cle_tache}): {e}")

    def _on_line_ytdlp(ligne):
        prog = parser_progression_ytdlp_detaillee(ligne)
        if prog:
            _dispatch_progress({"outil": "yt-dlp", **prog}, from_stdout=True)

    def _on_line_cvdv2(ligne):
        prog = parser_progression_cvdv2(ligne)
        if prog:
            _dispatch_progress({"outil": "CvDv2", **prog}, from_stdout=True)

    def _on_disk_fallback(prog):
        _dispatch_progress({"outil": info_base["outil"], **prog}, from_stdout=False)

    try:
        with MoniteurDisqueProgression(
            dossier_cible,
            _on_disk_fallback,
            has_structured_progress=lambda: prog_state["seen_stdout"],
            interval=1.5,
        ):
            if plateforme == "chzzk":
                script_cvdv2 = os.path.join(CVDV2_DIR, "scripts", "headless_download.py")
                cmd = [sys.executable, "-u", script_cvdv2, url_vod, "--output", dossier_cible]
                env_cvdv2 = os.environ.copy()
                env_cvdv2["PYTHONUNBUFFERED"] = "1"
                env_cvdv2["PYTHONUTF8"] = "1"
                env_cvdv2["PYTHONIOENCODING"] = "utf-8"
                res = executer_commande_streamee(
                    cmd,
                    env=env_cvdv2,
                    on_line=_on_line_cvdv2,
                    timeout_global=TIMEOUT_DL_GLOBAL,
                    timeout_inactivite=TIMEOUT_DL_INACTIVITE,
                    stop_event=stop_event,
                    registry=process_registry,
                    label=f"cvdv2-{cle_tache}",
                )
                if res.returncode != 0:
                    logger.warning(
                        f"CvDv2 exited with code {res.returncode} (stop={res.raison_arret}) "
                        f"for {url_vod} | Details: {res.sortie_extrait}"
                    )
                    return None
            else:
                sortie_tpl = os.path.join(dossier_cible, "%(id)s.%(ext)s")
                cmd = [
                    "yt-dlp", "--no-warnings", "--no-part", "--progress", "--newline",
                    "--concurrent-fragments", "5",
                    "--merge-output-format", "mp4",
                    "-o", sortie_tpl, "--", url_vod
                ]
                res = executer_commande_streamee(
                    cmd,
                    on_line=_on_line_ytdlp,
                    timeout_global=TIMEOUT_DL_GLOBAL,
                    timeout_inactivite=TIMEOUT_DL_INACTIVITE,
                    stop_event=stop_event,
                    registry=process_registry,
                    label=f"yt-dlp-vod-{cle_tache}",
                )
                if res.returncode != 0:
                    logger.warning(
                        f"yt-dlp VOD exited with code {res.returncode} (stop={res.raison_arret}) "
                        f"for {url_vod} | Details: {res.sortie_extrait}"
                    )
                    return None

        fichiers = [
            os.path.join(dossier_cible, f)
            for f in os.listdir(dossier_cible)
            if f.endswith((".mp4", ".mkv", ".ts")) and not f.endswith(".part")
        ]
        if not fichiers:
            return None
        return max(fichiers, key=os.path.getsize)
    finally:
        with lock_state:
            telechargements_actifs.pop(cle_tache, None)


# ==============================================================================
# 5. WORKER POST-LIVE ASYNCHRONE & THREAD DE RATTAPAGE CONTINU
# ==============================================================================

def choisir_segment_principal(segments):
    """Segment principal = le plus volumineux parmi ceux qui existent (repli : le dernier)."""
    existants = [p for p in segments if os.path.exists(p)]
    if existants:
        return max(existants, key=os.path.getsize)
    return segments[-1] if segments else None


def supprimer_segments_session(segments):
    """Supprime tous les segments locaux d'une session (erreurs loggées, jamais silencieuses)."""
    for chemin in segments:
        try:
            if os.path.exists(chemin):
                os.remove(chemin)
        except OSError as e:
            logger.warning(f"[Post-Live] Could not delete segment {chemin}: {e}")


def generer_liste_concat_ffmpeg(segments, chemin_liste):
    """Écrit un list.txt concat FFmpeg portable (chemins absolus en '/', apostrophes échappées)."""
    lignes = []
    for seg in segments:
        chemin = os.path.abspath(seg).replace("\\", "/").replace("'", "'\\''")
        lignes.append(f"file '{chemin}'")
    with open(chemin_liste, "w", encoding="utf-8", newline="\n") as f:
        f.write("\n".join(lignes) + "\n")


def fusionner_segments_ffmpeg(segments, destination_tmp, label="ffmpeg-concat", on_progress=None, total_duration_sec=None):
    """
    Fusion lossless (concat demuxer, -c copy) des segments vers `destination_tmp` (mp4).
    Retourne True si la fusion réussit. Ne supprime jamais les segments (laissé à l'appelant).
    """
    os.makedirs(DIR_TEMP_DOWNLOADS, exist_ok=True)
    chemin_liste = os.path.join(
        DIR_TEMP_DOWNLOADS, f"concat_{os.getpid()}_{threading.get_ident()}_{int(time.time() * 1000)}.txt"
    )
    prog_state = {"seen_stdout": False}

    def _on_line_ff(ligne):
        if on_progress is None:
            return
        prog = parser_progression_ffmpeg(ligne, total_duration_sec=total_duration_sec)
        if prog:
            prog_state["seen_stdout"] = True
            on_progress(prog)

    try:
        generer_liste_concat_ffmpeg(segments, chemin_liste)
        cmd = [
            "ffmpeg", "-y", "-hide_banner", "-loglevel", "warning", "-stats",
            "-f", "concat", "-safe", "0", "-i", chemin_liste,
            "-c", "copy", "-fflags", "+genpts", "-f", "mp4", destination_tmp,
        ]
        if on_progress is not None:
            with MoniteurDisqueProgression(
                destination_tmp,
                on_progress,
                has_structured_progress=lambda: prog_state["seen_stdout"],
                interval=1.5,
            ):
                res = executer_commande_streamee(
                    cmd,
                    on_line=_on_line_ff,
                    timeout_global=3600,
                    timeout_inactivite=180,
                    stop_event=stop_event,
                    registry=process_registry,
                    label=label,
                )
        else:
            res = executer_commande_streamee(
                cmd,
                timeout_global=3600,
                timeout_inactivite=180,
                stop_event=stop_event,
                registry=process_registry,
                label=label,
            )
        ok = res.returncode == 0 and os.path.exists(destination_tmp) and os.path.getsize(destination_tmp) > 1024
        if not ok:
            logger.error(
                f"[Post-Live] FFmpeg concat failed (code {res.returncode}, stop={res.raison_arret}; "
                f"codec/resolution change?) | Details: {res.sortie_extrait}"
            )
        return ok
    except Exception as e:
        logger.error(f"[Post-Live] FFmpeg concat error: {e}", exc_info=True)
        return False
    finally:
        try:
            if os.path.exists(chemin_liste):
                os.remove(chemin_liste)
        except OSError:
            pass


def worker_traitement_post_live(session):
    """
    Traite une session terminée après le délai d'attente sans bloquer la boucle live.
    Pour Twitch :
      1. Tente la VOD publique (Helix / yt-dlp)
      2. En cas d'échec (sub-only) ou d'absence de VOD publique (non publiée/supprimée),
         tente la récupération CloudFront native via broadcast_id + started_at (+ repli VodRecovery CLI)
      3. En dernier recours, remuxe le fichier secours local (.mkv)
    """
    session_id = session["session_id"]
    cle_unique = session["cle_unique"]
    nom = session["nom"]
    ptf = session["plateforme"]
    segments = liste_fichiers_session(session)
    fichier_local = choisir_segment_principal(segments) or session["fichier_local"]
    debut_ts = normaliser_timestamp_utc(
        session.get("start_ts") if session.get("start_ts") is not None else session.get("debut_timestamp")
    )
    heure_fin = normaliser_timestamp_utc(
        session.get("end_ts") if session.get("end_ts") is not None else session.get("heure_fin", time.time())
    )
    twitch_bid = str(session.get("twitch_broadcast_id", "") or "").strip()
    live_id = str(session.get("live_id") or session.get("stream_id") or twitch_bid or "").strip()
    twitch_started_ts = normaliser_timestamp_utc(session.get("twitch_started_timestamp", 0.0) or 0.0)

    streamers_map = charger_streamers()
    streamer_cfg = streamers_map.get(cle_unique, {
        "nom": nom, "plateforme": ptf, "id_ou_url": session["id_chaine"]
    })
    login_twitch = streamer_cfg["id_ou_url"].strip().lower()

    nom_fichier_queue = f"{session['prefixe_date']}_{ptf}_{sanitiser_segment_chemin(nom)}.mp4"
    fichier_queue_final = os.path.join(DIR_QUEUE, nom_fichier_queue)
    dossier_iso = os.path.join(DIR_TEMP_DOWNLOADS, f"postlive_{sanitiser_segment_chemin(session_id)}")
    traitement_termine = False
    verification_anticipee_reportee = False

    jid_pl = pipeline_tracker.find_by_session(session_id)
    if not jid_pl:
        jid_pl = pipeline_tracker.create_job(
            kind="live_clean_vod",
            streamer=nom,
            cle_unique=cle_unique,
            plateforme=ptf,
            title=str(session.get("titre_live") or session.get("prefixe_date") or ""),
            session_id=session_id,
            started_at=debut_ts or time.time(),
        )
        pipeline_tracker.complete_step(jid_pl, "recording", detail="Local recording", now=heure_fin or time.time())
        pipeline_tracker.start_step(jid_pl, "waiting_vod", detail=str(session.get("prefixe_date") or ""), now=heure_fin or time.time())

    def _emit_pl_progress(step_key, prog):
        norm = normaliser_progression_pipeline(prog)
        if norm:
            pipeline_tracker.update_progress(jid_pl, step_key, **norm)

    try:
        pipeline_tracker.complete_step(jid_pl, "waiting_vod")
        pipeline_tracker.start_step(jid_pl, "vod_check", detail=f"Checking {ptf.upper()} VODs")
        logger.info(f"[Post-Live] Checking official VOD for {cle_unique} (session {session_id})...")
        duree_locale = obtenir_duree_locale(fichier_local) if os.path.exists(fichier_local) else 0.0
        hist_set = set(lire_historique())
        vods = lister_vods_en_ligne(streamer_cfg, limite=5)

        vod_valide = None
        for v in vods:
            if vod_deja_dans_historique(v, hist_set):
                continue
            if vod_correspond_a_session(v, debut_ts, heure_fin, duree_locale, twitch_broadcast_id=twitch_bid):
                vod_valide = v
                break

        ids_a_archiver = []
        if vod_valide:
            ids_a_archiver.append(vod_valide["id"])
            ids_a_archiver.extend(vod_valide.get("alt_ids", []))
        if ptf == "twitch" and twitch_bid:
            ids_a_archiver.append(f"twitch_stream_{twitch_bid}")
        elif ptf == "chzzk" and live_id:
            chzzk_live_key = f"chzzk_live_{live_id}"
            if chzzk_live_key not in ids_a_archiver:
                ids_a_archiver.append(chzzk_live_key)

        remplacement_reussi = False
        dl_task_rec_key = f"postlive_rec_{session_id}"

        def _on_prog_pl_recovery(prog):
            with lock_state:
                ent = telechargements_actifs.setdefault(dl_task_rec_key, {
                    "type": "postlive",
                    "cle_unique": cle_unique,
                    "source": "CloudFront / VodRecovery",
                    "debut_ts": time.time(),
                })
                ent.update(prog)
            _emit_pl_progress("download", prog)

        # 1. Standard public VOD download
        if vod_valide:
            vod_start_utc, vod_end_utc = extraire_fenetre_vod_utc(
                vod_valide, session_start_ts=debut_ts, session_end_ts=heure_fin
            )
            vod_live_id = str(
                vod_valide.get("live_id") or vod_valide.get("stream_id") or vod_valide.get("broadcast_id") or live_id or ""
            ).strip()
            src_pub = "CHZZK" if ptf == "chzzk" else "Twitch public"
            pipeline_tracker.update_meta(
                jid_pl,
                vod_id=str(vod_valide["id"]),
                title=str(vod_valide.get("title") or session.get("prefixe_date") or ""),
            )
            pipeline_tracker.complete_step(jid_pl, "vod_check", detail=f"VOD {vod_valide['id']} ({src_pub})")
            pipeline_tracker.start_step(jid_pl, "download", detail=src_pub)
            logger.info(f"[Post-Live] Official VOD found ({vod_valide['id']}) for {cle_unique}. Downloading...")
            fichier_dl = telecharger_vod_isolee(
                ptf,
                vod_valide["url"],
                dossier_iso,
                task_id=f"postlive_{session_id}",
                meta_dl={"type": "postlive", "cle_unique": cle_unique, "vod_id": vod_valide["id"], "source": "public"},
                on_progress=lambda prog: _emit_pl_progress("download", prog),
            )
            if fichier_dl and os.path.getsize(fichier_dl) > 1024:
                dest_reelle = deplacer_vers_queue_atomique(fichier_dl, fichier_queue_final)
                ajouter_historique_multiple(ids_a_archiver)
                taille_dl_mo = round(os.path.getsize(dest_reelle) / (1024 * 1024), 1)
                pipeline_tracker.complete_step(jid_pl, "download", detail=f"{src_pub} · {taille_dl_mo:.1f} MB")
                pipeline_tracker.bind_filename(jid_pl, os.path.basename(dest_reelle))
                enregistrer_entree_vod_catalog(
                    os.path.basename(dest_reelle),
                    cle_unique=cle_unique,
                    streamer_nom=nom,
                    plateforme=ptf,
                    vod_ids=ids_a_archiver,
                    broadcast_id=twitch_bid or vod_valide.get("broadcast_id", ""),
                    live_id=vod_live_id,
                    stream_id=vod_live_id,
                    start_ts=vod_start_utc,
                    end_ts=vod_end_utc,
                    duration=float(vod_valide.get("duration") or max(0.0, vod_end_utc - vod_start_utc)),
                    titre_original=vod_valide.get("title", ""),
                    url_originale=vod_valide.get("url", ""),
                    prefixe_date=session.get("prefixe_date", ""),
                    type_capture="vod_propre",
                    source_dl=src_pub,
                    statut_upload="en_file",
                    taille_mo=taille_dl_mo,
                )
                supprimer_segments_session(segments)
                remplacement_reussi = True
                logger.info(f"[Post-Live] Clean VOD queued: {os.path.basename(dest_reelle)}")
                discord_notifier.notifier_vod_en_queue(
                    nom, ptf, os.path.basename(dest_reelle),
                    taille_mo=taille_dl_mo,
                    source="Official VOD (Post-Live)",
                )
            elif ptf == "twitch" and not stop_event.is_set():
                # yt-dlp failed on public Twitch VOD (often sub-only) -> fallback to CloudFront / VodRecovery
                logger.warning(
                    f"[Post-Live] yt-dlp failed on public Twitch VOD ({vod_valide['id']}, sub-only?). "
                    f"Attempting CloudFront / VodRecovery fallback..."
                )
                pipeline_tracker.start_step(jid_pl, "download", detail="CloudFront / VodRecovery", auto_close_previous=False)
                shutil.rmtree(dossier_iso, ignore_errors=True)
                bid_cible = twitch_bid or vod_valide.get("broadcast_id", "")
                ts_cible = twitch_started_ts or float(vod_valide.get("timestamp", 0.0))
                try:
                    fichier_rec, _ = twitch_recovery.recuperer_et_telecharger_vod(
                        login=login_twitch,
                        dossier_cible=dossier_iso,
                        broadcast_id=bid_cible,
                        start_timestamp=ts_cible,
                        url_fallback_cli=vod_valide["url"],
                        duree_min_attendue=max(0.0, duree_locale - 300),
                        stop_event=stop_event,
                        on_progress=_on_prog_pl_recovery,
                        registry=process_registry,
                    )
                finally:
                    with lock_state:
                        telechargements_actifs.pop(dl_task_rec_key, None)
                if fichier_rec and os.path.getsize(fichier_rec) > 1024:
                    dest_reelle = deplacer_vers_queue_atomique(fichier_rec, fichier_queue_final)
                    ajouter_historique_multiple(ids_a_archiver)
                    taille_rec_mo = round(os.path.getsize(dest_reelle) / (1024 * 1024), 1)
                    pipeline_tracker.complete_step(jid_pl, "download", detail=f"CloudFront / VodRecovery · {taille_rec_mo:.1f} MB")
                    pipeline_tracker.bind_filename(jid_pl, os.path.basename(dest_reelle))
                    enregistrer_entree_vod_catalog(
                        os.path.basename(dest_reelle),
                        cle_unique=cle_unique,
                        streamer_nom=nom,
                        plateforme=ptf,
                        vod_ids=ids_a_archiver,
                        broadcast_id=bid_cible,
                        live_id=bid_cible or vod_live_id,
                        stream_id=bid_cible or vod_live_id,
                        start_ts=vod_start_utc,
                        end_ts=vod_end_utc,
                        duration=float(vod_valide.get("duration") or max(0.0, vod_end_utc - vod_start_utc)),
                        titre_original=vod_valide.get("title", ""),
                        url_originale=vod_valide.get("url", ""),
                        prefixe_date=session.get("prefixe_date", ""),
                        type_capture="vod_recuperee",
                        source_dl="CloudFront / VodRecovery",
                        statut_upload="en_file",
                        taille_mo=taille_rec_mo,
                    )
                    supprimer_segments_session(segments)
                    remplacement_reussi = True
                    logger.info(f"[Post-Live] Twitch VOD recovered (CloudFront/VodRecovery): {os.path.basename(dest_reelle)}")
                    discord_notifier.notifier_vod_en_queue(
                        nom, ptf, os.path.basename(dest_reelle),
                        taille_mo=taille_rec_mo,
                        source="CloudFront / VodRecovery",
                    )

        # 2. No public VOD visible on Twitch -> direct CloudFront recovery via Helix broadcast_id
        if not remplacement_reussi and not stop_event.is_set() and ptf == "twitch" and not vod_valide and twitch_bid and twitch_started_ts > 0:
            logger.info(
                f"[Post-Live] No public VOD for {cle_unique}. "
                f"Attempting direct CloudFront recovery (broadcast_id={twitch_bid})..."
            )
            pipeline_tracker.complete_step(jid_pl, "vod_check", detail=f"Hidden VOD check ({twitch_bid})")
            pipeline_tracker.start_step(jid_pl, "download", detail="CloudFront (Helix)")
            shutil.rmtree(dossier_iso, ignore_errors=True)
            url_tt = f"https://twitchtracker.com/{login_twitch}/streams/{twitch_bid}"
            try:
                fichier_rec, _ = twitch_recovery.recuperer_et_telecharger_vod(
                    login=login_twitch,
                    dossier_cible=dossier_iso,
                    broadcast_id=twitch_bid,
                    start_timestamp=twitch_started_ts,
                    url_fallback_cli=url_tt,
                    duree_min_attendue=max(0.0, duree_locale - 300),
                    stop_event=stop_event,
                    on_progress=_on_prog_pl_recovery,
                    registry=process_registry,
                )
            finally:
                with lock_state:
                    telechargements_actifs.pop(dl_task_rec_key, None)
            if fichier_rec and os.path.getsize(fichier_rec) > 1024:
                dest_reelle = deplacer_vers_queue_atomique(fichier_rec, fichier_queue_final)
                ajouter_historique_multiple(ids_a_archiver)
                taille_rec_mo = round(os.path.getsize(dest_reelle) / (1024 * 1024), 1)
                pipeline_tracker.complete_step(jid_pl, "download", detail=f"CloudFront (Helix) · {taille_rec_mo:.1f} MB")
                pipeline_tracker.bind_filename(jid_pl, os.path.basename(dest_reelle))
                enregistrer_entree_vod_catalog(
                    os.path.basename(dest_reelle),
                    cle_unique=cle_unique,
                    streamer_nom=nom,
                    plateforme=ptf,
                    vod_ids=ids_a_archiver,
                    broadcast_id=twitch_bid,
                    live_id=twitch_bid,
                    stream_id=twitch_bid,
                    start_ts=twitch_started_ts or debut_ts,
                    end_ts=max(heure_fin, twitch_started_ts or debut_ts),
                    duration=max(0.0, heure_fin - (twitch_started_ts or debut_ts)),
                    titre_original=session.get("titre_live", ""),
                    url_originale=url_tt,
                    prefixe_date=session.get("prefixe_date", ""),
                    type_capture="vod_recuperee",
                    source_dl="CloudFront (Helix)",
                    statut_upload="en_file",
                    taille_mo=taille_rec_mo,
                )
                supprimer_segments_session(segments)
                remplacement_reussi = True
                logger.info(f"[Post-Live] Hidden Twitch VOD recovered and queued: {os.path.basename(dest_reelle)}")

        # 3. Duplicate safeguard + Final fallback: remux local recording (.ts / .mkv)
        if not remplacement_reussi and not stop_event.is_set():
            couverture = trouver_clean_vod_couvrant_recording(
                session,
                vods_en_ligne=vods,
                hist_set=hist_set,
            )
            if couverture:
                logger.info(
                    f"[Post-Live] Fallback recording upload cancelled for {cle_unique} (session {session_id}): "
                    f"duplicate already covered by Clean VOD {couverture['vod_id']} ({couverture['raison']}). "
                    f"Deleting redundant local file(s)."
                )
                pipeline_tracker.complete_step(
                    jid_pl,
                    "vod_check",
                    detail=f"Duplicate covered by VOD {couverture['vod_id']} ({couverture['raison']})",
                )
                pipeline_tracker.finish_job(
                    jid_pl,
                    status="cancelled",
                    outcome="duplicate_cancelled",
                    detail=f"Duplicate covered by VOD {couverture['vod_id']}",
                    skip_remaining=True,
                    skip_detail="Duplicate cancelled",
                )
                tous_fichiers = list(segments)
                if fichier_local and fichier_local not in tous_fichiers:
                    tous_fichiers.append(fichier_local)
                supprimer_segments_session(tous_fichiers)
                remplacement_reussi = True

        # Early manual check safeguard: if the normal waiting delay has not expired yet,
        # do NOT trigger the local recording fallback; keep the session in en_attente_vod.
        if (
            not remplacement_reussi
            and not stop_event.is_set()
            and bool(session.get("verifier_maintenant"))
            and (
                (time.time() - heure_fin) < (HEURES_ATTENTE * 3600)
                or suite_du_meme_live_en_attente(session)
            )
        ):
            verification_anticipee_reportee = True
            pipeline_tracker.complete_step(jid_pl, "vod_check", detail="Not available yet (early check)")
            pipeline_tracker.start_step(
                jid_pl,
                "waiting_vod",
                detail=f"Waiting for VOD · {session.get('prefixe_date', '')}",
                auto_close_previous=False,
            )
            logger.info(
                f"[Post-Live] Early manual check for {cle_unique} (session {session_id}): "
                f"official VOD not available yet and waiting delay ({HEURES_ATTENTE:g}h) has not expired "
                f"or a later part of the same live is still pending. "
                f"Keeping session in waiting room until its normal deadline (no fallback remux)."
            )

        if not remplacement_reussi and not verification_anticipee_reportee and not stop_event.is_set():
            logger.info(f"[Post-Live] VOD unavailable or download failed for {cle_unique}. Remuxing local backup...")
            pipeline_tracker.switch_to_fallback(
                jid_pl,
                vod_check_detail="VOD unavailable" if not vod_valide else "VOD download failed (fallback)",
            )
            remux_reussi = False
            segments_presents = [p for p in segments if os.path.exists(p)]
            if segments_presents or os.path.exists(fichier_local):
                dest_remux = resoudre_destination_sans_collision(fichier_queue_final)
                tmp_remux = f"{dest_remux}.tmp.{os.getpid()}.{threading.get_ident()}"
                fusion_reussie = False
                source_label = "Remuxed local backup (.ts)"
                duree_remux_totale = duree_locale if duree_locale and duree_locale > 0 else max(0.0, heure_fin - debut_ts)
                if len(segments_presents) > 1:
                    pipeline_tracker.start_step(jid_pl, "ffmpeg_remux", detail=f"Merging {len(segments_presents)} segments")
                    fusion_reussie = fusionner_segments_ffmpeg(
                        segments_presents,
                        tmp_remux,
                        label=f"ffmpeg-concat-{cle_unique}",
                        on_progress=lambda prog: _emit_pl_progress("ffmpeg_remux", prog),
                        total_duration_sec=duree_remux_totale if duree_remux_totale > 0 else None,
                    )
                    if fusion_reussie:
                        source_label = f"Merged local segments ({len(segments_presents)})"
                    else:
                        logger.error(
                            f"[Post-Live] Segment merge failed for {cle_unique}: falling back to main segment "
                            f"{fichier_local}. Other segments are KEPT on disk: "
                            f"{[p for p in segments_presents if p != fichier_local]}"
                        )
                        if os.path.exists(tmp_remux):
                            os.remove(tmp_remux)
                if fusion_reussie:
                    ok_remux = True
                else:
                    pipeline_tracker.start_step(jid_pl, "ffmpeg_remux", detail=f"Remuxing {os.path.basename(fichier_local)}")
                    cmd_remux = [
                        "ffmpeg", "-y", "-hide_banner", "-loglevel", "warning", "-stats",
                        "-i", fichier_local,
                        "-c", "copy", "-f", "mp4", tmp_remux
                    ]
                    remux_prog_state = {"seen_stdout": False}

                    def _on_line_remux(ligne):
                        prog = parser_progression_ffmpeg(
                            ligne,
                            total_duration_sec=duree_remux_totale if duree_remux_totale > 0 else None,
                        )
                        if prog:
                            remux_prog_state["seen_stdout"] = True
                            _emit_pl_progress("ffmpeg_remux", prog)

                    with MoniteurDisqueProgression(
                        tmp_remux,
                        lambda prog: _emit_pl_progress("ffmpeg_remux", prog),
                        has_structured_progress=lambda: remux_prog_state["seen_stdout"],
                        interval=1.5,
                    ):
                        res = executer_commande_streamee(
                            cmd_remux,
                            on_line=_on_line_remux,
                            timeout_global=3600,
                            timeout_inactivite=180,
                            stop_event=stop_event,
                            registry=process_registry,
                            label=f"ffmpeg-remux-{cle_unique}",
                        )
                    ok_remux = (
                        res.returncode == 0 and os.path.exists(tmp_remux) and os.path.getsize(tmp_remux) > 1024
                    )
                    if not ok_remux:
                        logger.error(
                            f"[Post-Live] FFmpeg remux failed for {fichier_local} "
                            f"(code {res.returncode}, stop={res.raison_arret}) | Details: {res.sortie_extrait}"
                        )
                if ok_remux:
                    os.replace(tmp_remux, dest_remux)
                    if fusion_reussie:
                        supprimer_segments_session(segments_presents)
                    elif os.path.exists(fichier_local):
                        os.remove(fichier_local)
                    remux_reussi = True
                    taille_rmx_mo = round(os.path.getsize(dest_remux) / (1024 * 1024), 1)
                    pipeline_tracker.complete_step(jid_pl, "ffmpeg_remux", detail=f"{source_label} · {taille_rmx_mo:.1f} MB")
                    pipeline_tracker.bind_filename(jid_pl, os.path.basename(dest_remux))
                    enregistrer_entree_vod_catalog(
                        os.path.basename(dest_remux),
                        cle_unique=cle_unique,
                        streamer_nom=nom,
                        plateforme=ptf,
                        vod_ids=ids_a_archiver,
                        broadcast_id=twitch_bid,
                        live_id=live_id,
                        stream_id=live_id,
                        start_ts=debut_ts,
                        end_ts=heure_fin,
                        duration=max(0.0, heure_fin - debut_ts),
                        titre_original=session.get("titre_live", ""),
                        url_originale=(vod_valide or {}).get("url", ""),
                        prefixe_date=session.get("prefixe_date", ""),
                        type_capture="recording",
                        source_dl=f"Recording ({session.get('outil') or 'streamlink'})",
                        statut_upload="en_file",
                        taille_mo=taille_rmx_mo,
                    )
                    logger.info(f"[Post-Live] Local backup remuxed successfully: {os.path.basename(dest_remux)}")
                    discord_notifier.notifier_vod_en_queue(
                        nom, ptf, os.path.basename(dest_remux),
                        taille_mo=taille_rmx_mo,
                        source=source_label,
                    )
                else:
                    if os.path.exists(tmp_remux):
                        os.remove(tmp_remux)
                    pipeline_tracker.fail_step(jid_pl, "ffmpeg_remux", detail="FFmpeg remux failed")
                    pipeline_tracker.finish_job(
                        jid_pl,
                        status="error",
                        outcome="error",
                        detail="FFmpeg remux failed",
                        skip_remaining=True,
                    )
            else:
                logger.error(f"[Post-Live] Local backup file not found: {fichier_local}")
                pipeline_tracker.fail_step(jid_pl, "ffmpeg_remux", detail="Local backup file not found")
                pipeline_tracker.finish_job(
                    jid_pl,
                    status="error",
                    outcome="error",
                    detail="Local backup file not found",
                    skip_remaining=True,
                )

            if remux_reussi and ids_a_archiver:
                ajouter_historique_multiple(ids_a_archiver)
            elif not remux_reussi and ids_a_archiver:
                logger.warning(
                    f"[Post-Live] Double failure (download + remux) for {cle_unique}: "
                    f"IDs {ids_a_archiver} not added to history to allow catch-up."
                )

        if not stop_event.is_set() and not verification_anticipee_reportee:
            traitement_termine = True

    except Exception as e:
        logger.error(f"[Post-Live] Unexpected error for {session_id}: {e}", exc_info=True)
    finally:
        shutil.rmtree(dossier_iso, ignore_errors=True)
        with lock_state:
            if verification_anticipee_reportee:
                for s in en_attente_vod:
                    if s["session_id"] == session_id:
                        s["verifier_maintenant"] = False
            elif traitement_termine or not os.path.exists(fichier_local):
                en_attente_vod[:] = [s for s in en_attente_vod if s["session_id"] != session_id]
            else:
                # Reschedule session in 15 min (max 3 attempts) instead of losing the local backup file
                nouvelle_liste = []
                for s in en_attente_vod:
                    if s["session_id"] == session_id:
                        echecs_pl = int(s.get("echecs_postlive", 0)) + 1
                        if echecs_pl < 3:
                            s = dict(s)
                            s["echecs_postlive"] = echecs_pl
                            s["heure_fin"] = time.time() - (HEURES_ATTENTE * 3600) + 900
                            logger.warning(
                                f"[Post-Live] Session {session_id} kept for retry "
                                f"in 15 min ({echecs_pl}/3)."
                            )
                            nouvelle_liste.append(s)
                        else:
                            logger.error(
                                f"[Post-Live] Session {session_id} abandoned after 3 unexpected errors "
                                f"(local file preserved: {fichier_local})."
                            )
                            pipeline_tracker.finish_job(
                                jid_pl,
                                status="error",
                                outcome="abandoned",
                                detail="Abandoned after 3 post-live errors",
                                skip_remaining=True,
                            )
                    else:
                        nouvelle_liste.append(s)
                en_attente_vod[:] = nouvelle_liste
            sessions_en_traitement.discard(session_id)
        sauvegarder_etat()


def _telecharger_et_enfiler_vod_rattrapage(cle_unique, streamer, vod, hist_set=None):
    """
    Télécharge une VOD unique (CHZZK, Twitch public, ou Twitch caché CloudFront/VodRecovery),
    la déplace atomiquement vers `upload_queue` et met à jour `historique_vods.json`.
    Retourne True en cas de succès.
    """
    pipeline_job_id = vod.get("_pipeline_job_id") if isinstance(vod, dict) else None
    if not espace_disque_suffisant(DISQUE_SEUIL_MIN_RATTRAPAGE, contexte=f"catch-up {cle_unique}"):
        if pipeline_job_id:
            pipeline_tracker.fail_step(pipeline_job_id, "queued", detail="Insufficient disk space")
            pipeline_tracker.finish_job(
                pipeline_job_id, status="error", outcome="error", detail="Insufficient disk space", skip_remaining=True
            )
            sauvegarder_etat()
        return False

    ptf = streamer["plateforme"]
    login = streamer["id_ou_url"].strip().lower()
    vid = str(vod["id"])
    source_vod = vod.get("source", ptf)
    bid = str(vod.get("broadcast_id") or "")

    jid_cu = pipeline_job_id
    if not jid_cu:
        jid_cu = pipeline_tracker.create_job(
            kind="catchup",
            streamer=streamer.get("nom", cle_unique),
            cle_unique=cle_unique,
            plateforme=ptf,
            title=str(vod.get("title") or vid),
            vod_id=vid,
            initial_step="queued",
            initial_detail=f"VOD {vid}",
        )
    pipeline_tracker.complete_step(jid_cu, "queued", detail=f"VOD {vid}")
    source_init_label = (
        str(vod.get("source_detail") or "vodvod.top")
        if source_vod == "twitch_hidden"
        else ("CHZZK" if ptf == "chzzk" else "Twitch public")
    )
    pipeline_tracker.start_step(jid_cu, "download", detail=source_init_label)

    logger.info(f"[Catch-up] Downloading VOD for {cle_unique} (ID: {vid}, source: {source_vod})")
    dossier_iso = os.path.join(
        DIR_TEMP_DOWNLOADS,
        f"rattrapage_{sanitiser_segment_chemin(cle_unique)}_{sanitiser_segment_chemin(vid)}"
    )
    cle_tache_dl = f"rattrapage_{cle_unique}_{vid}"

    def _on_prog_rattrapage(prog, _cle=cle_tache_dl, _cu=cle_unique, _vid=vid, _src=source_vod):
        with lock_state:
            entree = telechargements_actifs.setdefault(_cle, {
                "type": "rattrapage",
                "cle_unique": _cu,
                "vod_id": _vid,
                "source": _src,
                "debut_ts": time.time(),
            })
            entree.update(prog)
        norm = normaliser_progression_pipeline(prog)
        if norm:
            pipeline_tracker.update_progress(jid_cu, "download", **norm)

    try:
        fichier_dl = None
        type_cap_effectif = "vod_propre"
        source_dl_effective = "CHZZK" if ptf == "chzzk" else "Twitch public"

        if source_vod == "twitch_hidden":
            type_cap_effectif = "vod_recuperee"
            source_dl_effective = str(vod.get("source_detail") or "vodvod.top")
            fichier_dl, m3u8_trouvee = twitch_recovery.recuperer_et_telecharger_vod(
                login=login,
                dossier_cible=dossier_iso,
                broadcast_id=bid,
                start_timestamp=float(vod.get("timestamp", 0.0)),
                url_fallback_cli=vod.get("url"),
                stop_event=stop_event,
                on_progress=_on_prog_rattrapage,
                registry=process_registry,
            )
            if not fichier_dl and not m3u8_trouvee and not stop_event.is_set():
                enregistrer_miss_twitch(bid, vod.get("timestamp", 0.0))
                logger.info(
                    f"[Catch-up] Hidden stream not found on CloudFront (likely purged): "
                    f"{cle_unique} ({bid})"
                )
        else:
            fichier_dl = telecharger_vod_isolee(
                ptf,
                vod["url"],
                dossier_iso,
                task_id=cle_tache_dl,
                meta_dl={"type": "rattrapage", "cle_unique": cle_unique, "vod_id": vid, "source": source_vod},
                on_progress=_on_prog_rattrapage,
            )
            if not fichier_dl and ptf == "twitch" and not stop_event.is_set():
                logger.warning(
                    f"[Catch-up] yt-dlp failed on {vid} (sub-only?), falling back to CloudFront / VodRecovery..."
                )
                pipeline_tracker.start_step(jid_cu, "download", detail="CloudFront / VodRecovery", auto_close_previous=False)
                shutil.rmtree(dossier_iso, ignore_errors=True)
                type_cap_effectif = "vod_recuperee"
                source_dl_effective = "CloudFront / VodRecovery"
                fichier_dl, _ = twitch_recovery.recuperer_et_telecharger_vod(
                    login=login,
                    dossier_cible=dossier_iso,
                    broadcast_id=bid,
                    start_timestamp=float(vod.get("timestamp", 0.0)),
                    url_fallback_cli=vod.get("url"),
                    stop_event=stop_event,
                    on_progress=_on_prog_rattrapage,
                    registry=process_registry,
                )

        if fichier_dl and os.path.getsize(fichier_dl) > 1024:
            pref = sanitiser_segment_chemin(vod.get("prefixe_date") or obtenir_heure_prefixe(ptf))
            nom_final = f"{pref}_{ptf}_{sanitiser_segment_chemin(streamer['nom'])}.mp4"
            dest_queue = os.path.join(DIR_QUEUE, nom_final)
            dest_reelle = deplacer_vers_queue_atomique(fichier_dl, dest_queue)

            ids_ok = [vid] + list(vod.get("alt_ids", []))
            if bid:
                ids_ok.append(f"twitch_stream_{bid}")
            ajouter_historique_multiple(ids_ok)
            if hist_set is not None:
                hist_set.update(ids_ok)

            taille_q_mo = round(os.path.getsize(dest_reelle) / (1024 * 1024), 1)
            pipeline_tracker.complete_step(jid_cu, "download", detail=f"{source_dl_effective} · {taille_q_mo:.1f} MB")
            pipeline_tracker.bind_filename(jid_cu, os.path.basename(dest_reelle))
            vod_start_utc, vod_end_utc = extraire_fenetre_vod_utc(vod)
            vod_live_id = str(vod.get("live_id") or vod.get("stream_id") or bid or "").strip()
            enregistrer_entree_vod_catalog(
                os.path.basename(dest_reelle),
                cle_unique=cle_unique,
                streamer_nom=streamer["nom"],
                plateforme=ptf,
                vod_ids=ids_ok,
                broadcast_id=bid,
                live_id=vod_live_id,
                stream_id=vod_live_id,
                start_ts=vod_start_utc,
                end_ts=vod_end_utc,
                duration=float(vod.get("duration") or max(0.0, vod_end_utc - vod_start_utc)),
                titre_original=vod.get("title", ""),
                url_originale=vod.get("url", ""),
                prefixe_date=pref,
                type_capture=type_cap_effectif,
                source_dl=source_dl_effective,
                statut_upload="en_file",
                taille_mo=taille_q_mo,
            )

            if bid:
                with lock_state:
                    twitch_recovery_misses.pop(str(bid), None)
                sauvegarder_etat()

            logger.info(f"[Catch-up] VOD queued: {os.path.basename(dest_reelle)}")
            discord_notifier.notifier_vod_en_queue(
                streamer["nom"], ptf, os.path.basename(dest_reelle),
                taille_mo=taille_q_mo,
                source=f"Catch-up ({source_dl_effective})",
            )
            return True

        raison_echec = "Hidden VOD unavailable" if source_vod == "twitch_hidden" else f"Download failed ({vid})"
        if not stop_event.is_set():
            pipeline_tracker.fail_step(jid_cu, "download", detail=raison_echec)
            pipeline_tracker.finish_job(
                jid_cu,
                status="error",
                outcome="error",
                detail=raison_echec,
                skip_remaining=True,
            )
            sauvegarder_etat()
        if source_vod != "twitch_hidden":
            logger.error(f"[Catch-up] Download failed for {cle_unique} (ID: {vid})")
        return False
    finally:
        with lock_state:
            telechargements_actifs.pop(cle_tache_dl, None)
        shutil.rmtree(dossier_iso, ignore_errors=True)


def scanner_vods_streamers(cles_streamers=None, limite=15):
    """
    Liste les VODs disponibles pour 1, plusieurs ou tous les streamers (SANS rien télécharger)
    et annote chaque VOD avec son statut : 'disponible', 'archivee' ou 'ignoree' (Skip).
    """
    streamers_map = charger_streamers()
    if cles_streamers:
        cles = [c for c in cles_streamers if c in streamers_map]
    else:
        cles = list(streamers_map.keys())

    hist_set = set(lire_historique())
    ignorees_dict = lire_vods_ignorees()
    skip_set = obtenir_ids_ignores_set(ignorees_dict)
    catalog = lire_vod_catalog()
    with lock_state:
        recents = [dict(u) for u in derniers_uploads]
        fails_set = set(failed_retries.keys())
    queue_set = set(os.listdir(DIR_QUEUE)) if os.path.isdir(DIR_QUEUE) else set()
    par_id, par_cle_pref = _indexer_catalog_et_recents(catalog, recents)

    resultats = []
    erreurs = []
    for cle_unique in cles:
        streamer = streamers_map[cle_unique]
        ptf = streamer["plateforme"]
        try:
            if ptf == "twitch":
                vods = lister_vods_rattrapage_twitch(streamer, hist_set, limite=limite, inclure_toutes=True)
            else:
                vods = lister_vods_en_ligne(streamer, limite=limite)
        except Exception as e:
            erreurs.append(f"{cle_unique}: {e}")
            continue

        for v in vods:
            est_arch = vod_deja_dans_historique(v, hist_set)
            est_skip = vod_est_ignoree(v, skip_set)
            if est_skip:
                statut = "ignoree"
            elif est_arch:
                statut = "archivee"
            else:
                statut = "disponible"

            pref = str(v.get("prefixe_date") or "")
            date_lisible = pref
            if len(pref) >= 13 and "_" in pref:
                date_lisible = f"{pref[6:8]}/{pref[4:6]}/{pref[0:4]} {pref[9:11]}:{pref[11:13]}"

            # Correspondance avec le catalogue centralisé (lien YouTube, type capture, source réelle)
            vid_str = str(v["id"])
            bid_str = str(v.get("broadcast_id") or "")
            entree_cat = par_id.get(vid_str)
            if not entree_cat:
                for alt in (v.get("alt_ids") or []):
                    if str(alt) in par_id:
                        entree_cat = par_id[str(alt)]
                        break
            if not entree_cat and bid_str:
                entree_cat = par_id.get(bid_str) or par_id.get(f"twitch_stream_{bid_str}")
            if not entree_cat and pref:
                entree_cat = par_cle_pref.get((cle_unique.lower(), pref))

            statut_upload = ""
            video_id_yt = ""
            url_youtube = ""
            chapitres_nb = 0
            type_capture = ""
            source_detail = str(v.get("source_detail") or "")
            source_dl = ""

            if entree_cat:
                fn_cat = str(entree_cat.get("fichier") or "")
                video_id_yt = str(entree_cat.get("video_id") or "")
                url_youtube = str(entree_cat.get("url_youtube") or "")
                chapitres_nb = int(entree_cat.get("chapitres_nb") or 0)
                type_capture = str(entree_cat.get("type_capture") or "")
                source_dl = str(entree_cat.get("source_dl") or "")
                statut_upload = str(entree_cat.get("statut_upload") or "")
                if not url_youtube and fn_cat:
                    if fn_cat in queue_set:
                        statut_upload = "en_file"
                    elif fn_cat in fails_set:
                        statut_upload = "en_echec"

            if not source_detail:
                if v.get("source") == "twitch_hidden":
                    source_detail = "vodvod.top"
                elif ptf == "chzzk":
                    source_detail = "CHZZK"
                else:
                    source_detail = "Twitch public"

            resultats.append({
                "cle_unique": cle_unique,
                "streamer_nom": streamer.get("nom_youtube") or streamer.get("nom"),
                "nom_interne": streamer.get("nom"),
                "plateforme": ptf,
                "id": vid_str,
                "alt_ids": list(v.get("alt_ids", [])),
                "broadcast_id": bid_str,
                "source": str(v.get("source") or ptf),
                "source_detail": source_detail,
                "source_dl": source_dl or source_detail,
                "type_capture": type_capture,
                "title": str(v.get("title") or ""),
                "category": str(v.get("category") or ""),
                "url": str(v.get("url") or ""),
                "duration": float(v.get("duration") or 0.0),
                "timestamp": float(v.get("timestamp") or 0.0),
                "prefixe_date": pref,
                "date_lisible": date_lisible,
                "statut": statut,
                "statut_upload": statut_upload,
                "video_id": video_id_yt,
                "url_youtube": url_youtube,
                "chapitres_nb": chapitres_nb,
            })

    resultats.sort(key=lambda x: float(x.get("timestamp") or 0.0), reverse=True)
    return {"vods": resultats, "erreurs": erreurs, "nb_ignorees": len(ignorees_dict)}


def _worker_rattrapage_cible():
    global _rattrapage_cible_actif
    while not stop_event.is_set():
        with lock_rattrapage_cible:
            if not _file_rattrapage_cible:
                _rattrapage_cible_actif = None
                return
            item = _file_rattrapage_cible.pop(0)
            _rattrapage_cible_actif = {
                "cle_unique": item["cle_unique"],
                "vod_id": item["vod"]["id"],
                "title": item["vod"].get("title", ""),
                "debut_ts": time.time(),
            }

        cle_unique = item["cle_unique"]
        vod = item["vod"]
        jid_item = item.get("pipeline_job_id")
        streamers_map = charger_streamers()
        streamer = streamers_map.get(cle_unique)
        if not streamer:
            if jid_item:
                pipeline_tracker.finish_job(jid_item, status="cancelled", outcome="cancelled", detail="Unknown streamer", skip_remaining=True)
            continue

        skip_set = obtenir_ids_ignores_set()
        if vod_est_ignoree(vod, skip_set):
            logger.info(f"[Targeted catch-up] VOD skipped (Skip active), download bypassed: {vod['id']}")
            if jid_item:
                pipeline_tracker.finish_job(jid_item, status="cancelled", outcome="skipped", detail="Skipped", skip_remaining=True)
            continue

        with lock_rattrapage:
            statut_rattrapage[cle_unique] = True
        try:
            if jid_item and isinstance(vod, dict):
                vod = {**vod, "_pipeline_job_id": jid_item}
            _telecharger_et_enfiler_vod_rattrapage(cle_unique, streamer, vod)
        except Exception as e:
            logger.error(f"[Targeted catch-up] Error on {cle_unique} ({vod['id']}): {e}", exc_info=True)
        finally:
            with lock_rattrapage:
                statut_rattrapage[cle_unique] = False

    with lock_rattrapage_cible:
        _rattrapage_cible_actif = None


def lancer_rattrapage_cible(demandes):
    """
    Queues a specific VOD selection (from the VOD Manager tab) for sequential download.
    Automatically skips VODs marked Skip or already archived.
    """
    global _thread_rattrapage_cible
    if not isinstance(demandes, list) or not demandes:
        raise ValueError("No VOD selected.")

    streamers_map = charger_streamers()
    hist_set = set(lire_historique())
    skip_set = obtenir_ids_ignores_set()

    ajoutees = 0
    ignorees = 0
    with lock_rattrapage_cible:
        deja_en_file = {(x["cle_unique"], str(x["vod"]["id"])) for x in _file_rattrapage_cible}
        if _rattrapage_cible_actif:
            deja_en_file.add((_rattrapage_cible_actif["cle_unique"], str(_rattrapage_cible_actif["vod_id"])))

        for d in demandes:
            if not isinstance(d, dict):
                ignorees += 1
                continue
            cle = str(d.get("cle_unique") or "").strip()
            vid = str(d.get("id") or d.get("vod_id") or "").strip()
            if not cle or cle not in streamers_map or not vid:
                ignorees += 1
                continue
            if d.get("url") and not valider_url_http(d["url"]):
                logger.warning(f"[Targeted catch-up] VOD {vid} refused: invalid URL.")
                ignorees += 1
                continue
            vod = {
                "id": vid,
                "alt_ids": list(d.get("alt_ids") or []),
                "broadcast_id": str(d.get("broadcast_id") or ""),
                "url": str(d.get("url") or ""),
                "source": str(d.get("source") or streamers_map[cle]["plateforme"]),
                "source_detail": str(d.get("source_detail") or ""),
                "timestamp": float(d.get("timestamp") or 0.0),
                "prefixe_date": str(d.get("prefixe_date") or ""),
                "title": str(d.get("title") or ""),
            }
            if vod_est_ignoree(vod, skip_set) or vod_deja_dans_historique(vod, hist_set) or (cle, vid) in deja_en_file:
                ignorees += 1
                continue
            s_cfg = streamers_map[cle]
            jid_cu = pipeline_tracker.create_job(
                kind="catchup",
                streamer=s_cfg.get("nom", cle),
                cle_unique=cle,
                plateforme=s_cfg.get("plateforme", ""),
                title=vod["title"] or vid,
                vod_id=vid,
                initial_step="queued",
                initial_detail=f"VOD {vid}",
            )
            _file_rattrapage_cible.append({"cle_unique": cle, "vod": vod, "pipeline_job_id": jid_cu})
            deja_en_file.add((cle, vid))
            ajoutees += 1

        if ajoutees > 0 and (_thread_rattrapage_cible is None or not _thread_rattrapage_cible.is_alive()):
            _thread_rattrapage_cible = threading.Thread(
                target=_worker_rattrapage_cible,
                name="RattrapageCible",
                daemon=True,
            )
            _thread_rattrapage_cible.start()

    logger.info(f"[Targeted catch-up] {ajoutees} VOD(s) queued ({ignorees} skipped/already archived).")
    return {"ajoutees": ajoutees, "ignorees": ignorees}


def thread_rattrapage_continu():
    """
    Periodically checks missing VODs (CHZZK + public & hidden Twitch)
    with red-light lock and permanent respect of `vods_ignorees.json` (Skip).
    """
    logger.info(f"[Catch-up] Service started (startup cycle, then every {HEURES_INTERVALLE_RATTRAPAGE}h).")
    while not stop_event.is_set():
        if mode_drain_actif:
            rattrapage_wake_event.clear()
            rattrapage_wake_event.wait(timeout=30.0)
            continue
        streamers_map = charger_streamers()
        hist_set = set(lire_historique())
        skip_set = obtenir_ids_ignores_set()

        for cle_unique, streamer in streamers_map.items():
            if stop_event.is_set():
                break

            with lock_state:
                est_occupe = (
                    cle_unique in enregistrements_en_cours
                    or cle_unique in enregistrements_en_demarrage
                    or any(s["cle_unique"] == cle_unique for s in en_attente_vod)
                )

            if est_occupe:
                logger.info(f"[Catch-up] {cle_unique} active or waiting post-live, deferred to next cycle.")
                continue

            with lock_rattrapage:
                statut_rattrapage[cle_unique] = True

            try:
                ptf = streamer["plateforme"]
                if ptf == "twitch":
                    vods = lister_vods_rattrapage_twitch(streamer, hist_set, limite=20)
                else:
                    vods = lister_vods_en_ligne(streamer, limite=20)

                manquantes = [
                    v for v in vods
                    if not vod_deja_dans_historique(v, hist_set) and not vod_est_ignoree(v, skip_set)
                ]
                # Chronological order: oldest to newest
                manquantes_chrono = list(reversed(manquantes))

                nb_telecharges = 0
                nb_tentatives = 0
                max_tentatives_cycle = max(MAX_RATTRAPAGE * 3, 6)

                for vod in manquantes_chrono:
                    if stop_event.is_set() or nb_telecharges >= MAX_RATTRAPAGE or nb_tentatives >= max_tentatives_cycle:
                        break
                    if not espace_disque_suffisant(DISQUE_SEUIL_MIN_RATTRAPAGE, contexte=f"catch-up {cle_unique}"):
                        break
                    if vod_est_ignoree(vod, obtenir_ids_ignores_set()):
                        continue
                    deja_couverte_par = recordings_couvrant_vod(cle_unique, vod)
                    if deja_couverte_par:
                        logger.info(
                            f"[Catch-up] VOD {vod.get('id')} skipped for {cle_unique}: live already covered by "
                            f"{', '.join(deja_couverte_par)}."
                        )
                        continue

                    nb_tentatives += 1
                    if _telecharger_et_enfiler_vod_rattrapage(cle_unique, streamer, vod, hist_set=hist_set):
                        nb_telecharges += 1

            except Exception as e:
                logger.error(f"[Catch-up] Error on {cle_unique}: {e}", exc_info=True)
            finally:
                with lock_rattrapage:
                    statut_rattrapage[cle_unique] = False

        if stop_event.is_set():
            break
        logger.info(f"[Catch-up] Cycle finished. Next check in {HEURES_INTERVALLE_RATTRAPAGE}h.")
        fin_attente = time.monotonic() + (HEURES_INTERVALLE_RATTRAPAGE * 3600)
        rattrapage_wake_event.clear()
        while not stop_event.is_set() and not rattrapage_wake_event.is_set():
            restant = fin_attente - time.monotonic()
            if restant <= 0:
                break
            rattrapage_wake_event.wait(timeout=min(2.0, restant))
        rattrapage_wake_event.clear()


# ==============================================================================
# 6. UPLOAD YOUTUBE GO (PLAYLISTS & METAJSON), MINIATURES, RETRY & RÉTENTION
# ==============================================================================

def purger_anciens_lives(cle_unique, auto_upload_actif):
    """Conserve uniquement les N derniers lives si auto_upload est activé."""
    if not auto_upload_actif:
        return

    dossier_final = os.path.join(DIR_FINAL, cle_unique)
    if not os.path.isdir(dossier_final):
        return

    fichiers = sorted([
        f for f in os.listdir(dossier_final)
        if f.endswith(".mp4")
    ])

    if len(fichiers) > NB_LIVES_A_CONSERVER:
        a_supprimer = fichiers[:-NB_LIVES_A_CONSERVER] if NB_LIVES_A_CONSERVER > 0 else fichiers
        for ancien in a_supprimer:
            chemin_ancien = os.path.join(dossier_final, ancien)
            try:
                os.remove(chemin_ancien)
                logger.info(f"[Retention] Old live purged (limit {NB_LIVES_A_CONSERVER}): {ancien}")
            except Exception as e:
                logger.warning(f"[Retention] Unable to delete {chemin_ancien}: {e}")

    # Optional global size cap in GB across all final_vods/ (useful on small USFF SSD)
    if FINAL_VODS_MAX_GO > 0 and os.path.isdir(DIR_FINAL):
        tous_mp4 = []
        total_octets = 0
        for racine, _dirs, noms in os.walk(DIR_FINAL):
            for nom_f in noms:
                if not nom_f.endswith(".mp4"):
                    continue
                chemin_f = os.path.join(racine, nom_f)
                try:
                    st = os.stat(chemin_f)
                    tous_mp4.append((st.st_mtime, st.st_size, chemin_f))
                    total_octets += st.st_size
                except OSError:
                    continue
        limite_octets = int(FINAL_VODS_MAX_GO * (1024 ** 3))
        tous_mp4.sort(key=lambda x: x[0])  # oldest first
        while total_octets > limite_octets and len(tous_mp4) > 1:
            _, taille_f, chemin_f = tous_mp4.pop(0)
            try:
                os.remove(chemin_f)
                total_octets -= taille_f
                logger.info(
                    f"[Global retention] Purged (cap {FINAL_VODS_MAX_GO:.0f} GB): {os.path.basename(chemin_f)}"
                )
            except OSError as e:
                logger.warning(f"[Global retention] Unable to delete {chemin_f}: {e}")


def est_erreur_quota_youtube(sortie_texte):
    """Détecte les erreurs de quota / limite journalière dans la sortie youtubeuploader."""
    return detecter_type_erreur_quota_youtube(sortie_texte) is not None


def doit_generer_chapitres(streamer_cfg):
    """Détermine si les chapitres auto doivent être générés pour ce streamer."""
    if not AUTO_CHAPTERS_ACTIVER or not CHAPITRES_DISPONIBLES:
        return False
    priv = str(streamer_cfg.get("visibilite_youtube", "unlisted")).lower()
    if AUTO_CHAPTERS_UNIQUEMENT_PUBLIC and priv != "public":
        return False
    if "auto_chapters" in streamer_cfg:
        return bool(streamer_cfg["auto_chapters"])
    return priv == "public"


def generer_chapitres_pour_upload(streamer_cfg, chemin_video, titre, on_progress=None, arret_event=None):
    """
    Génère le bloc de chapitres Overwatch 2 avant l'upload YouTube (avec cache sidecar
    `.chapters.txt` pour ne pas recalculer l'OCR lors d'un retry d'upload).
    Ne bloque JAMAIS l'upload en cas d'erreur : retourne "" en cas de souci.
    """
    if not doit_generer_chapitres(streamer_cfg):
        return ""
    ev_stop = arret_event if arret_event is not None else arret_upload_event
    if ev_stop.is_set():
        return ""

    # 1. Réutilisation immédiate du cache sidecar si déjà calculé avant un retry
    chemin_cache = chemin_cache_chapitres(chemin_video)
    if os.path.isfile(chemin_cache):
        try:
            with open(chemin_cache, "r", encoding="utf-8") as f:
                bloc_cache = f.read().strip()
            nb_lignes_cache = len([l for l in bloc_cache.splitlines() if l.strip()])
            if nb_lignes_cache >= AUTO_CHAPTERS_MIN_LIGNES:
                logger.info(
                    f"[Chapters] Local cache reused ({nb_lignes_cache} chapters, 0s OCR) for: {titre}"
                )
                return bloc_cache
        except Exception as e:
            logger.debug(f"[Chapters] Ignoring cache read {chemin_cache}: {e}")

    if not os.path.isfile(FICHIER_MAPS_OW2):
        logger.warning(f"[Chapters] Map dictionary not found ({FICHIER_MAPS_OW2}), skipping generation.")
        return ""

    lang_defaut, fmt_defaut = deviner_config_chapitres_depuis_titre(
        streamer_cfg.get("nom", "") or titre,
        FICHIER_STREAMERS,
    )
    lang_ocr = str(streamer_cfg.get("lang_ocr_chapitres") or lang_defaut)
    fmt_affichage = str(streamer_cfg.get("format_chapitres") or fmt_defaut)

    try:
        logger.info(f"[Chapters] Running automatic map analysis for: {titre} (OCR={lang_ocr}, format={fmt_affichage})")
        with _lock_ocr:
            if lang_ocr not in _cache_moteurs_ocr:
                _cache_moteurs_ocr[lang_ocr] = MoteurOCR(lang=lang_ocr)
            moteur = _cache_moteurs_ocr[lang_ocr]

            date_vod = extraire_date_vod(titre=titre, nom_fichier=os.path.basename(chemin_video))
            resultat = detecter_chapitres_video(
                chemin_video,
                lang=lang_ocr,
                format_affichage=fmt_affichage,
                chemin_maps=FICHIER_MAPS_OW2,
                moteur_ocr=moteur,
                afficher_progression=False,
                profil_roi=AUTO_CHAPTERS_PROFIL_LIVE,
                stop_event=ev_stop,
                on_progress=on_progress,
                date_vod=date_vod,
            )
        if ev_stop.is_set():
            return ""
        lignes = resultat.get("lignes", [])
        bloc = resultat.get("bloc_texte", "")
        stats = resultat.get("stats", {})
        temps_total = stats.get("temps_total_sec", stats.get("temps_analyse_sec", "?"))
        appels_ocr_total = stats.get("appels_ocr_total", stats.get("appels_ocr", "?"))
        profil_utilise = stats.get("profil_utilise", "?")

        if len(lignes) >= AUTO_CHAPTERS_MIN_LIGNES and bloc:
            try:
                ecrire_texte_atomique(chemin_cache, bloc + "\n")
            except Exception as e_cache:
                logger.debug(f"[Chapters] Unable to write cache {chemin_cache}: {e_cache}")
            logger.info(
                f"[Chapters] {len(lignes)} chapter(s) generated in {temps_total}s "
                f"(profile={profil_utilise}, OCR={appels_ocr_total}) for: {titre}"
            )
            discord_notifier.notifier_ocr_termine(
                titre=titre,
                nb_chapitres=len(lignes),
                duree_sec=temps_total if isinstance(temps_total, (int, float)) else 0.0,
                profil=profil_utilise,
                appels_ocr=appels_ocr_total,
            )
            return bloc

        logger.info(
            f"[Chapters] Too few chapters detected ({len(lignes)} < {AUTO_CHAPTERS_MIN_LIGNES}) "
            f"in {temps_total}s (OCR={appels_ocr_total}) for: {titre}. Uploading without chapters."
        )
        return ""
    except Exception as e:
        logger.error(f"[Chapters] Error generating chapters for {titre} (continuing upload without chapters): {e}")
        return ""


def lancer_upload_go(streamer_cfg, chemin_video, nom_fichier_seul):
    """
    Extrait une miniature, génère les chapitres (avec cache + progression live),
    et uploade sur YouTube via youtubeuploader (Go) en lecture streamée temps réel.
    Retourne (succes: bool, type_quota: str | None, message_erreur: str).

    Dès que YouTube a attribué un ID, l'envoi est acquis : une erreur ultérieure (miniature, playlist,
    pause, arrêt) retourne quand même succes=True pour que le fichier ne soit jamais renvoyé.
    """
    global upload_actif
    nom_youtube = streamer_cfg.get("nom_youtube", streamer_cfg["nom"])
    desc = streamer_cfg.get("description_defaut") or ""
    priv = streamer_cfg.get("visibilite_youtube", "unlisted")
    playlist_ids = [
        pid.strip() for pid in streamer_cfg.get("playlist_ids", [])
        if isinstance(pid, str) and pid.strip()
    ]
    ptf_label = "CHZZK" if streamer_cfg["plateforme"] == "chzzk" else "Twitch"
    cle_unique = f"{streamer_cfg['nom']}_{streamer_cfg['plateforme']}"

    date_yt = formater_date_affichage(nom_fichier_seul)
    titre = f"{nom_youtube} - {date_yt} - VOD from {ptf_label}"
    taille_totale_mo = round(os.path.getsize(chemin_video) / (1024 * 1024), 1) if os.path.exists(chemin_video) else 0.0

    id_existant = obtenir_upload_confirme(nom_fichier_seul, chemin_video)
    if id_existant:
        logger.warning(
            f"[Upload] SKIPPED, already on YouTube: {nom_fichier_seul} -> https://youtu.be/{id_existant} "
            f"(remove its entry from the upload history to force a new upload)."
        )
        jid_existant = pipeline_tracker.find_by_filename(nom_fichier_seul)
        if jid_existant:
            pipeline_tracker.update_meta(
                jid_existant, video_id=id_existant, url_youtube=f"https://youtu.be/{id_existant}"
            )
            pipeline_tracker.complete_step(jid_existant, "youtube_upload", detail=f"{id_existant} · already uploaded")
            pipeline_tracker.finish_job(jid_existant, status="done", outcome="done", detail=id_existant)
        return True, None, ""

    octets_video = os.path.getsize(chemin_video) if os.path.exists(chemin_video) else 0
    id_confirme = ""

    chemin_base = chemin_video.rsplit(".", 1)[0]
    chemin_miniature = chemin_base + ".jpg"
    chemin_meta_json = chemin_base + ".meta.json"

    with lock_state:
        upload_actif = {
            "fichier": nom_fichier_seul,
            "titre": titre,
            "cle_unique": cle_unique,
            "phase": "miniature",
            "debut_ts": time.time(),
            "taille_totale_mo": taille_totale_mo,
            "ocr_pct": 0.0,
            "ocr_profil": "",
            "ocr_maps": 0,
            "ocr_appels": 0,
            "upload_pct": 0.0,
            "upload_mbps": 0.0,
            "upload_envoyes_mo": 0.0,
            "upload_eta": "",
            "upload_elapsed": "",
        }

    jid_up = pipeline_tracker.find_by_filename(nom_fichier_seul)
    if not jid_up:
        jid_up = pipeline_tracker.create_job(
            kind="catchup",
            streamer=streamer_cfg["nom"],
            cle_unique=cle_unique,
            plateforme=streamer_cfg["plateforme"],
            title=titre,
            filename=nom_fichier_seul,
        )
        pipeline_tracker.complete_step(jid_up, "queued", detail="Upload queue")
        pipeline_tracker.complete_step(jid_up, "download", detail=f"{taille_totale_mo:.1f} MB")
    else:
        pipeline_tracker.update_meta(jid_up, title=titre, filename=nom_fichier_seul)

    try:
        if arret_upload_event.is_set():
            return False, None, ("paused" if pause_uploads_event.is_set() and not stop_event.is_set() else "interrupted")

        logger.info(f"[Upload] Extracting thumbnail for: {titre}")
        for timecode in ("00:10:00", "00:00:05"):
            if arret_upload_event.is_set():
                return False, None, ("paused" if pause_uploads_event.is_set() and not stop_event.is_set() else "interrupted")
            cmd_thumb = [
                "ffmpeg", "-y", "-ss", timecode, "-i", chemin_video,
                "-vframes", "1", "-q:v", "2", chemin_miniature
            ]
            try:
                subprocess.run(cmd_thumb, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=60)
            except subprocess.TimeoutExpired:
                logger.warning(f"[Upload] Thumbnail extraction timed out ({timecode}) for: {titre}")
            if os.path.exists(chemin_miniature) and os.path.getsize(chemin_miniature) > 0:
                break

        with lock_state:
            if upload_actif is not None:
                upload_actif["phase"] = "ocr"

        ocr_actif_pour_streamer = doit_generer_chapitres(streamer_cfg)
        if ocr_actif_pour_streamer:
            pipeline_tracker.start_step(
                jid_up,
                "ocr_chapters",
                detail=f"OCR ({streamer_cfg.get('lang_ocr_chapitres', 'ko')})",
            )
        else:
            pipeline_tracker.skip_step(jid_up, "ocr_chapters", detail="Disabled")

        def _on_ocr_progress(info_ocr):
            with lock_state:
                if upload_actif is not None:
                    upload_actif["ocr_pct"] = info_ocr.get("pct", 0.0)
                    upload_actif["ocr_profil"] = info_ocr.get("profil", "")
                    upload_actif["ocr_maps"] = info_ocr.get("maps", 0)
                    upload_actif["ocr_appels"] = info_ocr.get("appels_ocr", upload_actif.get("ocr_appels", 0))
            if ocr_actif_pour_streamer:
                profil_ocr = info_ocr.get("profil", "")
                maps_n = int(info_ocr.get("maps", 0) or 0)
                det = f"{profil_ocr} · {maps_n} map(s)" if profil_ocr else f"{maps_n} map(s)"
                pipeline_tracker.update_progress(
                    jid_up,
                    "ocr_chapters",
                    percent=info_ocr.get("pct", 0.0),
                    speed="",
                    indeterminate=False,
                    detail=det,
                )

        bloc_chapitres = generer_chapitres_pour_upload(
            streamer_cfg, chemin_video, titre, on_progress=_on_ocr_progress, arret_event=arret_upload_event
        )
        nb_chapitres = len([l for l in bloc_chapitres.splitlines() if l.strip()]) if bloc_chapitres else 0
        if bloc_chapitres and mettre_a_jour_description_chapitres is not None:
            desc_finale, _ = mettre_a_jour_description_chapitres(desc, bloc_chapitres)
        else:
            desc_finale = desc

        if arret_upload_event.is_set():
            raison_stop = "paused" if (pause_uploads_event.is_set() and not stop_event.is_set()) else "interrupted"
            if ocr_actif_pour_streamer:
                pipeline_tracker.update_progress(
                    jid_up,
                    "ocr_chapters",
                    percent=None,
                    indeterminate=True,
                    detail="Paused manually" if raison_stop == "paused" else "Interrupted",
                )
            logger.info(f"[Upload] Upload paused before YouTube transfer: {titre}")
            return False, None, raison_stop

        if ocr_actif_pour_streamer:
            pipeline_tracker.complete_step(
                jid_up,
                "ocr_chapters",
                detail=f"{nb_chapitres} chapter(s)" if nb_chapitres > 0 else "No chapters detected",
            )

        meta_payload = {
            "title": titre,
            "description": desc_finale,
            "privacyStatus": priv,
            "categoryId": "20"
        }
        if playlist_ids:
            meta_payload["playlistIds"] = playlist_ids
            logger.info(f"[Upload] Target playlists for {titre}: {', '.join(playlist_ids)}")

        a_miniature = os.path.exists(chemin_miniature) and os.path.getsize(chemin_miniature) > 0

        with open(chemin_meta_json, "w", encoding="utf-8") as f:
            json.dump(meta_payload, f, indent=2, ensure_ascii=False)

        cmd = [
            YOUTUBEUPLOADER_BIN,
            "-filename", chemin_video,
            "-metaJSON", chemin_meta_json,
            "-secrets", FICHIER_CLIENT_SECRETS,
            "-cache", FICHIER_YT_UPLOADER_TOKEN,
        ]
        # Force -description "" si vide, sinon youtubeuploader applique son texte par défaut ("uploaded by youtubeuploader")
        if not desc_finale:
            cmd.extend(["-description", ""])
        if a_miniature:
            cmd.extend(["-thumbnail", chemin_miniature])

        with lock_state:
            if upload_actif is not None:
                upload_actif["phase"] = "upload"
        pipeline_tracker.start_step(jid_up, "youtube_upload", detail=f"{taille_totale_mo:.1f} MB · {priv}")

        dernier_log_prog = {"ts": time.monotonic(), "palier": 0}

        def _on_line_upload(ligne):
            nonlocal id_confirme
            if not id_confirme:
                id_confirme = extraire_video_id_youtubeuploader(ligne)
                if id_confirme:
                    # Mémorisé immédiatement : survit à un crash pendant la miniature ou les playlists.
                    marquer_upload_vod_catalog(
                        nom_fichier_seul,
                        cle_unique=cle_unique,
                        streamer_nom=streamer_cfg["nom"],
                        plateforme=streamer_cfg["plateforme"],
                        video_id=id_confirme,
                        titre_youtube=titre,
                        chapitres_nb=nb_chapitres,
                        visibilite=priv,
                        taille_mo=taille_totale_mo,
                        octets_uploades=octets_video,
                    )
                    return
            prog = parser_progression_youtubeuploader(ligne)
            if not prog:
                return
            with lock_state:
                if upload_actif is not None:
                    upload_actif["upload_pct"] = prog["pct"]
                    upload_actif["upload_mbps"] = prog["mbps"]
                    upload_actif["upload_envoyes_mo"] = prog["envoyes_mo"]
                    upload_actif["taille_totale_mo"] = prog["total_mo"] or upload_actif["taille_totale_mo"]
                    upload_actif["upload_eta"] = prog["eta"]
                    upload_actif["upload_elapsed"] = prog["elapsed"]
            pipeline_tracker.update_progress(
                jid_up,
                "youtube_upload",
                percent=prog["percent"],
                speed=prog["speed"],
                downloaded_bytes=prog["downloaded_bytes"],
                total_bytes=prog["total_bytes"],
                eta_sec=prog["eta_sec"],
                indeterminate=False,
            )

            maintenant_m = time.monotonic()
            palier = int(prog["pct"] // 25)
            if (palier > dernier_log_prog["palier"] and palier < 4) or (maintenant_m - dernier_log_prog["ts"] >= 90.0):
                dernier_log_prog["ts"] = maintenant_m
                dernier_log_prog["palier"] = max(dernier_log_prog["palier"], palier)
                logger.info(
                    f"[Upload] Progress {titre}: {prog['pct']:.1f}% "
                    f"({prog['envoyes_mo']:.0f}/{prog['total_mo']:.0f} MB @ {prog['mbps']:.1f} Mbps, ETA {prog['eta']})"
                )

        logger.info(f"[Upload] Starting YouTube upload: {titre} ({taille_totale_mo:.0f} MB)")
        discord_notifier.notifier_upload_demarre(
            titre=titre,
            taille_mo=taille_totale_mo,
            visibilite=priv,
            nb_chapitres=nb_chapitres,
            streamer=nom_youtube,
        )
        res = executer_commande_streamee(
            cmd,
            cwd=DIR_ORCHESTRATEUR,
            on_line=_on_line_upload,
            timeout_global=TIMEOUT_UPLOAD_GLOBAL,
            timeout_inactivite=TIMEOUT_UPLOAD_INACTIVITE,
            stop_event=arret_upload_event,
            registry=process_registry,
            label=f"youtubeuploader-{cle_unique}",
        )
        sortie_combinee = res.texte_combine

        id_confirme = id_confirme or extraire_video_id_youtubeuploader(res.lignes)
        envoi_incomplet = res.returncode != 0 and bool(id_confirme)
        if res.returncode == 0 or id_confirme:
            video_id = id_confirme
            if envoi_incomplet:
                # Pas de coupe-circuit quota ici : une limite propre aux miniatures bloquerait tous les envois.
                logger.warning(
                    f"[Upload] Video {video_id} is on YouTube but a later step failed (code {res.returncode}, "
                    f"stop={res.raison_arret}): check thumbnail and playlists by hand, the video will NOT be "
                    f"sent again. {titre} | {res.sortie_extrait}"
                )
            playlists_ok = extraire_playlists_youtubeuploader(res.lignes)
            url_yt = f"https://youtu.be/{video_id}" if video_id else ""
            quota_tracker.enregistrer_upload_orchestrateur(
                nb_playlists=len(playlists_ok) if envoi_incomplet else len(playlist_ids),
                avec_miniature=a_miniature,
            )
            resume_quota = quota_tracker.obtenir_resume()
            entree_cat = marquer_upload_vod_catalog(
                nom_fichier_seul,
                cle_unique=cle_unique,
                streamer_nom=streamer_cfg["nom"],
                plateforme=streamer_cfg["plateforme"],
                video_id=video_id,
                url_youtube=url_yt,
                titre_youtube=titre,
                chapitres_nb=nb_chapitres,
                visibilite=priv,
                taille_mo=taille_totale_mo,
                statut_upload="uploade",
                octets_uploades=octets_video,
            )
            with lock_state:
                derniers_uploads.append({
                    "date": datetime.now().isoformat(timespec="seconds"),
                    "titre": titre,
                    "cle_unique": cle_unique,
                    "fichier": nom_fichier_seul,
                    "video_id": video_id,
                    "url_youtube": url_yt,
                    "playlists": [pid for _, pid in playlists_ok] or ([] if envoi_incomplet else playlist_ids),
                    "chapitres_nb": nb_chapitres,
                    "visibilite": priv,
                    "type_capture": entree_cat.get("type_capture", ""),
                    "source_dl": entree_cat.get("source_dl", ""),
                    "duree_sec": res.duree_sec,
                    "taille_mo": taille_totale_mo,
                })
                if len(derniers_uploads) > 30:
                    del derniers_uploads[:-30]

            pipeline_tracker.update_meta(jid_up, video_id=video_id, url_youtube=url_yt)
            up_det = f"{video_id} · {taille_totale_mo:.1f} MB" if video_id else f"{taille_totale_mo:.1f} MB"
            if envoi_incomplet:
                up_det += " · check thumbnail/playlists"
            pipeline_tracker.complete_step(jid_up, "youtube_upload", detail=up_det)
            pipeline_tracker.finish_job(
                jid_up,
                status="done",
                outcome="done",
                detail=video_id or nom_fichier_seul,
            )

            lien_str = f"{url_yt} | " if url_yt else ""
            logger.info(
                f"[Upload] SUCCESS confirmed for: {titre} | {lien_str}"
                f"Duration: {res.duree_sec:.0f}s | "
                f"Estimated YT quota: {resume_quota['unites_estimees']}/{resume_quota['limite_journaliere']} "
                f"({resume_quota['pourcentage']}%)"
            )
            discord_notifier.notifier_upload_reussi(
                titre=f"{titre} (check thumbnail/playlists)" if envoi_incomplet else titre,
                video_id=video_id,
                url_youtube=url_yt,
                taille_mo=taille_totale_mo,
                duree_sec=res.duree_sec,
                nb_chapitres=nb_chapitres,
                visibilite=priv,
                quota_pct=resume_quota.get("pourcentage", ""),
            )
            return True, None, ""
        else:
            if res.raison_arret == "stop_event":
                if pause_uploads_event.is_set() and not stop_event.is_set():
                    pipeline_tracker.update_progress(
                        jid_up,
                        "youtube_upload",
                        percent=None,
                        indeterminate=True,
                        detail="Paused manually",
                    )
                    logger.info(f"[Upload] Upload PAUSED manually (kept in queue): {titre}")
                    return False, None, "paused"
                logger.info(f"[Upload] Upload interrupted by clean shutdown: {titre}")
                return False, None, "interrupted"
            type_quota = detecter_type_erreur_quota_youtube(sortie_combinee)
            resume = res.sortie_extrait
            pipeline_tracker.fail_step(
                jid_up,
                "youtube_upload",
                detail=(f"Quota ({type_quota})" if type_quota else (resume[:120] or f"Exit {res.returncode}")),
            )
            err_low = sortie_combinee.lower()
            if any(k in err_low for k in ("invalid_grant", "token has been expired", "token expired", "unauthorized", "oauth2")):
                discord_notifier.notifier_auth_ou_cookies_expire("youtubeuploader", resume)
            logger.error(
                f"[Upload] FAILED (code {res.returncode}, stop={res.raison_arret}, quota={type_quota or False}) "
                f"for: {titre} | {resume}"
            )
            return False, type_quota, resume
    except Exception as e:
        if id_confirme:
            logger.error(f"[Upload] Error after YouTube confirmed {id_confirme}, video will NOT be sent again: {e}")
            pipeline_tracker.finish_job(jid_up, status="done", outcome="done", detail=id_confirme)
            return True, None, ""
        pipeline_tracker.fail_step(jid_up, "youtube_upload", detail=str(e)[:120])
        logger.error(f"[Upload] Exception running youtubeuploader: {e}")
        return False, None, str(e)
    finally:
        with lock_state:
            upload_actif = None
        for fichier_tmp in (chemin_miniature, chemin_meta_json):
            if os.path.exists(fichier_tmp):
                try:
                    os.remove(fichier_tmp)
                except Exception:
                    pass


def planifier_retry_echec(nom_fichier, type_quota, message_erreur):
    """
    Enregistre ou incrémente la planification de retry pour un upload échoué.
    En cas d'erreur de quota YouTube (`quota` / `upload_limit`), active le circuit-breaker
    global (reset minuit America/Los_Angeles) sans consommer le quota de tentatives d'erreur.
    """
    maintenant = time.time()
    est_quota = bool(type_quota)

    if est_quota:
        type_err = type_quota if isinstance(type_quota, str) else "quota"
        prochain_essai = quota_tracker.signaler_quota_depasse(
            source="orchestrateur",
            type_erreur=type_err,
            raison=message_erreur,
            delai_fallback_min=RETRY_QUOTA_DELAI_MINUTES,
            maintenant=maintenant,
        )
        with lock_state:
            precedent = failed_retries.get(nom_fichier, {"tentatives": 0, "tentatives_quota": 0})
            tentatives = int(precedent.get("tentatives", 0))
            tentatives_quota = int(precedent.get("tentatives_quota", 0)) + 1
            failed_retries[nom_fichier] = {
                "tentatives": tentatives,
                "tentatives_quota": tentatives_quota,
                "prochain_essai": prochain_essai,
                "quota": True,
                "type_quota": type_err,
                "derniere_erreur": message_erreur[:300],
            }
        sauvegarder_etat()
        heure_retry = datetime.fromtimestamp(prochain_essai).strftime("%Y-%m-%d %H:%M:%S")
        logger.warning(
            f"[Retry/Quota] {nom_fichier} paused in failed_uploads ({type_err}, deferral #{tentatives_quota}). "
            f"Global circuit-breaker active until {heure_retry}."
        )
        discord_notifier.notifier_quota_bloque(type_err, heure_retry, source="orchestrateur")
        return

    with lock_state:
        precedent = failed_retries.get(nom_fichier, {"tentatives": 0})
        tentatives = int(precedent.get("tentatives", 0)) + 1

        idx = min(tentatives - 1, len(RETRY_FAILED_DELAIS_MINUTES) - 1)
        delai_min = RETRY_FAILED_DELAIS_MINUTES[idx] if RETRY_FAILED_DELAIS_MINUTES else 60
        prochain_essai = maintenant + (delai_min * 60)
        failed_retries[nom_fichier] = {
            "tentatives": tentatives,
            "tentatives_quota": int(precedent.get("tentatives_quota", 0)),
            "prochain_essai": prochain_essai,
            "quota": False,
            "derniere_erreur": message_erreur[:300],
        }

    sauvegarder_etat()

    if tentatives >= RETRY_FAILED_MAX_TENTATIVES:
        jid_fail = pipeline_tracker.find_by_filename(nom_fichier)
        if jid_fail:
            pipeline_tracker.fail_step(jid_fail, "youtube_upload", detail=f"Failed ({tentatives}/{RETRY_FAILED_MAX_TENTATIVES})")
            pipeline_tracker.finish_job(
                jid_fail,
                status="error",
                outcome="error",
                detail=f"Failed after {tentatives} attempts",
                skip_remaining=True,
            )
            sauvegarder_etat()
        logger.error(
            f"[Retry] {nom_fichier} reached the maximum of {RETRY_FAILED_MAX_TENTATIVES} attempts. "
            f"Kept in failed_uploads for manual intervention."
        )
        discord_notifier.notifier_echec_definitif(nom_fichier, tentatives, message_erreur)
    else:
        heure_retry = datetime.fromtimestamp(prochain_essai).strftime("%Y-%m-%d %H:%M:%S")
        logger.warning(
            f"[Retry] {nom_fichier} moved to failed_uploads "
            f"(attempt {tentatives}/{RETRY_FAILED_MAX_TENTATIVES}, next retry around {heure_retry})."
        )
        discord_notifier.notifier_upload_echec_retry(
            nom_fichier, tentatives, RETRY_FAILED_MAX_TENTATIVES, heure_retry, message_erreur
        )


def reinjecter_echecs_prets():
    """Réinjecte dans upload_queue les fichiers de failed_uploads arrivés à échéance de retry."""
    with lock_state:
        if uploads_en_pause:
            return
    maintenant = time.time()
    quota_bloque, _, _ = quota_tracker.est_bloque(maintenant=maintenant)
    a_reinjecter = []
    etat_modifie = False

    with lock_state:
        for nom_fichier, meta in list(failed_retries.items()):
            chemin_failed = os.path.join(DIR_FAILED, nom_fichier)
            chemin_queue = os.path.join(DIR_QUEUE, nom_fichier)

            # Si déjà réinjecté en upload_queue (ex. patiente derrière Feu Rouge), ne PAS effacer son compteur !
            if os.path.exists(chemin_queue) and not os.path.exists(chemin_failed):
                continue

            if not os.path.exists(chemin_failed):
                failed_retries.pop(nom_fichier, None)
                etat_modifie = True
                continue

            if meta.get("quota") and quota_bloque:
                continue

            if int(meta.get("tentatives", 0)) >= RETRY_FAILED_MAX_TENTATIVES:
                continue

            if maintenant >= float(meta.get("prochain_essai", 0)):
                a_reinjecter.append((nom_fichier, int(meta.get("tentatives", 0)), bool(meta.get("quota"))))

    if not a_reinjecter:
        if etat_modifie:
            sauvegarder_etat()
        return

    for nom_fichier, nb_t, etait_quota in a_reinjecter:
        src = os.path.join(DIR_FAILED, nom_fichier)
        dst = os.path.join(DIR_QUEUE, nom_fichier)
        if os.path.exists(src):
            try:
                deplacer_vers_queue_atomique(src, dst, eviter_collision=False)
                if etait_quota:
                    logger.info(f"[Retry/Quota] Requeued into upload queue after quota reset: {nom_fichier}")
                else:
                    logger.info(f"[Retry] Requeued into upload queue ({nb_t + 1}/{RETRY_FAILED_MAX_TENTATIVES}): {nom_fichier}")
            except Exception as e:
                logger.error(f"[Retry] Unable to requeue {nom_fichier}: {e}")
    sauvegarder_etat()


def thread_gestion_queue():
    """Processes the upload queue chronologically while respecting red-light lock and YouTube quota."""
    logger.info("[Queue] Upload queue worker started.")
    feu_rouge_logues = set()
    quota_bloque_logue_jusqua = 0.0

    while not stop_event.is_set():
        try:
            reinjecter_echecs_prets()

            fichiers_queue = sorted([
                f for f in os.listdir(DIR_QUEUE)
                if f.endswith(".mp4")
            ])

            if fichiers_queue:
                streamers_map = charger_streamers()
                quota_bloque, jusqua_ts, raison_q = quota_tracker.est_bloque()

                if not quota_bloque and quota_bloque_logue_jusqua > 0:
                    logger.info("[Queue] YouTube quota circuit-breaker cleared, resuming uploads.")
                    discord_notifier.notifier_quota_repris()
                    quota_bloque_logue_jusqua = 0.0

                for fichier_a_traiter in fichiers_queue:
                    if stop_event.is_set():
                        break

                    try:
                        parties = fichier_a_traiter.rsplit(".", 1)[0].split("_", 3)
                        plateforme = parties[2]
                        nom_streameur = parties[3]
                        cle_unique = f"{nom_streameur}_{plateforme}"
                    except Exception:
                        nom_streameur = "Unknown"
                        plateforme = "unknown"
                        cle_unique = "Unknown"

                    with lock_rattrapage:
                        feu_rouge = statut_rattrapage.get(cle_unique, False)

                    cle_log_fr = (cle_unique, fichier_a_traiter)
                    if feu_rouge:
                        if cle_log_fr not in feu_rouge_logues:
                            logger.info(f"[Queue] Red-light lock active for {cle_unique}: {fichier_a_traiter} waiting.")
                            feu_rouge_logues.add(cle_log_fr)
                        continue
                    else:
                        feu_rouge_logues.discard(cle_log_fr)

                    chemin_complet = os.path.join(DIR_QUEUE, fichier_a_traiter)
                    streamer_cfg = streamers_map.get(cle_unique, {
                        "nom": nom_streameur,
                        "plateforme": plateforme,
                        "nom_youtube": nom_streameur,
                        "description_defaut": "",
                        "visibilite_youtube": "unlisted",
                        "auto_upload": True,
                        "playlist_ids": []
                    })

                    auto_upload = streamer_cfg.get("auto_upload", True)

                    if auto_upload:
                        with lock_state:
                            en_pause_manuelle = bool(uploads_en_pause)
                        if en_pause_manuelle:
                            continue

                        if quota_bloque:
                            if abs(jusqua_ts - quota_bloque_logue_jusqua) > 5.0:
                                heure_reprise = datetime.fromtimestamp(jusqua_ts).strftime("%Y-%m-%d %H:%M:%S")
                                logger.warning(
                                    f"[Queue] Uploads paused (YouTube quota circuit-breaker until {heure_reprise}). "
                                    f"Reason: {raison_q}"
                                )
                                quota_bloque_logue_jusqua = jusqua_ts
                            continue

                        succes, type_quota, msg_err = lancer_upload_go(streamer_cfg, chemin_complet, fichier_a_traiter)
                        if succes:
                            with lock_state:
                                failed_retries.pop(fichier_a_traiter, None)
                            sauvegarder_etat()
                            supprimer_sidecar_chapitres(chemin_complet)
                            dossier_final = os.path.join(DIR_FINAL, cle_unique)
                            os.makedirs(dossier_final, exist_ok=True)
                            dest_final = resoudre_destination_sans_collision(
                                os.path.join(dossier_final, fichier_a_traiter)
                            )
                            shutil.move(chemin_complet, dest_final)
                            purger_anciens_lives(cle_unique, auto_upload_actif=True)
                        else:
                            if stop_event.is_set() or msg_err in ("interrupted", "paused"):
                                raison_txt = "PAUSED manually" if msg_err == "paused" else "interrupted cleanly"
                                logger.info(
                                    f"[Queue] Upload {raison_txt}, {fichier_a_traiter} kept in upload_queue."
                                )
                                break
                            dest_failed = os.path.join(DIR_FAILED, fichier_a_traiter)
                            shutil.move(chemin_complet, dest_failed)
                            deplacer_sidecar_chapitres(chemin_complet, dest_failed)
                            planifier_retry_echec(fichier_a_traiter, type_quota, msg_err)
                    else:
                        logger.info(f"[Queue] Auto-upload disabled for {cle_unique}. Keeping local archive.")
                        marquer_upload_vod_catalog(
                            fichier_a_traiter,
                            cle_unique=cle_unique,
                            streamer_nom=nom_streameur,
                            plateforme=plateforme,
                            statut_upload="local_uniquement",
                        )
                        jid_loc = pipeline_tracker.find_by_filename(fichier_a_traiter)
                        if jid_loc:
                            pipeline_tracker.skip_step(jid_loc, "ocr_chapters", detail="Local archive only")
                            pipeline_tracker.skip_step(jid_loc, "youtube_upload", detail="Auto-upload disabled")
                            pipeline_tracker.finish_job(
                                jid_loc,
                                status="done",
                                outcome="local_only",
                                detail="Local archive only",
                            )
                            sauvegarder_etat()
                        supprimer_sidecar_chapitres(chemin_complet)
                        dossier_final = os.path.join(DIR_FINAL, cle_unique)
                        os.makedirs(dossier_final, exist_ok=True)
                        dest_final = resoudre_destination_sans_collision(
                            os.path.join(dossier_final, fichier_a_traiter)
                        )
                        shutil.move(chemin_complet, dest_final)

                    break
            else:
                feu_rouge_logues.clear()

        except Exception as e:
            logger.error(f"[Queue] Error in upload loop: {e}", exc_info=True)

        stop_event.wait(timeout=INTERVALLE_QUEUE_SEC)


# ==============================================================================
# 7. BOUCLE PRINCIPALE : ENREGISTREMENT LIVE & SALLE D'ATTENTE
# ==============================================================================

def lancer_processus_enregistrement(cmd, chemin_log):
    """Lance un sous-processus d'enregistrement avec isolation de groupe et redirection des logs."""
    kwargs = {}
    if IS_WINDOWS:
        kwargs["creationflags"] = getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0)
    else:
        kwargs["start_new_session"] = True

    with open(chemin_log, "a", encoding="utf-8", errors="replace") as f_log:
        f_log.write(f"\n=== Start ({datetime.now().isoformat(timespec='seconds')}): {' '.join(cmd)} ===\n")
        f_log.flush()
        proc = subprocess.Popen(cmd, stdout=f_log, stderr=subprocess.STDOUT, **kwargs)
    return proc


def demarrer_enregistrement_live(cle_unique, streamer, live_info=None):
    """
    Starts streamlink as primary recorder (native .ts container + --hls-live-restart to
    catch the start of the live via CHZZK Time Machine / HLS buffer), falling back to
    yt-dlp (--no-live-from-start) if streamlink fails at startup.
    """
    nom = streamer["nom"]
    ptf = streamer["plateforme"]
    id_chaine = streamer["id_ou_url"]
    live_info = live_info or {}

    if mode_drain_actif:
        logger.info(f"[Drain] New capture ignored for {cle_unique} (drain mode active).")
        return

    twitch_bid = str(live_info.get("broadcast_id", "") or "").strip() if ptf == "twitch" else ""
    twitch_started_ts = float(live_info.get("started_timestamp", 0.0) or 0.0) if ptf == "twitch" else 0.0
    live_id = str(live_info.get("live_id") or live_info.get("stream_id") or twitch_bid or "").strip()

    # Disk space safeguard before starting any live capture
    if not espace_disque_suffisant(DISQUE_SEUIL_MIN_LIVE, contexte=f"live recording {cle_unique}"):
        return

    # Réserve immédiatement la clé pour éviter toute course avec thread_rattrapage_continu
    with lock_state:
        if cle_unique in enregistrements_en_cours or cle_unique in enregistrements_en_demarrage:
            return
        enregistrements_en_demarrage.add(cle_unique)

    session_reprise = None
    try:
        # Utilise l'heure réelle de début du stream Twitch (Helix) si connue pour un nommage exact
        prefixe_date = obtenir_heure_prefixe(ptf, timestamp_source=twitch_started_ts if twitch_started_ts > 0 else None)
        debut_ts = twitch_started_ts if twitch_started_ts > 0 else time.time()

        # Rattachement d'un segment récupéré après crash au live repris
        with lock_state:
            session_reprise = rattacher_session_crash_recuperee(cle_unique, twitch_bid, debut_ts)
        prefixe_segments = []
        if session_reprise:
            prefixe_segments = liste_fichiers_session(session_reprise)
            debut_ts = float(session_reprise.get("debut_timestamp") or debut_ts)
            prefixe_date = session_reprise.get("prefixe_date") or prefixe_date
            twitch_bid = twitch_bid or str(session_reprise.get("twitch_broadcast_id", "") or "")
            twitch_started_ts = twitch_started_ts or float(session_reprise.get("twitch_started_timestamp", 0.0) or 0.0)
            live_id = live_id or str(session_reprise.get("live_id") or session_reprise.get("stream_id") or twitch_bid or "").strip()
            logger.info(
                f"[REC] Live resumed for {cle_unique}: attached {len(prefixe_segments)} recovered segment(s)."
            )

        dossier_temp = os.path.join(DIR_TEMP_RECORDS, sanitiser_segment_chemin(cle_unique))
        os.makedirs(dossier_temp, exist_ok=True)

        f_sortie = resoudre_destination_sans_collision(
            os.path.join(dossier_temp, f"{prefixe_date}_{cle_unique}.ts")
        )
        f_secours = resoudre_destination_sans_collision(
            os.path.join(dossier_temp, f"{prefixe_date}_{cle_unique}_secours.mkv")
        )
        chemin_log_rec = os.path.join(DIR_REC_LOGS, f"{prefixe_date}_{sanitiser_segment_chemin(cle_unique)}.log")
        url_live = f"https://chzzk.naver.com/live/{id_chaine}" if ptf == "chzzk" else f"https://www.twitch.tv/{id_chaine}"

        cmd_streamlink = [
            "streamlink",
            "--stream-segment-threads", "5",
            "--hls-live-restart",
            url_live, "best",
            "-o", f_sortie,
        ]
        proc = lancer_processus_enregistrement(cmd_streamlink, chemin_log_rec)
        outil_actif = "streamlink"
        fichier_actif = f_sortie

        # Attente courte réactive (max 5s, sort immédiatement si streamlink échoue ou si stop_event)
        fin_verif = time.monotonic() + 5.0
        while time.monotonic() < fin_verif:
            if stop_event.is_set():
                tuer_arbre_processus(proc)
                return
            if proc.poll() is not None:
                break
            stop_event.wait(timeout=0.5)

        if proc.poll() is not None and not (os.path.exists(f_sortie) and os.path.getsize(f_sortie) > 10240):
            logger.warning(
                f"[REC] streamlink failed at startup for {cle_unique} (see {os.path.basename(chemin_log_rec)}), "
                f"falling back to yt-dlp..."
            )
            cmd_ytdlp = [
                "yt-dlp", "--no-warnings", "--no-part",
                "--no-live-from-start", "--concurrent-fragments", "5",
                "-o", f_secours, "--", url_live
            ]
            proc = lancer_processus_enregistrement(cmd_ytdlp, chemin_log_rec)
            outil_actif = "yt-dlp"
            fichier_actif = f_secours

        with lock_state:
            enregistrements_en_cours[cle_unique] = {
                "processus": proc,
                "meta": {
                    "nom": nom,
                    "plateforme": ptf,
                    "id_chaine": id_chaine,
                    "prefixe_date": prefixe_date,
                    "debut_timestamp": debut_ts,
                    "start_ts": debut_ts,
                    "live_id": live_id,
                    "stream_id": live_id,
                    "fichier_sortie": f_sortie,
                    "fichier_secours": f_secours,
                    "fichier_actif": fichier_actif,
                    "chemin_log": chemin_log_rec,
                    "outil": outil_actif,
                    "derniere_taille": -1,
                    "twitch_broadcast_id": twitch_bid,
                    "twitch_started_timestamp": twitch_started_ts,
                    "fichiers_locaux_prefixe": prefixe_segments,
                }
            }
        pipeline_tracker.create_job(
            kind="live_clean_vod",
            streamer=nom,
            cle_unique=cle_unique,
            plateforme=ptf,
            title=str((live_info or {}).get("title") or prefixe_date),
            initial_step="recording",
            initial_detail=f"{outil_actif} · {os.path.basename(fichier_actif)}",
            started_at=debut_ts,
        )
        sauvegarder_etat()
        extra_bid = f" [broadcast_id={twitch_bid}]" if twitch_bid else ""
        logger.info(f"[REC] Live started for {cle_unique}{extra_bid} via {outil_actif} -> {os.path.basename(fichier_actif)}")
        discord_notifier.notifier_live_demarre(
            nom=nom,
            plateforme=ptf,
            outil=outil_actif,
            titre_live=str((live_info or {}).get("title") or ""),
        )
    finally:
        with lock_state:
            enregistrements_en_demarrage.discard(cle_unique)
            if session_reprise and cle_unique not in enregistrements_en_cours:
                # Démarrage échoué : on remet le segment récupéré en salle d'attente (sans perte)
                en_attente_vod.append(session_reprise)


def arreter_enregistrements_proprement():
    """On requested shutdown, stops active recordings and queues valid files for PostLive."""
    with lock_state:
        actifs = list(enregistrements_en_cours.items())
        enregistrements_en_cours.clear()

    for cle_unique, info in actifs:
        proc = info["processus"]
        meta = info["meta"]
        logger.info(f"[Shutdown] Closing active recording for {cle_unique} (PID {proc.pid})...")
        tuer_arbre_processus(proc)
        f_actif = meta["fichier_actif"]
        if os.path.exists(f_actif) and os.path.getsize(f_actif) > 1024:
            fin_ts = time.time()
            session_id = f"{meta['prefixe_date']}_{cle_unique}_{int(fin_ts)}"
            debut_utc = normaliser_timestamp_utc(meta.get("start_ts") or meta.get("debut_timestamp"))
            lid = str(meta.get("live_id") or meta.get("stream_id") or meta.get("twitch_broadcast_id") or "").strip()
            with lock_state:
                en_attente_vod.append({
                    "session_id": session_id,
                    "cle_unique": cle_unique,
                    "nom": meta["nom"],
                    "plateforme": meta["plateforme"],
                    "id_chaine": meta["id_chaine"],
                    "prefixe_date": meta["prefixe_date"],
                    "debut_timestamp": debut_utc,
                    "heure_fin": fin_ts,
                    "start_ts": debut_utc,
                    "end_ts": fin_ts,
                    "live_id": lid,
                    "stream_id": lid,
                    "fichier_local": f_actif,
                    "fichiers_locaux": fichiers_segments_meta(meta),
                    "twitch_broadcast_id": meta.get("twitch_broadcast_id", ""),
                    "twitch_started_timestamp": meta.get("twitch_started_timestamp", 0.0),
                })
            jid_rec = pipeline_tracker.find_by_cle_recording(cle_unique)
            if jid_rec:
                taille_rec_mo = round(os.path.getsize(f_actif) / (1024 * 1024), 1)
                pipeline_tracker.complete_step(jid_rec, "recording", detail=f"{taille_rec_mo:.1f} MB", now=fin_ts)
                pipeline_tracker.bind_session(jid_rec, session_id)
                pipeline_tracker.start_step(jid_rec, "waiting_vod", detail=f"Wait {HEURES_ATTENTE:g}h · {meta['prefixe_date']}", now=fin_ts)
    sauvegarder_etat()


def executer_sync_maps_overfast(timeout=15):
    """Synchronizes ow2_maps.json with OverFast API in a thread-safe, non-blocking way."""
    if not CHAPITRES_DISPONIBLES or synchroniser_maps_overfast is None:
        return []
    if not FICHIER_MAPS_OW2 or not os.path.isfile(FICHIER_MAPS_OW2):
        return []
    if not _lock_sync_maps.acquire(blocking=False):
        return []
    try:
        ajoutees = synchroniser_maps_overfast(FICHIER_MAPS_OW2, timeout=timeout)
        _etat_sync_maps["derniere_sync"] = datetime.now().isoformat(timespec="seconds")
        _etat_sync_maps["statut"] = "ok"
        _etat_sync_maps["ajoutees"] = [m.get("en", "") for m in ajoutees]
        _etat_sync_maps["erreur"] = ""
        if ajoutees:
            noms = ", ".join(m.get("en", "?") for m in ajoutees)
            logger.info(
                f"[Sync Maps] {len(ajoutees)} new OW2 map(s) added: {noms} "
                f"(fill in Korean names in the Web UI OCR Control tab if needed)."
            )
            discord_notifier.notifier_nouvelles_maps_overfast(ajoutees)
        return ajoutees
    except Exception as e:
        _etat_sync_maps["derniere_sync"] = datetime.now().isoformat(timespec="seconds")
        _etat_sync_maps["statut"] = "error"
        _etat_sync_maps["erreur"] = str(e)
        logger.warning(f"[Sync Maps] OverFast sync skipped (non-blocking): {e}")
        return []
    finally:
        _lock_sync_maps.release()


def thread_sync_maps_overfast():
    """Background daemon thread: OverFast sync at startup and periodically (24/7)."""
    if stop_event.wait(timeout=2.0):
        return
    if AUTO_SYNC_MAPS_DEMARRAGE:
        executer_sync_maps_overfast(timeout=15)

    while not stop_event.is_set():
        jours = float(AUTO_SYNC_MAPS_INTERVALLE_JOURS)
        if jours <= 0:
            return
        if stop_event.wait(timeout=max(3600.0, jours * 86400.0)):
            return
        executer_sync_maps_overfast(timeout=15)


def est_pipeline_occupe_pour_maj():
    """Reports whether an active recording or download blocks updating yt-dlp/streamlink."""
    with lock_state:
        if enregistrements_en_cours or enregistrements_en_demarrage:
            noms = ", ".join(sorted(set(enregistrements_en_cours.keys()) | set(enregistrements_en_demarrage)))
            return True, f"active live recording ({noms})"
        if telechargements_actifs:
            return True, f"{len(telechargements_actifs)} VOD download(s) in progress"
    with lock_rattrapage_cible:
        if _rattrapage_cible_actif:
            return True, f"targeted catch-up active ({_rattrapage_cible_actif.get('cle_unique')})"
    return False, ""


def boucle_principale():
    signal.signal(signal.SIGINT, gerer_signal_arret)
    if hasattr(signal, "SIGTERM"):
        signal.signal(signal.SIGTERM, gerer_signal_arret)

    fichiers_sensibles = [
        FICHIER_SECRETS,
        FICHIER_CLIENT_SECRETS,
        FICHIER_YT_UPLOADER_TOKEN,
        FICHIER_YT_CHAPTERS_TOKEN,
        os.path.join(DIR_ORCHESTRATEUR, "yt_cookies.txt"),
    ]
    cookies_cfg = str(CFG.get("yt_dlp_cookies_file") or "").strip()
    if cookies_cfg:
        fichiers_sensibles.append(cookies_cfg)
    verifier_permissions_secrets(fichiers_sensibles)
    initialiser_pid_unique()
    charger_etat_au_demarrage()
    nettoyer_temporaires_au_demarrage()

    t_rattrapage = threading.Thread(target=thread_rattrapage_continu, name="Rattrapage", daemon=False)
    t_queue = threading.Thread(target=thread_gestion_queue, name="UploadQueue", daemon=False)
    postlive_threads = []
    t_rattrapage.start()
    t_queue.start()

    if CHAPITRES_DISPONIBLES and (AUTO_SYNC_MAPS_DEMARRAGE or AUTO_SYNC_MAPS_INTERVALLE_JOURS > 0):
        threading.Thread(target=thread_sync_maps_overfast, name="SyncMaps", daemon=True).start()

    system_health.demarrer()
    healthcheck_pinger.demarrer()
    watcher_monitor.start()

    serveur_web = None
    if WEB_UI_ACTIVER:
        try:
            from web_ui import demarrer_serveur_web, detecter_ip_lan_locale
            serveur_web = demarrer_serveur_web(
                host=WEB_UI_HOST,
                port=WEB_UI_PORT,
                orchestrateur_mod=sys.modules[__name__],
            )
            if WEB_UI_HOST in ("0.0.0.0", "::"):
                ip_lan = detecter_ip_lan_locale()
                suffixe_lan = f" | LAN/VPN: http://{ip_lan}:{WEB_UI_PORT}" if ip_lan else ""
                logger.info(f"[Web UI] Dashboard active on http://127.0.0.1:{WEB_UI_PORT}{suffixe_lan} (bind {WEB_UI_HOST})")
            else:
                logger.info(f"[Web UI] Dashboard active on http://{WEB_UI_HOST}:{WEB_UI_PORT}")
        except Exception as e:
            logger.warning(f"[Web UI] Startup skipped ({e}) — orchestrator continues normally.")

    etat_helix = "active" if twitch_helix.est_configure else "not configured (yt-dlp fallback)"
    etat_chap = f"active ({AUTO_CHAPTERS_PROFIL_LIVE})" if (AUTO_CHAPTERS_ACTIVER and CHAPITRES_DISPONIBLES) else "disabled"
    info_disque = obtenir_espace_disque(BASE_DIR)
    logger.info(
        f"=== VOD Orchestrator operational "
        f"(CHZZK & Twitch | OS: {platform.system()} | Free disk: {info_disque['libre_go']} GB | "
        f"Twitch Helix: {etat_helix} | Chapters: {etat_chap}) ==="
    )
    discord_notifier.notifier_demarrage_arret(
        action="started",
        os_info=f"{platform.system()} (PID {os.getpid()})",
        libre_go=info_disque.get("libre_go", 0.0),
    )

    try:
        while not stop_event.is_set():
            logger.debug("--- Starting LIVE monitoring cycle ---")

            # 1. CHECK ACTIVE RECORDINGS
            termines = []
            with lock_state:
                snapshot_actifs = list(enregistrements_en_cours.items())

            for cle_unique, info in snapshot_actifs:
                proc = info["processus"]
                meta = info["meta"]
                fichier_actif = meta["fichier_actif"]

                if proc.poll() is not None:
                    termines.append(cle_unique)
                else:
                    taille = os.path.getsize(fichier_actif) if os.path.exists(fichier_actif) else 0
                    with lock_state:
                        prev_taille = meta.get("derniere_taille", -1)
                        est_fige = (taille == prev_taille)
                        if not est_fige:
                            meta["derniere_taille"] = taille
                    if est_fige:
                        logger.warning(f"[REC] Stalled stream detected for {cle_unique} ({taille} bytes). Forcing stop...")
                        tuer_arbre_processus(proc)
                        termines.append(cle_unique)

            if termines:
                with lock_state:
                    for cle_unique in termines:
                        info = enregistrements_en_cours.pop(cle_unique, None)
                        if not info:
                            continue
                        meta = info["meta"]
                        f_actif = meta["fichier_actif"]

                        if os.path.exists(f_actif) and os.path.getsize(f_actif) > 1024:
                            fin_ts = time.time()
                            session_id = f"{meta['prefixe_date']}_{cle_unique}_{int(fin_ts)}"
                            debut_utc = normaliser_timestamp_utc(meta.get("start_ts") or meta.get("debut_timestamp"))
                            lid = str(meta.get("live_id") or meta.get("stream_id") or meta.get("twitch_broadcast_id") or "").strip()
                            en_attente_vod.append({
                                "session_id": session_id,
                                "cle_unique": cle_unique,
                                "nom": meta["nom"],
                                "plateforme": meta["plateforme"],
                                "id_chaine": meta["id_chaine"],
                                "prefixe_date": meta["prefixe_date"],
                                "debut_timestamp": debut_utc,
                                "heure_fin": fin_ts,
                                "start_ts": debut_utc,
                                "end_ts": fin_ts,
                                "live_id": lid,
                                "stream_id": lid,
                                "fichier_local": f_actif,
                                "fichiers_locaux": fichiers_segments_meta(meta),
                                "twitch_broadcast_id": meta.get("twitch_broadcast_id", ""),
                                "twitch_started_timestamp": meta.get("twitch_started_timestamp", 0.0),
                            })
                            taille_rec_mo = round(os.path.getsize(f_actif) / (1024 * 1024), 1)
                            jid_rec = pipeline_tracker.find_by_cle_recording(cle_unique)
                            if jid_rec:
                                pipeline_tracker.complete_step(jid_rec, "recording", detail=f"{taille_rec_mo:.1f} MB", now=fin_ts)
                                pipeline_tracker.bind_session(jid_rec, session_id)
                                pipeline_tracker.start_step(jid_rec, "waiting_vod", detail=f"Wait {HEURES_ATTENTE:g}h · {meta['prefixe_date']}", now=fin_ts)
                            logger.info(f"[*] Live ended for {cle_unique}. Moved to waiting room ({HEURES_ATTENTE}h).")
                            discord_notifier.notifier_live_termine(
                                nom=meta["nom"],
                                plateforme=meta["plateforme"],
                                duree_sec=max(0, int(time.time() - float(meta.get("debut_timestamp") or time.time()))),
                                taille_mo=taille_rec_mo,
                                attente_h=HEURES_ATTENTE,
                            )
                        else:
                            jid_rec = pipeline_tracker.find_by_cle_recording(cle_unique)
                            if jid_rec:
                                pipeline_tracker.fail_step(jid_rec, "recording", detail="No usable recording file")
                                pipeline_tracker.finish_job(
                                    jid_rec,
                                    status="error",
                                    outcome="error",
                                    detail="No usable recording file",
                                    skip_remaining=True,
                                )
                            logger.warning(f"[*] Live ended with no usable file for {cle_unique}.")
                            if os.path.exists(f_actif):
                                try:
                                    os.remove(f_actif)
                                except Exception:
                                    pass
                sauvegarder_etat()
                if mode_drain_actif:
                    verifier_notification_drain_pret()

            # 2. LAUNCH READY POST-LIVE WORKERS (suspended in drain mode)
            if not mode_drain_actif:
                maintenant = time.time()
                with lock_state:
                    pretes = [
                        dict(s) for s in en_attente_vod
                        if session_prete_pour_post_live(s, maintenant)
                        and s["session_id"] not in sessions_en_traitement
                    ]
                    for session in pretes:
                        sessions_en_traitement.add(session["session_id"])

                postlive_threads = [t for t in postlive_threads if t.is_alive()]
                for session in pretes:
                    t_pl = threading.Thread(
                        target=worker_traitement_post_live,
                        args=(session,),
                        name=f"PostLive-{session['cle_unique']}",
                        daemon=False,
                    )
                    t_pl.start()
                    postlive_threads.append(t_pl)

                # 3. DETECT NEW LIVES (BATCH TWITCH HELIX + CHZZK)
                streamers_map = charger_streamers()
                with lock_state:
                    a_verifier = {
                        cle: s for cle, s in streamers_map.items()
                        if cle not in enregistrements_en_cours
                    }

                lives_detectes = verifier_lives_batch(a_verifier)
                for cle_unique, live_info in lives_detectes.items():
                    if stop_event.is_set():
                        break
                    demarrer_enregistrement_live(cle_unique, a_verifier[cle_unique], live_info=live_info)
            else:
                verifier_notification_drain_pret()

            with lock_state:
                cles_actives = list(enregistrements_en_cours.keys())
            if cles_actives:
                logger.info(f"[STATUS] Active recordings: {', '.join(cles_actives)}")

            logger.debug(f"--- End of cycle. Waiting {INTERVALLE_SURVEILLANCE_SEC // 60} minutes... ---")
            _attendre_prochain_cycle(INTERVALLE_SURVEILLANCE_SEC)
    finally:
        stop_event.set()
        postlive_wake_event.set()
        rattrapage_wake_event.set()
        system_health.arreter()
        healthcheck_pinger.arreter()
        watcher_monitor.stop()
        if serveur_web is not None:
            try:
                serveur_web.arreter()
            except Exception:
                pass
        arreter_enregistrements_proprement()
        process_registry.arreter_tous()
        for t in [t_rattrapage, t_queue, *postlive_threads]:
            if t.is_alive():
                t.join(timeout=10.0)
        nettoyer_pid()
        logger.info("=== VOD Orchestrator stopped cleanly ===")


if __name__ == "__main__":
    boucle_principale()
