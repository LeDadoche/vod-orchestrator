"""
Lightweight local Web UI server (100% Python stdlib ThreadingHTTPServer, zero heavy dependencies)
for VOD Orchestrator:
- Integrated mode (daemon thread spawned by orchestrateur.py) or standalone (`python web_ui.py`)
- Real-time monitoring: active recordings (size, bitrate, logs), active upload/OCR, upload queue,
  Post-Live waiting room, retries/failures, estimated YouTube quota + Pacific reset, disk space
- Real-time log streaming via SSE (`/api/logs/stream`)
- Streamer management (`streamers.json`) and hot-reloaded settings (`config.json`)
- Interactive OCR control with crop thumbnail preview, chapter editing, safe YouTube update
  (with JSON backup), `.chapters.txt` cache saving, screenshot testing, and OverFast map sync
"""

import io
import os
import re
import sys
import json
import math
import time
import uuid
import zlib
import struct
import base64
import shutil
import hmac
import ipaddress
import hashlib
import socket
import logging
from functools import lru_cache
from http.cookies import SimpleCookie
import argparse
import tempfile
import threading
from datetime import datetime, timezone
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse, parse_qs, unquote

from vod_common import (
    LectureJsonErreur,
    YouTubeQuotaTracker,
    ecrire_json_atomique,
    ecrire_texte_atomique,
    extraire_date_vod,
    lire_json_avec_secours,
    lire_web_ui_token_depuis_secrets,
    obtenir_espace_disque,
    resoudre_chemin_portable,
    resoudre_chemins_runtime,
    sanitiser_segment_chemin,
    valider_spec_cookies_browser,
    valider_url_proxy,
)
import cookie_health
from discord_notifier import DiscordNotifier, EVENEMENTS_DISCORD_DEFAUT
from pipeline_tracker import PipelineTracker
from process_runner import normaliser_progression_pipeline
from system_health import SystemMetricsCollector, HealthcheckPinger
import watcher_health

logger = logging.getLogger("OrchestrateurVOD.WebUI")

DIR_SCRIPT = os.path.dirname(os.path.abspath(__file__))
DIR_WEB_ASSETS = os.path.join(DIR_SCRIPT, "web_assets")
DIR_LOCALES = os.path.join(DIR_SCRIPT, "locales")
SUPPORTED_LOCALE_FILES = {"/locales/en.json": "en.json", "/locales/fr.json": "fr.json"}
MAX_JSON_BODY = 2 * 1024 * 1024
MAX_IMAGE_BODY = 16 * 1024 * 1024
MAX_BACKUP_BODY = 32 * 1024 * 1024

RE_NOM_STREAMER = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,39}$")
RE_ID_CHZZK_URL = re.compile(r"chzzk\.naver\.com/(?:live/)?([0-9a-fA-F]{16,64})")
RE_ID_TWITCH_URL = re.compile(r"twitch\.tv/([A-Za-z0-9_]{2,32})")
RE_PLAYLIST_URL = re.compile(r"[?&]list=([A-Za-z0-9_-]{8,64})")

CLES_CONFIG_EDITABLES = {
    "heures_attente_post_live": (float, 3.0),
    "max_rattrapage_par_cycle": (int, 2),
    "heures_intervalle_rattrapage": (float, 2.0),
    "nb_lives_a_conserver": (int, 2),
    "final_vods_max_go": (float, 0.0),
    "disque_seuil_min_go_rattrapage": (float, 15.0),
    "disque_seuil_min_go_live": (float, 5.0),
    "retention_logs_enregistrements_jours": (int, 14),
    "http_timeout_sec": (int, 20),
    "intervalle_surveillance_sec": (int, 60),
    "intervalle_queue_sec": (int, 30),
    "retry_failed_max_tentatives": (int, 5),
    "retry_quota_delai_minutes": (int, 60),
    "timezone_locale": (str, "Europe/Paris"),
    "twitch_recovery_activer_rattrapage_cache": (bool, True),
    "twitch_recovery_max_age_jours": (int, 5),
    "twitch_recovery_utiliser_cli_fallback": (bool, True),
    "twitch_unmute_vod": (bool, True),
    "twitch_recovery_max_workers": (int, 12),
    "auto_chapters_activer": (bool, True),
    "auto_chapters_uniquement_public": (bool, True),
    "auto_chapters_min_lignes": (int, 2),
    "auto_chapters_profil_live": (str, "auto_live"),
    "auto_sync_maps_demarrage": (bool, True),
    "auto_sync_maps_intervalle_jours": (float, 7.0),
    "backup_dir": (str, ""),
    "backup_keep": (int, 14),
    "youtube_quota_journalier": (int, 10000),
    "timeout_dl_global_sec": (int, 7200),
    "timeout_dl_inactivite_sec": (int, 300),
    "timeout_upload_global_sec": (int, 21600),
    "timeout_upload_inactivite_sec": (int, 600),
    "web_ui_activer": (bool, True),
    "web_ui_host": (str, "127.0.0.1"),
    "web_ui_port": (int, 8080),
    "yt_dlp_cookies_file": (str, ""),
    "yt_dlp_cookies_browser": (str, ""),
    "yt_dlp_proxy": (str, ""),
    "yt_dlp_delay_min_sec": (float, 15.0),
    "yt_dlp_delay_max_sec": (float, 45.0),
    "yt_dlp_pause_every_n": (int, 12),
    "yt_dlp_pause_min_sec": (float, 120.0),
    "yt_dlp_pause_max_sec": (float, 240.0),
    "discord_notifications_activer": (bool, True),
    "discord_notif_live_demarre": (bool, True),
    "discord_notif_upload_reussi": (bool, True),
    "discord_notif_alertes": (bool, True),
    "discord_notif_backup": (bool, False),
    "discord_username": (str, "VOD Orchestrator"),
    "discord_mention_alertes": (str, ""),
    "discord_allow_pytest_notifications": (bool, False),
    "healthchecks_intervalle_sec": (int, 300),
}

EXTENSIONS_VIDEO_AUTORISEES = (".mp4", ".mkv", ".ts", ".webm", ".mov")

# Wrong-token throttling, per client address (a valid session cookie is never throttled)
AUTH_ECHECS_MAX = 10
AUTH_ECHECS_FENETRE_SEC = 300

ENTETES_SECURITE = {
    # 'unsafe-inline' is required by the inline scripts and handlers of index.html
    "Content-Security-Policy": (
        "default-src 'self'; script-src 'self' 'unsafe-inline'; style-src 'self' 'unsafe-inline'; "
        "img-src 'self' data: blob:; connect-src 'self'; object-src 'none'; base-uri 'none'; "
        "form-action 'self'; frame-ancestors 'none'"
    ),
    "X-Content-Type-Options": "nosniff",
    "X-Frame-Options": "DENY",
    "Referrer-Policy": "no-referrer",
    "Cross-Origin-Resource-Policy": "same-origin",
}
MSG_SECRETS_REFUSES = (
    "Secrets are never exported or restored through the Web UI. Use sauvegarde_secrets.py (encrypted archive)."
)


def detecter_ip_lan_locale():
    """Determines the primary local IPv4 address (useful for displaying the LAN/WireGuard URL)."""
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
            s.connect(("10.255.255.255", 1))
            ip = s.getsockname()[0]
            if ip and not ip.startswith("127."):
                return ip
    except OSError:
        pass
    return ""


# ==============================================================================
# 1. STREAMER VALIDATION & NORMALIZATION
# ==============================================================================

def extraire_identifiant_chaine(valeur_brute, plateforme_actuelle=""):
    """
    Automatically extracts the clean channel ID/login and platform from a full CHZZK or Twitch URL.
    """
    s = str(valeur_brute or "").strip()
    ptf = str(plateforme_actuelle or "").strip().lower()

    m_chzzk = RE_ID_CHZZK_URL.search(s)
    if m_chzzk:
        return m_chzzk.group(1), "chzzk"

    m_twitch = RE_ID_TWITCH_URL.search(s)
    if m_twitch:
        return m_twitch.group(1).lower(), "twitch"

    return s.strip("/"), ptf


def normaliser_playlist_id(val):
    s = str(val or "").strip()
    if not s:
        return ""
    m = RE_PLAYLIST_URL.search(s)
    if m:
        return m.group(1)
    return s


def normaliser_et_valider_streamer(payload):
    """
    Validates and normalizes a streamer object from the Web UI form.
    Raises `ValueError` with an explicit message on invalid input.
    """
    if not isinstance(payload, dict):
        raise ValueError("Invalid JSON payload.")

    nom = str(payload.get("nom") or "").strip()
    if not RE_NOM_STREAMER.fullmatch(nom):
        raise ValueError(
            "Internal name must be 1–40 alphanumeric characters (letters, digits, _, -, .; no spaces)."
        )

    id_extrait, ptf = extraire_identifiant_chaine(
        payload.get("id_ou_url"),
        payload.get("plateforme"),
    )
    if ptf not in ("chzzk", "twitch"):
        raise ValueError("Platform must be 'chzzk' or 'twitch'.")
    if not id_extrait or any(c in id_extrait for c in (" ", "/", "\\", "..", "\n", "\r", ";")):
        raise ValueError("Invalid channel ID or login.")
    if ptf == "twitch":
        id_extrait = id_extrait.lower()

    nom_youtube = str(payload.get("nom_youtube") or nom).strip() or nom
    visibilite = str(payload.get("visibilite_youtube") or "unlisted").strip().lower()
    if visibilite not in ("public", "unlisted", "private"):
        raise ValueError("Invalid YouTube visibility (public, unlisted, or private).")

    auto_upload = bool(payload.get("auto_upload", True))
    auto_chapters = bool(payload.get("auto_chapters", visibilite == "public"))

    lang_ocr = str(payload.get("lang_ocr_chapitres") or "ko").strip()
    if lang_ocr not in ("ko", "fr_en"):
        raise ValueError("Invalid OCR language ('ko' or 'fr_en').")

    fmt_chap = str(payload.get("format_chapitres") or ("ko_en" if lang_ocr == "ko" else "en")).strip()
    if fmt_chap not in ("ko_en", "en", "fr_en"):
        raise ValueError("Invalid chapter format ('ko_en', 'en', or 'fr_en').")

    raw_pl = payload.get("playlist_ids", [])
    if isinstance(raw_pl, str):
        raw_pl = [morceau.strip() for morceau in re.split(r"[\n,;]+", raw_pl) if morceau.strip()]
    playlists = []
    for item in raw_pl:
        pid = normaliser_playlist_id(item)
        if pid and pid not in playlists:
            playlists.append(pid)

    description = str(payload.get("description_defaut") or "").replace("\r\n", "\n")

    return {
        "nom": nom,
        "nom_youtube": nom_youtube,
        "plateforme": ptf,
        "id_ou_url": id_extrait,
        "description_defaut": description,
        "visibilite_youtube": visibilite,
        "auto_upload": auto_upload,
        "playlist_ids": playlists,
        "auto_chapters": auto_chapters,
        "lang_ocr_chapitres": lang_ocr,
        "format_chapitres": fmt_chap,
    }


# ==============================================================================
# 2. OCR JOB & VISUAL PREVIEW MANAGER (SEQUENTIAL, 1 JOB AT A TIME)
# ==============================================================================

class OcrJobManager:
    """
    Runs YouTube/local OCR preview jobs in the background (1 job at a time to cap CPU usage)
    with PNG control thumbnail capture.
    """

    def __init__(
        self,
        dir_crops_base,
        chemin_maps,
        chemin_streamers,
        chemin_config=None,
        get_ocr_engine_cb=None,
        pipeline_tracker=None,
        on_pipeline_persist=None,
    ):
        self.dir_crops_base = dir_crops_base
        self.chemin_maps = chemin_maps
        self.chemin_streamers = chemin_streamers
        self.chemin_config = chemin_config
        self._get_ocr_engine_cb = get_ocr_engine_cb
        self.pipeline_tracker = pipeline_tracker
        self._on_pipeline_persist = on_pipeline_persist
        self._lock = threading.Lock()
        self._exec_lock = threading.Lock()
        self._jobs = {}
        self._ordre = []
        self._cache_moteurs_local = {}

    def _persister_pipeline(self):
        if self._on_pipeline_persist is not None:
            try:
                self._on_pipeline_persist()
            except Exception as e:
                logger.debug(f"[Web OCR] Pipeline persist skipped: {e}")

    def _nettoyer_vieux_dossiers_crops(self, garder=10):
        if not os.path.isdir(self.dir_crops_base):
            return
        dossiers = []
        for nom in os.listdir(self.dir_crops_base):
            if nom.startswith("web_"):
                p = os.path.join(self.dir_crops_base, nom)
                if os.path.isdir(p):
                    try:
                        dossiers.append((os.path.getmtime(p), p))
                    except OSError:
                        pass
        dossiers.sort(key=lambda x: x[0], reverse=True)
        for _, p in dossiers[garder:]:
            shutil.rmtree(p, ignore_errors=True)

    def _lister_crops_job(self, job_id, dossier_debug):
        if not dossier_debug or not os.path.isdir(dossier_debug):
            return []
        crops = []
        for f in sorted(os.listdir(dossier_debug)):
            if not f.lower().endswith((".png", ".jpg", ".jpeg")):
                continue
            crops.append({
                "filename": f,
                "url": f"/api/ocr/crops/{job_id}/{f}",
                "label": os.path.splitext(f)[0],
            })
        return crops

    def _obtenir_moteur_ocr(self, lang_ocr):
        if self._get_ocr_engine_cb is not None:
            return self._get_ocr_engine_cb(lang_ocr)
        from ow2_chapters import MoteurOCR
        if lang_ocr not in self._cache_moteurs_local:
            self._cache_moteurs_local[lang_ocr] = MoteurOCR(lang=lang_ocr)
        return self._cache_moteurs_local[lang_ocr]

    def _creer_job(self, kind, params):
        job_id = f"{datetime.now().strftime('%H%M%S')}_{uuid.uuid4().hex[:6]}"
        job = {
            "id": job_id,
            "kind": kind,
            "status": "queued",
            "phase": "queued",
            "created_at": datetime.now().isoformat(timespec="seconds"),
            "started_at": None,
            "finished_at": None,
            "params": params,
            "progress": {"pct": 0.0, "profil": "", "maps": 0, "appels_ocr": 0},
            "result": None,
            "error": "",
        }
        with self._lock:
            self._jobs[job_id] = job
            self._ordre.append(job_id)
            while len(self._ordre) > 25:
                vieux = self._ordre.pop(0)
                self._jobs.pop(vieux, None)
        return job_id

    def _maj_job(self, job_id, **champs):
        with self._lock:
            if job_id in self._jobs:
                self._jobs[job_id].update(champs)

    def lister_jobs(self):
        with self._lock:
            return [dict(self._jobs[jid]) for jid in reversed(self._ordre) if jid in self._jobs]

    def obtenir_job(self, job_id):
        with self._lock:
            j = self._jobs.get(job_id)
            return dict(j) if j else None

    def obtenir_chemin_crop_securise(self, job_id, filename):
        job_id_str = str(job_id or "")
        job_id_sur = sanitiser_segment_chemin(job_id_str, defaut="")
        fname_str = str(filename or "")
        fname_sur = os.path.basename(fname_str)
        if (
            not job_id_sur
            or job_id_sur != job_id_str
            or not fname_sur
            or fname_sur != fname_str
            or not fname_sur.lower().endswith((".png", ".jpg", ".jpeg"))
        ):
            return None
        base_abs = os.path.abspath(self.dir_crops_base)
        cible_abs = os.path.abspath(os.path.join(base_abs, f"web_{job_id_sur}", fname_sur))
        try:
            if os.path.commonpath([base_abs, cible_abs]) != base_abs:
                return None
        except ValueError:
            return None
        return cible_abs if os.path.isfile(cible_abs) else None

    def lancer_preview_youtube(
        self,
        video_url_ou_id,
        profil="auto",
        lang="auto",
        format_affichage="auto",
        quality=720,
        force_ocr=False,
        deep_scan_sec=0.0,
        capture_crops=True,
    ):
        import retro_chapitres
        video_id = retro_chapitres.extraire_video_id(video_url_ou_id)
        params = {
            "video_id": video_id,
            "profil": profil or "auto",
            "lang": lang or "auto",
            "format": format_affichage or "auto",
            "quality": int(quality or 720),
            "force_ocr": bool(force_ocr),
            "deep_scan_sec": float(deep_scan_sec or 0.0),
            "capture_crops": bool(capture_crops),
        }
        job_id = self._creer_job("youtube_preview", params)
        pl_jid = None
        if self.pipeline_tracker is not None:
            pl_jid = self.pipeline_tracker.create_job(
                kind="manual_ocr",
                streamer=video_id,
                plateforme="youtube",
                title=video_id,
                video_id=video_id,
                ocr_job_id=job_id,
                initial_step="fetch_local",
                initial_detail="Queued",
            )

        def _worker():
            active_pl_step = "fetch_local"
            with self._exec_lock:
                self._maj_job(
                    job_id,
                    status="running",
                    phase="Fetching YouTube metadata...",
                    started_at=datetime.now().isoformat(timespec="seconds"),
                )
                if self.pipeline_tracker is not None and pl_jid:
                    self.pipeline_tracker.start_step(pl_jid, "fetch_local", detail="Fetching YouTube metadata")
                dossier_tmp = None
                dossier_debug = os.path.join(self.dir_crops_base, f"web_{job_id}") if params["capture_crops"] else None
                try:
                    import ow2_chapters
                    youtube = retro_chapitres.creer_client_youtube()
                    item = retro_chapitres.recuperer_infos_video_yt(youtube, video_id)
                    snippet = item["snippet"]
                    titre = snippet.get("title", "")
                    desc_actuelle = snippet.get("description", "")
                    date_vod = extraire_date_vod(titre=titre, published_at=snippet.get("publishedAt", ""))
                    if self.pipeline_tracker is not None and pl_jid:
                        self.pipeline_tracker.update_meta(
                            pl_jid,
                            title=titre or video_id,
                            streamer=(titre[:36] if titre else video_id),
                            url_youtube=f"https://youtu.be/{video_id}",
                        )

                    if params["lang"] == "auto":
                        lang_ocr, fmt_auto = retro_chapitres.deviner_langue_et_format(titre)
                        fmt = fmt_auto if params["format"] == "auto" else params["format"]
                    else:
                        lang_ocr = params["lang"]
                        fmt = ("ko_en" if lang_ocr == "ko" else "en") if params["format"] == "auto" else params["format"]

                    lignes, bloc, stats = [], "", {}

                    if not params["force_ocr"]:
                        lignes_tr, bloc_tr, nb_trad = ow2_chapters.traduire_chapitres_existants(
                            desc_actuelle, format_affichage=fmt, chemin_maps=self.chemin_maps
                        )
                        if nb_trad > 0 and len(lignes_tr) >= 2:
                            lignes, bloc = lignes_tr, bloc_tr
                            stats = {
                                "mode": "translate_existing",
                                "maps_traduites": nb_trad,
                                "profil_utilise": "chapitres_existants",
                                "date_vod": date_vod,
                            }
                            if self.pipeline_tracker is not None and pl_jid:
                                self.pipeline_tracker.complete_step(pl_jid, "fetch_local", detail="Existing description")
                                active_pl_step = "ocr_scan"
                                self.pipeline_tracker.start_step(pl_jid, "ocr_scan", detail="Translating existing chapters")
                                self.pipeline_tracker.complete_step(pl_jid, "ocr_scan", detail=f"{len(lignes)} chapter(s) translated")

                    if not bloc:
                        self._maj_job(job_id, phase=f"Light YouTube download ({params['quality']}p)...")
                        if self.pipeline_tracker is not None and pl_jid:
                            self.pipeline_tracker.start_step(pl_jid, "fetch_local", detail=f"YouTube {params['quality']}p", auto_close_previous=False)
                        dossier_tmp = tempfile.mkdtemp(prefix=f"ow2_web_{video_id}_")

                        def _on_dl_prog(prog):
                            if self.pipeline_tracker is not None and pl_jid:
                                norm = normaliser_progression_pipeline(prog)
                                if norm:
                                    self.pipeline_tracker.update_progress(pl_jid, "fetch_local", **norm)

                        chemin_vid = retro_chapitres.telecharger_video_legere_yt(
                            video_id,
                            dossier_tmp,
                            quality=params["quality"],
                            chemin_config=self.chemin_config,
                            on_progress=_on_dl_prog,
                        )
                        self._maj_job(job_id, phase=f"OCR analysis ({lang_ocr}, profile={params['profil']}, date={date_vod or '?'})...")
                        if self.pipeline_tracker is not None and pl_jid:
                            sz_mo = round(os.path.getsize(chemin_vid) / (1024 * 1024), 1) if os.path.exists(chemin_vid) else 0.0
                            self.pipeline_tracker.complete_step(pl_jid, "fetch_local", detail=f"YouTube {params['quality']}p · {sz_mo:.1f} MB")
                            active_pl_step = "ocr_scan"
                            self.pipeline_tracker.start_step(pl_jid, "ocr_scan", detail=f"OCR ({lang_ocr})")

                        def _on_prog(info):
                            self._maj_job(
                                job_id,
                                phase=f"OCR analysis ({info.get('profil', '')}) — {info.get('pct', 0):.1f}%",
                                progress=info,
                            )
                            if self.pipeline_tracker is not None and pl_jid:
                                prof = info.get("profil", "")
                                maps_n = int(info.get("maps", 0) or 0)
                                self.pipeline_tracker.update_progress(
                                    pl_jid,
                                    "ocr_scan",
                                    percent=info.get("pct", 0.0),
                                    indeterminate=False,
                                    detail=f"{prof} · {maps_n} map(s)" if prof else f"{maps_n} map(s)",
                                )

                        moteur = self._obtenir_moteur_ocr(lang_ocr)
                        res = ow2_chapters.detecter_chapitres_video(
                            chemin_vid,
                            lang=lang_ocr,
                            format_affichage=fmt,
                            chemin_maps=self.chemin_maps,
                            dossier_debug=dossier_debug,
                            moteur_ocr=moteur,
                            afficher_progression=False,
                            profil_roi=params["profil"],
                            deep_scan_sec=params["deep_scan_sec"],
                            on_progress=_on_prog,
                            date_vod=date_vod,
                        )
                        lignes = res["lignes"]
                        bloc = res["bloc_texte"]
                        stats = res["stats"]
                        if self.pipeline_tracker is not None and pl_jid:
                            self.pipeline_tracker.complete_step(
                                pl_jid,
                                "ocr_scan",
                                detail=f"{len(lignes)} chapter(s)" + (f" · {stats.get('profil_utilise')}" if stats.get("profil_utilise") else ""),
                            )

                    nouvelle_desc, remplace = ow2_chapters.mettre_a_jour_description_chapitres(desc_actuelle, bloc)
                    crops = self._lister_crops_job(job_id, dossier_debug)
                    self._nettoyer_vieux_dossiers_crops(garder=10)
                    identique = (nouvelle_desc == desc_actuelle)

                    self._maj_job(
                        job_id,
                        status="done",
                        phase="Completed (preview ready)",
                        finished_at=datetime.now().isoformat(timespec="seconds"),
                        progress={"pct": 100.0, "profil": stats.get("profil_utilise", ""), "maps": len(lignes), "appels_ocr": stats.get("appels_ocr_total", stats.get("appels_ocr", 0))},
                        result={
                            "video_id": video_id,
                            "titre": titre,
                            "date_vod": date_vod,
                            "lang_ocr": lang_ocr,
                            "format": fmt,
                            "lignes": lignes,
                            "bloc_chapitres": bloc,
                            "description_actuelle": desc_actuelle,
                            "nouvelle_description": nouvelle_desc,
                            "remplace": remplace,
                            "identique": identique,
                            "snippet_original": snippet,
                            "stats": stats,
                            "crops": crops,
                        },
                    )
                    if self.pipeline_tracker is not None and pl_jid:
                        # Archive cleanly as preview_only / up_to_date (never leave zombie active jobs)
                        self.pipeline_tracker.skip_step(
                            pl_jid,
                            "apply_chapters",
                            detail="Already up to date" if identique else "Preview only",
                        )
                        self.pipeline_tracker.finish_job(
                            pl_jid,
                            status="done",
                            outcome="up_to_date" if identique else "preview_only",
                            detail=f"{len(lignes)} chapter(s)",
                        )
                        self._persister_pipeline()
                except Exception as e:
                    logger.error(f"[Web OCR] YouTube preview failed for {video_id}: {e}", exc_info=True)
                    self._maj_job(
                        job_id,
                        status="error",
                        phase="Error",
                        finished_at=datetime.now().isoformat(timespec="seconds"),
                        error=str(e),
                    )
                    if self.pipeline_tracker is not None and pl_jid:
                        self.pipeline_tracker.fail_step(pl_jid, active_pl_step, detail=str(e)[:120])
                        self.pipeline_tracker.finish_job(
                            pl_jid,
                            status="error",
                            outcome="error",
                            detail=str(e)[:120],
                            skip_remaining=True,
                        )
                        self._persister_pipeline()
                finally:
                    if dossier_tmp and os.path.isdir(dossier_tmp):
                        shutil.rmtree(dossier_tmp, ignore_errors=True)

        threading.Thread(target=_worker, name=f"WebOCR-{job_id}", daemon=True).start()
        return job_id

    def lancer_preview_local(
        self,
        chemin_video,
        profil="auto",
        lang="auto",
        format_affichage="auto",
        deep_scan_sec=0.0,
        capture_crops=True,
    ):
        chemin_abs = os.path.abspath(os.path.expanduser(str(chemin_video or "").strip()))
        if not os.path.isfile(chemin_abs):
            raise ValueError(f"Video file not found: {chemin_video}")
        if not chemin_abs.lower().endswith(EXTENSIONS_VIDEO_AUTORISEES):
            raise ValueError("Unsupported video format (accepted: .mp4, .mkv, .ts, .webm, .mov).")

        params = {
            "chemin_video": chemin_abs,
            "nom_fichier": os.path.basename(chemin_abs),
            "profil": profil or "auto",
            "lang": lang or "auto",
            "format": format_affichage or "auto",
            "deep_scan_sec": float(deep_scan_sec or 0.0),
            "capture_crops": bool(capture_crops),
        }
        job_id = self._creer_job("local_preview", params)
        pl_jid = None
        if self.pipeline_tracker is not None:
            pl_jid = self.pipeline_tracker.create_job(
                kind="manual_ocr",
                streamer=params["nom_fichier"][:36],
                plateforme="local",
                title=params["nom_fichier"],
                filename=params["nom_fichier"],
                ocr_job_id=job_id,
                source_path=chemin_abs,
                initial_step="fetch_local",
                initial_detail="Queued",
            )

        def _worker():
            with self._exec_lock:
                self._maj_job(
                    job_id,
                    status="running",
                    phase="Initializing OCR...",
                    started_at=datetime.now().isoformat(timespec="seconds"),
                )
                dossier_debug = os.path.join(self.dir_crops_base, f"web_{job_id}") if params["capture_crops"] else None
                try:
                    import ow2_chapters
                    from vod_common import deviner_config_chapitres_depuis_titre

                    if self.pipeline_tracker is not None and pl_jid:
                        sz_mo = round(os.path.getsize(chemin_abs) / (1024 * 1024), 1) if os.path.exists(chemin_abs) else 0.0
                        self.pipeline_tracker.complete_step(pl_jid, "fetch_local", detail=f"Local · {sz_mo:.1f} MB")

                    if params["lang"] == "auto":
                        lang_ocr, fmt_auto = deviner_config_chapitres_depuis_titre(
                            params["nom_fichier"], self.chemin_streamers
                        )
                        fmt = fmt_auto if params["format"] == "auto" else params["format"]
                    else:
                        lang_ocr = params["lang"]
                        fmt = ("ko_en" if lang_ocr == "ko" else "en") if params["format"] == "auto" else params["format"]

                    if self.pipeline_tracker is not None and pl_jid:
                        self.pipeline_tracker.start_step(pl_jid, "ocr_scan", detail=f"OCR ({lang_ocr})")

                    def _on_prog(info):
                        self._maj_job(
                            job_id,
                            phase=f"OCR analysis ({info.get('profil', '')}) — {info.get('pct', 0):.1f}%",
                            progress=info,
                        )
                        if self.pipeline_tracker is not None and pl_jid:
                            prof = info.get("profil", "")
                            maps_n = int(info.get("maps", 0) or 0)
                            self.pipeline_tracker.update_progress(
                                pl_jid,
                                "ocr_scan",
                                percent=info.get("pct", 0.0),
                                indeterminate=False,
                                detail=f"{prof} · {maps_n} map(s)" if prof else f"{maps_n} map(s)",
                            )

                    date_vod = extraire_date_vod(nom_fichier=params["nom_fichier"])

                    moteur = self._obtenir_moteur_ocr(lang_ocr)
                    res = ow2_chapters.detecter_chapitres_video(
                        chemin_abs,
                        lang=lang_ocr,
                        format_affichage=fmt,
                        chemin_maps=self.chemin_maps,
                        dossier_debug=dossier_debug,
                        moteur_ocr=moteur,
                        afficher_progression=False,
                        profil_roi=params["profil"],
                        deep_scan_sec=params["deep_scan_sec"],
                        on_progress=_on_prog,
                        date_vod=date_vod,
                    )
                    crops = self._lister_crops_job(job_id, dossier_debug)
                    self._nettoyer_vieux_dossiers_crops(garder=10)

                    self._maj_job(
                        job_id,
                        status="done",
                        phase="Completed (preview ready)",
                        finished_at=datetime.now().isoformat(timespec="seconds"),
                        progress={
                            "pct": 100.0,
                            "profil": res["stats"].get("profil_utilise", ""),
                            "maps": len(res["lignes"]),
                            "appels_ocr": res["stats"].get("appels_ocr_total", res["stats"].get("appels_ocr", 0)),
                        },
                        result={
                            "chemin_video": chemin_abs,
                            "nom_fichier": params["nom_fichier"],
                            "date_vod": date_vod,
                            "lang_ocr": lang_ocr,
                            "format": fmt,
                            "lignes": res["lignes"],
                            "bloc_chapitres": res["bloc_texte"],
                            "stats": res["stats"],
                            "crops": crops,
                        },
                    )
                    if self.pipeline_tracker is not None and pl_jid:
                        self.pipeline_tracker.complete_step(
                            pl_jid,
                            "ocr_scan",
                            detail=f"{len(res['lignes'])} chapter(s)" + (f" · {res['stats'].get('profil_utilise')}" if res["stats"].get("profil_utilise") else ""),
                        )
                        self.pipeline_tracker.skip_step(pl_jid, "apply_chapters", detail="Preview only")
                        self.pipeline_tracker.finish_job(
                            pl_jid,
                            status="done",
                            outcome="preview_only",
                            detail=f"{len(res['lignes'])} chapter(s)",
                        )
                        self._persister_pipeline()
                except Exception as e:
                    logger.error(f"[Web OCR] Local preview failed for {chemin_abs}: {e}", exc_info=True)
                    self._maj_job(
                        job_id,
                        status="error",
                        phase="Error",
                        finished_at=datetime.now().isoformat(timespec="seconds"),
                        error=str(e),
                    )
                    if self.pipeline_tracker is not None and pl_jid:
                        self.pipeline_tracker.fail_step(pl_jid, "ocr_scan", detail=str(e)[:120])
                        self.pipeline_tracker.finish_job(
                            pl_jid,
                            status="error",
                            outcome="error",
                            detail=str(e)[:120],
                            skip_remaining=True,
                        )
                        self._persister_pipeline()

        threading.Thread(target=_worker, name=f"WebOCR-{job_id}", daemon=True).start()
        return job_id

    def tester_image_unique(self, image_bytes, filename="capture.png", profil="auto", lang="ko", format_affichage="ko_en"):
        """Immediately analyzes an uploaded screenshot and returns the base64 crop and OCR result."""
        import ow2_chapters
        ext = os.path.splitext(filename or "capture.png")[1].lower()
        if ext not in (".png", ".jpg", ".jpeg", ".webp", ".bmp"):
            ext = ".png"

        dossier_tmp = tempfile.mkdtemp(prefix="ow2_imgtest_")
        try:
            chemin_img = os.path.join(dossier_tmp, f"input{ext}")
            with open(chemin_img, "wb") as f:
                f.write(image_bytes)

            with self._exec_lock:
                res = ow2_chapters.analyser_image_unique(
                    chemin_img,
                    lang=lang if lang in ("ko", "fr_en") else "ko",
                    format_affichage=format_affichage if format_affichage in ("ko_en", "en", "fr_en") else "ko_en",
                    chemin_maps=self.chemin_maps,
                    dossier_debug=dossier_tmp,
                    profil_roi=profil or "auto",
                )

            crop_b64 = ""
            for f in os.listdir(dossier_tmp):
                if f.endswith("_crop.png"):
                    with open(os.path.join(dossier_tmp, f), "rb") as cf:
                        crop_b64 = "data:image/png;base64," + base64.b64encode(cf.read()).decode("ascii")
                    break

            res["crop_data_url"] = crop_b64
            res.pop("image", None)
            return res
        finally:
            shutil.rmtree(dossier_tmp, ignore_errors=True)


# ==============================================================================
# 3. SHARED CONTEXT (INTEGRATED ORCHESTRATOR OR STANDALONE MODE)
# ==============================================================================

class WebUIContext:
    def __init__(self, orchestrateur_mod=None, auth_token=""):
        self.orch = orchestrateur_mod
        self.stop_event = threading.Event()
        self.chemins = resoudre_chemins_runtime(DIR_SCRIPT)

        if self.orch is not None:
            self.fichier_config = self.orch.FICHIER_CONFIG
            self.fichier_secrets = self.orch.FICHIER_SECRETS
            self.fichier_streamers = self.orch.FICHIER_STREAMERS
            self.fichier_maps = self.orch.FICHIER_MAPS_OW2
            self.fichier_state = self.orch.FICHIER_STATE
            self.fichier_historique = self.orch.FICHIER_HISTORIQUE
            self.fichier_vods_ignorees = self.orch.FICHIER_VODS_IGNOREES
            self.fichier_vod_catalog = self.orch.FICHIER_VOD_CATALOG
            self.fichier_quota = self.orch.FICHIER_QUOTA
            self.dir_logs = self.orch.DIR_LOGS
            self.dir_rec_logs = self.orch.DIR_REC_LOGS
            self.base_dir = self.orch.BASE_DIR
            self.dir_queue = self.orch.DIR_QUEUE
            self.dir_failed = self.orch.DIR_FAILED
            self.dir_final = self.orch.DIR_FINAL
            self.quota_tracker = self.orch.quota_tracker
            self.discord_notifier = self.orch.discord_notifier
            self.system_health = self.orch.system_health
            self.healthcheck_pinger = self.orch.healthcheck_pinger
            self._owns_health = False
        else:
            self.fichier_config = self.chemins["fichier_config"]
            self.fichier_secrets = self.chemins["fichier_secrets"]
            self.fichier_streamers = self.chemins["fichier_streamers"]
            self.fichier_maps = self.chemins["fichier_maps"]
            self.fichier_state = self.chemins["fichier_state"]
            self.fichier_historique = self.chemins["fichier_historique"]
            self.fichier_vods_ignorees = self.chemins["fichier_vods_ignorees"]
            self.fichier_vod_catalog = self.chemins["fichier_vod_catalog"]
            self.fichier_quota = self.chemins["fichier_quota"]
            self.dir_logs = self.chemins["dir_logs"]
            self.dir_rec_logs = os.path.join(self.dir_logs, "enregistrements")
            cfg = self.lire_config()
            defaut_base = os.path.join(os.path.expanduser("~"), "Videos", "Recordings") if os.name == "nt" else os.path.expanduser("~/vod_recordings")
            self.base_dir = resoudre_chemin_portable(cfg.get("base_dir"), defaut_base, env_var="ORCH_DATA_DIR", nom_param="base_dir")
            self.dir_queue = os.path.join(self.base_dir, "upload_queue")
            self.dir_failed = os.path.join(self.base_dir, "failed_uploads")
            self.dir_final = os.path.join(self.base_dir, "final_vods")
            self.quota_tracker = YouTubeQuotaTracker(
                self.fichier_quota,
                limite_journaliere=int(cfg.get("youtube_quota_journalier", 10000)),
            )
            self.discord_notifier = DiscordNotifier(self.fichier_secrets)
            self.discord_notifier.configurer_options(cfg)
            self.system_health = SystemMetricsCollector(self.base_dir, intervalle_sec=5.0, maxlen=720)
            self.healthcheck_pinger = HealthcheckPinger(
                self.fichier_secrets,
                intervalle_sec=int(cfg.get("healthchecks_intervalle_sec", 300)),
            )
            self._owns_health = True

        # Auth priority: explicit arg -> ORCH_WEB_TOKEN env var -> secrets.json["web_ui_token"]
        # If secrets.json exists but cannot be read, a token may be configured: fail closed (every request gets 503).
        self.auth_verrouillee = False
        self.auth_token = str(auth_token or "").strip() or os.environ.get("ORCH_WEB_TOKEN", "").strip()
        if not self.auth_token:
            try:
                self.auth_token = lire_web_ui_token_depuis_secrets(self.fichier_secrets)
            except LectureJsonErreur as e:
                self.auth_verrouillee = True
                logger.error(
                    f"[Web UI] {e}: access locked. Fix secrets.json (or set ORCH_WEB_TOKEN), then restart."
                )

        self._echecs_auth = {}
        self._lock_echecs_auth = threading.Lock()

        # Ephemeral debug crops stored under base_dir (compatible with Linux ProtectSystem=strict)
        self.dir_debug_crops = os.path.join(self.base_dir, "debug_crops")
        self.dir_state = os.path.dirname(os.path.abspath(self.fichier_state))
        self.dir_config = os.path.dirname(os.path.abspath(self.fichier_config))
        self.dir_secrets = os.path.dirname(os.path.abspath(self.fichier_secrets))

        def _get_ocr_engine(lang_ocr):
            if self.orch is not None and getattr(self.orch, "CHAPITRES_DISPONIBLES", False):
                with self.orch._lock_ocr:
                    if lang_ocr not in self.orch._cache_moteurs_ocr:
                        self.orch._cache_moteurs_ocr[lang_ocr] = self.orch.MoteurOCR(lang=lang_ocr)
                    return self.orch._cache_moteurs_ocr[lang_ocr]
            from ow2_chapters import MoteurOCR
            return MoteurOCR(lang=lang_ocr)

        if self.orch is not None and hasattr(self.orch, "pipeline_tracker"):
            self.pipeline_tracker = self.orch.pipeline_tracker
            self._persist_pipeline_cb = getattr(self.orch, "sauvegarder_etat", None)
        else:
            self.pipeline_tracker = PipelineTracker()
            try:
                etat_init, _ = lire_json_avec_secours(self.fichier_state, autoriser_backup=True, type_attendu=dict)
                if isinstance(etat_init, dict):
                    self.pipeline_tracker.load_history_from_state(etat_init.get("pipeline_history", []))
            except Exception:
                pass
            self._persist_pipeline_cb = None

        self.ocr_jobs = OcrJobManager(
            dir_crops_base=self.dir_debug_crops,
            chemin_maps=self.fichier_maps,
            chemin_streamers=self.fichier_streamers,
            chemin_config=self.fichier_config,
            get_ocr_engine_cb=_get_ocr_engine,
            pipeline_tracker=self.pipeline_tracker,
            on_pipeline_persist=self._persist_pipeline_cb,
        )

    def auth_bloquee(self, ip):
        """True while this address has too many recent wrong tokens."""
        with self._lock_echecs_auth:
            nb, debut = self._echecs_auth.get(ip, (0, 0.0))
            return nb >= AUTH_ECHECS_MAX and time.monotonic() - debut < AUTH_ECHECS_FENETRE_SEC

    def noter_echec_auth(self, ip):
        maintenant = time.monotonic()
        with self._lock_echecs_auth:
            self._echecs_auth = {
                k: v for k, v in self._echecs_auth.items() if maintenant - v[1] < AUTH_ECHECS_FENETRE_SEC
            }
            nb, debut = self._echecs_auth.get(ip, (0, maintenant))
            nb += 1
            # The window restarts when the limit is reached: full-length block
            self._echecs_auth[ip] = (nb, maintenant if nb == AUTH_ECHECS_MAX else debut)
        if nb == AUTH_ECHECS_MAX:
            logger.warning(
                f"[Web UI] {nb} wrong access tokens from {ip}: refused for {AUTH_ECHECS_FENETRE_SEC // 60} minutes."
            )

    def oublier_echecs_auth(self, ip):
        with self._lock_echecs_auth:
            self._echecs_auth.pop(ip, None)

    def persister_pipeline_si_possible(self):
        if self._persist_pipeline_cb is not None:
            try:
                self._persist_pipeline_cb()
            except Exception as e:
                logger.debug(f"[Web UI] Pipeline persist failed: {e}")

    def obtenir_snapshot_pipeline(self):
        return self.pipeline_tracker.export_snapshot()

    def lire_config(self):
        cfg = {cle: defaut for cle, (_t, defaut) in CLES_CONFIG_EDITABLES.items()}
        try:
            data, _ = lire_json_avec_secours(self.fichier_config, autoriser_backup=True, type_attendu=dict)
            if isinstance(data, dict):
                cfg.update(data)
        except Exception:
            pass
        return cfg

    def lire_streamers(self):
        try:
            data, _ = lire_json_avec_secours(self.fichier_streamers, autoriser_backup=True, type_attendu=dict)
            if isinstance(data, dict) and isinstance(data.get("streamers"), list):
                return list(data["streamers"])
        except Exception:
            pass
        return []

    def ecrire_streamers(self, liste):
        ecrire_json_atomique(self.fichier_streamers, {"streamers": liste}, garder_backup=True)

    def obtenir_statut(self):
        if self.orch is not None:
            snap = self.orch.obtenir_snapshot_statut()
        else:
            maintenant = time.time()
            try:
                etat, _ = lire_json_avec_secours(self.fichier_state, autoriser_backup=True, type_attendu=dict)
                etat = etat or {}
            except Exception:
                etat = {}
            queue_files = []
            if os.path.isdir(self.dir_queue):
                for f in sorted(os.listdir(self.dir_queue)):
                    if f.endswith(".mp4"):
                        p = os.path.join(self.dir_queue, f)
                        taille = os.path.getsize(p) if os.path.exists(p) else 0
                        queue_files.append({
                            "fichier": f,
                            "taille_mo": round(taille / (1024 * 1024), 1),
                            "a_cache_chapitres": os.path.isfile(f"{p.rsplit('.', 1)[0]}.chapters.txt"),
                        })
            snap = {
                "timestamp": maintenant,
                "mode_daemon": False,
                "pid": os.getpid(),
                "os": sys.platform,
                "uploads_en_pause": bool(etat.get("uploads_en_pause", False)),
                "feux_rouges": [],
                "enregistrements_actifs": etat.get("enregistrements_actifs", {}),
                "upload_actif": None,
                "telechargements_actifs": {},
                "en_attente_vod": etat.get("en_attente_vod", []),
                "upload_queue": queue_files,
                "failed_retries": etat.get("failed_retries", {}),
                "derniers_uploads": etat.get("derniers_uploads", []),
                "quota_youtube": self.quota_tracker.obtenir_resume(maintenant=maintenant),
                "espace_disque": obtenir_espace_disque(self.base_dir),
                "sous_processus_actifs": [],
                "pipeline_jobs": self.pipeline_tracker.export_snapshot(now=maintenant),
            }
        if "pipeline_jobs" not in snap:
            snap["pipeline_jobs"] = self.pipeline_tracker.export_snapshot()
        snap["ocr_jobs"] = self.ocr_jobs.lister_jobs()[:10]
        if "maps_sans_ko" not in snap:
            try:
                import ow2_chapters
                snap["maps_sans_ko"] = ow2_chapters.lister_maps_sans_traduction_ko(self.fichier_maps)
            except Exception:
                snap["maps_sans_ko"] = []
        snap["dernier_backup"] = self.lire_dernier_backup()
        if "mode_drain" not in snap:
            snap["mode_drain"] = False
            snap["drain_pret"] = False
        if "discord" not in snap:
            snap["discord"] = self.discord_notifier.statut_configuration()
        if "auth_sante" not in snap:
            snap["auth_sante"] = self.diagnostiquer_sante_auth()
        return snap

    def lire_vods_ignorees(self):
        if self.orch is not None:
            return self.orch.lire_vods_ignorees()
        try:
            data, _ = lire_json_avec_secours(self.fichier_vods_ignorees, autoriser_backup=True, type_attendu=dict)
            return dict(data) if isinstance(data, dict) else {}
        except Exception:
            return {}

    def definir_vod_ignoree(self, vod_id, ignorer=True, meta=None):
        if self.orch is not None:
            return self.orch.definir_vod_ignoree(vod_id, ignorer=ignorer, meta=meta)
        vid = str(vod_id or "").strip()
        if not vid:
            raise ValueError("Missing VOD identifier.")
        courant = self.lire_vods_ignorees()
        info = dict(meta or {})
        if ignorer:
            courant[vid] = {
                "vod_id": vid,
                "alt_ids": list(info.get("alt_ids") or []),
                "cle_unique": str(info.get("cle_unique") or ""),
                "titre": str(info.get("titre") or info.get("title") or "")[:200],
                "url": str(info.get("url") or ""),
                "raison": str(info.get("raison") or "skip_manuel"),
                "date_skip": datetime.now().isoformat(timespec="seconds"),
            }
        else:
            courant.pop(vid, None)
        ecrire_json_atomique(self.fichier_vods_ignorees, courant, garder_backup=True)
        return courant

    def lire_dernier_backup(self):
        chemin_stat = os.path.join(self.dir_state, "last_backup.json")
        if not os.path.isfile(chemin_stat):
            return None
        try:
            data, _ = lire_json_avec_secours(chemin_stat, autoriser_backup=False, type_attendu=dict)
            return data if isinstance(data, dict) else None
        except Exception:
            return None

    def construire_chemins_backup(self):
        return {
            "dir_config": self.dir_config,
            "dir_state": self.dir_state,
            "dir_secrets": self.dir_secrets,
            "dir_backups": os.path.join(self.dir_state, "backups_descriptions"),
            "fichier_config": self.fichier_config,
            "fichier_streamers": self.fichier_streamers,
            "fichier_maps": self.fichier_maps,
            "fichier_historique": self.fichier_historique,
            "fichier_vods_ignorees": self.fichier_vods_ignorees,
            "fichier_vod_catalog": self.fichier_vod_catalog,
            "fichier_state": self.fichier_state,
            "fichier_quota": self.fichier_quota,
            "fichier_secrets": self.fichier_secrets,
            "fichier_client_secrets": os.path.join(self.dir_secrets, "client_secrets.json"),
            "fichier_yt_uploader_token": os.path.join(self.dir_secrets, "request.token"),
            "fichier_yt_chapters_token": os.path.join(self.dir_secrets, "yt_chapters_token.json"),
        }

    def resoudre_chemin_cookies(self):
        """Resolves the configured yt_cookies.txt path (without reading secret contents)."""
        cfg = self.lire_config()
        cf = str(cfg.get("yt_dlp_cookies_file") or "").strip()
        if cf:
            return cf if os.path.isabs(cf) else os.path.join(self.dir_config, cf)
        for cand in (
            os.path.join(self.dir_secrets, "yt_cookies.txt"),
            os.path.join(self.dir_config, "yt_cookies.txt"),
        ):
            if os.path.isfile(cand):
                return cand
        return os.path.join(self.dir_config, "yt_cookies.txt")

    def resoudre_proxy_ytdlp(self):
        """
        Resolves yt-dlp proxy URL from config.json with fallback to ORCH_YTDLP_PROXY.
        Returned as configured: `cookie_health.tester_sonde` validates it and blocks the probe if invalid.
        """
        cfg = self.lire_config()
        return str(cfg.get("yt_dlp_proxy") or "").strip() or os.environ.get("ORCH_YTDLP_PROXY", "").strip()

    def _planifier_sonde_cookies(self, p_cookies):
        """Runs the cached (12h) real yt-dlp probe in the background (never blocks the API)."""
        if not cookie_health.SONDE_AUTO or getattr(self, "_sonde_cookies_en_cours", False):
            return
        s = cookie_health.lire_etat(p_cookies).get("sonde") or {}
        if s and (time.time() - float(s.get("ts", 0))) < cookie_health.SONDE_INTERVALLE_SEC:
            return
        self._sonde_cookies_en_cours = True
        proxy = self.resoudre_proxy_ytdlp()

        def _t():
            try:
                cookie_health.tester_sonde(p_cookies, notifier=self.discord_notifier, proxy=proxy)
            finally:
                self._sonde_cookies_en_cours = False

        threading.Thread(target=_t, name="CookiesProbe", daemon=True).start()

    def tester_cookies_ytdlp(self):
        """"Test" action: forces the real probe now and returns the refreshed cookie health item."""
        p = self.resoudre_chemin_cookies()
        if not os.path.isfile(p):
            return {"ok": False, "message": "yt_cookies.txt missing."}
        proxy = self.resoudre_proxy_ytdlp()
        sonde = cookie_health.tester_sonde(p, force=True, notifier=self.discord_notifier, proxy=proxy)
        item = next((i for i in self.diagnostiquer_sante_auth()["items"] if i["id"] == "yt_cookies"), {})
        detail = str(sonde.get("detail") or "")
        return {"ok": sonde.get("resultat") == "ok", "sonde": sonde, "detail": detail, "item": item}

    def diagnostiquer_sante_auth(self):
        """
        Returns health metadata (presence, age, expiry — NEVER secret values)
        for yt-dlp cookies, YouTube OAuth tokens, and client_secrets.json.
        """
        maintenant = time.time()
        ch = self.construire_chemins_backup()
        items = []

        def _age_jours(chemin):
            try:
                return round(max(0.0, (maintenant - os.path.getmtime(chemin)) / 86400.0), 1)
            except OSError:
                return None

        # 1. yt-dlp cookies
        p_cookies = self.resoudre_chemin_cookies()
        if os.path.isfile(p_cookies):
            age_c = _age_jours(p_cookies)
            cfg_h = self.lire_config()
            try:
                age_seuil = float(cfg_h.get("yt_cookies_age_alert_days") or cookie_health.AGE_ALERTE_JOURS_DEFAUT)
            except (TypeError, ValueError):
                age_seuil = float(cookie_health.AGE_ALERTE_JOURS_DEFAUT)
            ev_c = cookie_health.evaluer(p_cookies, age_alerte_jours=age_seuil)
            nb_c = ev_c["nb_cookies"]
            niveau_c = ev_c["niveau"]
            st_c = {"ok": "ok", "soon": "warn"}.get(niveau_c, "err")
            det_parts = [f"{nb_c} cookie(s)"]
            if age_c is not None:
                det_parts.append(f"updated {age_c:.0f}d ago")
            if ev_c["jours_restants"] is not None:
                if ev_c["jours_restants"] <= 0:
                    det_parts.append("expired")
                else:
                    det_parts.append(f"expires in {ev_c['jours_restants']:.0f}d")
            if niveau_c != "ok":
                det_parts.append(f"{niveau_c} ({ev_c['raison']})")
            sonde_res = (ev_c["sonde"] or {}).get("resultat")
            if sonde_res == "invalid":
                det_parts.append("probe failed")
            elif sonde_res == "unknown":
                det_parts.append("probe inconclusive")
            det_c = " · ".join(det_parts)
            self._planifier_sonde_cookies(p_cookies)
            # One alert per tier (soon / expired), reset when the file changes
            cookie_health.alerter_si_necessaire(
                p_cookies, self.discord_notifier, age_alerte_jours=age_seuil)
            items.append({
                "id": "yt_cookies",
                "nom": "yt-dlp cookies",
                "fichier": os.path.basename(p_cookies),
                "present": True,
                "age_jours": age_c,
                "nb_cookies": nb_c,
                "statut": st_c,
                "detail": det_c,
                "cookie_niveau": niveau_c,
                "cookie_raison": ev_c["raison"],
                "jours_restants": ev_c["jours_restants"],
                "auth_presents": ev_c["auth_presents"],
                "sonde": ev_c["sonde"],
            })
        else:
            items.append({
                "id": "yt_cookies",
                "nom": "yt-dlp cookies",
                "fichier": os.path.basename(p_cookies),
                "present": False,
                "age_jours": None,
                "nb_cookies": 0,
                "statut": "absent",
                "detail": "Missing (import yt_cookies.txt in Configuration)",
            })

        # 2 & 3. OAuth tokens (youtubeuploader & retro_chapitres)
        for tid, nom_tok, chemin_tok in (
            ("yt_uploader_token", "youtubeuploader OAuth", ch["fichier_yt_uploader_token"]),
            ("yt_chapters_token", "retro_chapitres OAuth", ch["fichier_yt_chapters_token"]),
        ):
            if os.path.isfile(chemin_tok):
                age_t = _age_jours(chemin_tok)
                has_refresh = None
                est_expire = False
                try:
                    with open(chemin_tok, "r", encoding="utf-8", errors="replace") as f:
                        d_tok = json.load(f)
                    if isinstance(d_tok, dict):
                        has_refresh = bool(d_tok.get("refresh_token"))
                        exp_str = str(d_tok.get("expiry") or "").strip()
                        if exp_str:
                            exp_dt = datetime.fromisoformat(exp_str.replace("Z", "+00:00"))
                            if exp_dt.tzinfo is None:
                                exp_dt = exp_dt.replace(tzinfo=timezone.utc)
                            est_expire = exp_dt.timestamp() < maintenant
                except Exception:
                    pass
                if has_refresh is True:
                    st_t = "ok"
                    det_t = f"Active refresh token · updated {age_t:.0f}d ago" if age_t is not None else "Active refresh token"
                elif est_expire and has_refresh is False:
                    st_t = "err"
                    det_t = "Expired without refresh_token"
                else:
                    st_t = "ok"
                    det_t = f"Present · updated {age_t:.0f}d ago" if age_t is not None else "Present"
                items.append({
                    "id": tid,
                    "nom": nom_tok,
                    "fichier": os.path.basename(chemin_tok),
                    "present": True,
                    "age_jours": age_t,
                    "has_refresh": has_refresh,
                    "expired": est_expire,
                    "statut": st_t,
                    "detail": det_t,
                })
            else:
                items.append({
                    "id": tid,
                    "nom": nom_tok,
                    "fichier": os.path.basename(chemin_tok),
                    "present": False,
                    "age_jours": None,
                    "has_refresh": None,
                    "expired": False,
                    "statut": "absent",
                    "detail": "Token missing",
                })

        # 4. client_secrets.json
        p_cs = ch["fichier_client_secrets"]
        items.append({
            "id": "client_secrets",
            "nom": "Google OAuth client",
            "fichier": os.path.basename(p_cs),
            "present": os.path.isfile(p_cs),
            "age_jours": _age_jours(p_cs) if os.path.isfile(p_cs) else None,
            "statut": "ok" if os.path.isfile(p_cs) else "absent",
            "detail": "Present" if os.path.isfile(p_cs) else "Missing",
        })

        return {"items": items, "checked_at": datetime.now().isoformat(timespec="seconds")}

    def importer_cookies_ytdlp(self, content_text, filename="yt_cookies.txt"):
        """Validates a Netscape `yt_cookies.txt` file, writes it atomically (0600), and updates config.json if empty."""
        texte = str(content_text or "").lstrip("\ufeff")
        if not texte.strip():
            raise ValueError("Cookies file is empty.")
        lignes_valides = 0
        domaines_yt = 0
        for lig in texte.splitlines():
            s = lig.strip()
            if not s or s.startswith("#"):
                continue
            cols = s.split("\t")
            if len(cols) >= 7:
                lignes_valides += 1
                dom = cols[0].lower()
                if "youtube.com" in dom or "google.com" in dom:
                    domaines_yt += 1
        if lignes_valides == 0:
            raise ValueError(
                "Invalid Netscape format: no valid cookie line detected (export in Netscape cookies.txt format)."
            )

        cfg = self.lire_config()
        cf_actuel = str(cfg.get("yt_dlp_cookies_file") or "").strip()
        if cf_actuel:
            chemin_cible = cf_actuel if os.path.isabs(cf_actuel) else os.path.join(self.dir_config, cf_actuel)
        else:
            chemin_cible = os.path.join(self.dir_config, "yt_cookies.txt")
            cfg["yt_dlp_cookies_file"] = "yt_cookies.txt"
            ecrire_json_atomique(self.fichier_config, cfg, garder_backup=True)
        if not chemin_cible.lower().endswith(".txt"):
            raise ValueError("The configured cookies file must be a .txt file.")

        ecrire_texte_atomique(chemin_cible, texte if texte.endswith("\n") else texte + "\n", permissions=0o600)
        if self.orch is not None:
            self.orch.recharger_parametres_config()

        taille_ko = round(os.path.getsize(chemin_cible) / 1024.0, 1)
        logger.info(
            f"[Web UI] yt-dlp cookies imported: {os.path.basename(chemin_cible)} "
            f"({lignes_valides} cookies, {domaines_yt} YouTube/Google)"
        )
        return {
            "ok": True,
            "fichier": os.path.basename(chemin_cible),
            "nb_cookies": lignes_valides,
            "nb_cookies_youtube": domaines_yt,
            "taille_ko": taille_ko,
            "auth_sante": self.diagnostiquer_sante_auth(),
        }

    def lister_historique(self, q="", source="all", limit=200):
        """Returns archived VOD history (`historique_vods.json`), newest first."""
        if self.orch is not None:
            ids = list(self.orch.lire_historique())
        else:
            try:
                data, _ = lire_json_avec_secours(self.fichier_historique, autoriser_backup=True, type_attendu=list)
                ids = list(data) if isinstance(data, list) else []
            except Exception:
                ids = []

        q_low = str(q or "").strip().lower()
        src_filtre = str(source or "all").strip().lower()
        lim = max(1, min(int(limit or 200), 1000))

        compteurs = {"chzzk": 0, "twitch": 0, "twitch_hidden": 0, "autre": 0}
        resultats = []
        total = len(ids)

        for idx_rev, raw_id in enumerate(reversed(ids)):
            vid = str(raw_id or "").strip()
            if not vid:
                continue
            if vid.startswith("twitch_stream_"):
                src = "twitch_hidden"
            elif vid.startswith("chzzk_") or (vid.isdigit() and len(vid) <= 8):
                src = "chzzk"
            elif vid.startswith("twitch_") or (vid.isdigit() and len(vid) >= 9):
                src = "twitch"
            else:
                src = "autre"
            compteurs[src] += 1

            if src_filtre != "all" and src != src_filtre:
                continue
            if q_low and q_low not in vid.lower():
                continue
            if len(resultats) < lim:
                resultats.append({
                    "vod_id": vid,
                    "source": src,
                    "position": total - idx_rev,
                })

        return {
            "total": total,
            "correspondances": len(resultats),
            "par_source": compteurs,
            "items": resultats,
        }

    def retirer_de_historique(self, vod_id):
        """Removes an ID from `historique_vods.json` to allow re-downloading."""
        vid = str(vod_id or "").strip()
        if not vid:
            raise ValueError("Missing VOD identifier.")
        if self.orch is not None:
            trouve, restants = self.orch.retirer_historique(vid)
            return {"ok": True, "trouve": trouve, "vod_id": vid, "total": restants}
        data, _ = lire_json_avec_secours(self.fichier_historique, autoriser_backup=True, type_attendu=list)
        hist = list(data) if isinstance(data, list) else []
        nouvelle = [x for x in hist if str(x).strip() != vid]
        trouve = len(nouvelle) != len(hist)
        if trouve:
            ecrire_json_atomique(self.fichier_historique, nouvelle, garder_backup=True)
        return {"ok": True, "trouve": trouve, "vod_id": vid, "total": len(nouvelle)}

    def lister_backups_descriptions(self):
        """Lists YouTube description JSON backups (`backups_descriptions/`), newest first."""
        dossier = os.path.join(self.dir_state, "backups_descriptions")
        if not os.path.isdir(dossier):
            return []
        entrees = []
        for nom in os.listdir(dossier):
            if not nom.lower().endswith(".json"):
                continue
            p = os.path.join(dossier, nom)
            if not os.path.isfile(p):
                continue
            try:
                st = os.stat(p)
                with open(p, "r", encoding="utf-8") as f:
                    d = json.load(f)
                if not isinstance(d, dict) or not d.get("video_id"):
                    continue
                vid = str(d.get("video_id"))
                orig = str(d.get("original_description") or "")
                nouv = str(d.get("new_description") or "")
                entrees.append({
                    "fichier": nom,
                    "video_id": vid,
                    "url_youtube": f"https://youtu.be/{vid}",
                    "title": str(d.get("title") or ""),
                    "backup_date": str(d.get("backup_date") or datetime.fromtimestamp(st.st_mtime).isoformat(timespec="seconds")),
                    "mtime": st.st_mtime,
                    "original_len": len(orig),
                    "new_len": len(nouv),
                    "original_description": orig,
                    "new_description": nouv,
                })
            except Exception:
                continue
        entrees.sort(key=lambda x: (x["mtime"], x["fichier"]), reverse=True)
        return entrees

    def restaurer_backup_description(self, nom_fichier):
        """Restores the original YouTube description from a file in `backups_descriptions/`."""
        nom = str(nom_fichier or "").strip()
        if not nom or "/" in nom or "\\" in nom or ".." in nom or not nom.lower().endswith(".json"):
            raise ValueError("Invalid backup filename.")
        dossier = os.path.abspath(os.path.join(self.dir_state, "backups_descriptions"))
        chemin = os.path.abspath(os.path.join(dossier, nom))
        if not chemin.startswith(dossier + os.sep) or not os.path.isfile(chemin):
            raise ValueError(f"Backup not found: {nom}")

        with open(chemin, "r", encoding="utf-8") as f:
            data = json.load(f)
        video_id = str(data.get("video_id") or "").strip()
        snippet_orig = data.get("snippet_original")
        desc_orig = data.get("original_description")
        if not video_id or not isinstance(snippet_orig, dict) or desc_orig is None:
            raise ValueError("Incomplete description backup format.")

        import retro_chapitres
        youtube = retro_chapitres.creer_client_youtube()
        retro_chapitres.appliquer_description_youtube(youtube, video_id, snippet_orig, desc_orig)
        logger.info(f"[Web OCR] Original YouTube description restored ({video_id}) from {nom}")
        return {
            "ok": True,
            "video_id": video_id,
            "fichier": nom,
            "message": f"Original description restored on YouTube for {video_id}.",
        }

    def lister_logs(self, since_id=0, limit=300):
        if self.orch is not None and hasattr(self.orch, "ring_log_handler"):
            return self.orch.ring_log_handler.lister(since_id=since_id, limit=limit)
        # Fallback to reading orchestrateur.log in standalone mode
        chemin_log = os.path.join(self.dir_logs, "orchestrateur.log")
        if not os.path.isfile(chemin_log):
            return []
        try:
            with open(chemin_log, "r", encoding="utf-8", errors="replace") as f:
                lignes = f.readlines()[-limit:]
            return [
                {"id": i + 1, "ts": "", "level": "INFO", "thread": "LogFile", "logger": "file", "message": l.rstrip("\r\n")}
                for i, l in enumerate(lignes)
                if l.strip()
            ]
        except Exception:
            return []

    def lire_log_enregistrement(self, cle_unique, max_lignes=80):
        """Returns the last lines of a streamer recording log (active or most recent)."""
        chemin = ""
        if self.orch is not None:
            with self.orch.lock_state:
                info = self.orch.enregistrements_en_cours.get(cle_unique)
                if info:
                    chemin = info["meta"].get("chemin_log", "")

        if not chemin and os.path.isdir(self.dir_rec_logs):
            cle_safe = sanitiser_segment_chemin(cle_unique, defaut="")
            candidats = [
                os.path.join(self.dir_rec_logs, f)
                for f in os.listdir(self.dir_rec_logs)
                if f.endswith(f"_{cle_safe}.log")
            ]
            if candidats:
                chemin = max(candidats, key=os.path.getmtime)

        if not chemin or not os.path.isfile(chemin):
            return {"fichier": "", "lignes": []}

        # Ensure the target file stays inside DIR_REC_LOGS
        base_abs = os.path.abspath(self.dir_rec_logs)
        cible_abs = os.path.abspath(chemin)
        try:
            if os.path.commonpath([base_abs, cible_abs]) != base_abs:
                return {"fichier": "", "lignes": []}
        except ValueError:
            return {"fichier": "", "lignes": []}

        with open(cible_abs, "r", encoding="utf-8", errors="replace") as f:
            lignes = [l.rstrip("\r\n") for l in f.readlines()[-max_lignes:]]
        return {"fichier": os.path.basename(cible_abs), "lignes": lignes}

    def lister_videos_locales(self):
        """Lists available videos in upload_queue, failed_uploads, and final_vods for OCR control."""
        resultats = []
        dossiers = [
            ("upload_queue", self.dir_queue),
            ("failed_uploads", self.dir_failed),
            ("final_vods", self.dir_final),
        ]
        for source, racine in dossiers:
            if not os.path.isdir(racine):
                continue
            for dirpath, _dirs, fichiers in os.walk(racine):
                for f in sorted(fichiers, reverse=True):
                    if not f.lower().endswith((".mp4", ".mkv", ".ts")):
                        continue
                    chemin = os.path.join(dirpath, f)
                    try:
                        taille_mo = round(os.path.getsize(chemin) / (1024 * 1024), 1)
                        mtime = os.path.getmtime(chemin)
                    except OSError:
                        continue
                    cache_chap = f"{chemin.rsplit('.', 1)[0]}.chapters.txt"
                    resultats.append({
                        "source": source,
                        "nom": f,
                        "chemin": chemin,
                        "taille_mo": taille_mo,
                        "mtime": mtime,
                        "a_cache_chapitres": os.path.isfile(cache_chap),
                    })
        resultats.sort(key=lambda x: x["mtime"], reverse=True)
        return resultats[:60]

    def verifier_chemin_dans_base(self, chemin):
        """Returns the absolute path, or raises `ValueError` if it is outside BASE_DIR."""
        chemin_abs = os.path.abspath(str(chemin or "").strip())
        base_abs = os.path.abspath(self.base_dir)
        try:
            if os.path.commonpath([base_abs, chemin_abs]) != base_abs:
                raise ValueError("Path is outside the allowed recordings directory.")
        except ValueError as e:
            raise ValueError("Path is outside the allowed recordings directory.") from e
        return chemin_abs

    def sauvegarder_cache_chapitres_local(self, chemin_video, bloc_chapitres):
        """Saves validated/edited chapters into `<video>.chapters.txt` (restricted to BASE_DIR)."""
        chemin_abs = self.verifier_chemin_dans_base(chemin_video)
        if not os.path.isfile(chemin_abs):
            raise ValueError("Video file not found.")
        bloc_propre = (bloc_chapitres or "").strip()
        if len([l for l in bloc_propre.splitlines() if l.strip()]) < 2:
            raise ValueError("Chapter block must contain at least 2 chapter lines.")
        cache_path = f"{chemin_abs.rsplit('.', 1)[0]}.chapters.txt"
        ecrire_texte_atomique(cache_path, bloc_propre + "\n")
        return cache_path

    def lister_vod_catalog(self):
        """Returns the centralized VOD ledger (IDs, type, download source, YouTube link)."""
        if self.orch is not None and hasattr(self.orch, "lister_vod_catalog_enrichi"):
            return self.orch.lister_vod_catalog_enrichi()
        fusion = {}
        try:
            cat, _ = lire_json_avec_secours(self.fichier_vod_catalog, autoriser_backup=True, type_attendu=dict)
            if isinstance(cat, dict):
                for fn, e in cat.items():
                    if isinstance(e, dict):
                        fusion[fn] = dict(e)
        except Exception:
            pass
        try:
            etat, _ = lire_json_avec_secours(self.fichier_state, autoriser_backup=True, type_attendu=dict)
            for u in ((etat or {}).get("derniers_uploads") or []):
                if not isinstance(u, dict):
                    continue
                fn = os.path.basename(str(u.get("fichier") or ""))
                if not fn:
                    continue
                if fn in fusion:
                    if u.get("youtube_deleted") and not fusion[fn].get("youtube_deleted"):
                        fusion[fn]["youtube_deleted"] = True
                        fusion[fn]["youtube_deleted_at"] = str(u.get("youtube_deleted_at") or "")
                        fusion[fn]["statut_upload"] = "supprimee_youtube"
                    continue
                base = fn.rsplit(".", 1)[0].split("_", 3)
                pref = f"{base[0]}_{base[1]}" if len(base) >= 4 else ""
                ptf = base[2] if len(base) >= 4 else ""
                nom = base[3] if len(base) >= 4 else ""
                est_suppr = bool(u.get("youtube_deleted", False))
                fusion[fn] = {
                    "fichier": fn,
                    "cle_unique": u.get("cle_unique") or (f"{nom}_{ptf}" if nom and ptf else ""),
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
        except Exception:
            pass
        liste = list(fusion.values())
        liste.sort(
            key=lambda x: (str(x.get("prefixe_date") or ""), str(x.get("date_upload") or x.get("date_ajout") or "")),
            reverse=True,
        )
        return liste

    def supprimer_entree_catalog_upload(self, fichier="", video_id=""):
        """Removes an entry from vod_catalog.json and derniers_uploads (atomic + .bak, updates daemon memory if active)."""
        if self.orch is not None and hasattr(self.orch, "supprimer_entree_catalog_upload"):
            return self.orch.supprimer_entree_catalog_upload(fichier=fichier, video_id=video_id)

        nom_f = os.path.basename(str(fichier or "").strip())
        vid = str(video_id or "").strip()
        if not nom_f and not vid:
            raise ValueError("Missing filename or YouTube video_id.")

        suppr_cat = 0
        cat_data, _ = lire_json_avec_secours(self.fichier_vod_catalog, autoriser_backup=True, type_attendu=dict)
        courant = dict(cat_data) if isinstance(cat_data, dict) else {}
        cles_ret = [
            k for k, e in courant.items()
            if (nom_f and k == nom_f) or (vid and isinstance(e, dict) and str(e.get("video_id") or "").strip() == vid)
        ]
        for k in cles_ret:
            courant.pop(k, None)
        suppr_cat = len(cles_ret)
        if suppr_cat > 0:
            ecrire_json_atomique(self.fichier_vod_catalog, courant, garder_backup=True)

        suppr_rec = 0
        etat_data, _ = lire_json_avec_secours(self.fichier_state, autoriser_backup=True, type_attendu=dict)
        if isinstance(etat_data, dict) and isinstance(etat_data.get("derniers_uploads"), list):
            avant = len(etat_data["derniers_uploads"])
            etat_data["derniers_uploads"] = [
                u for u in etat_data["derniers_uploads"]
                if not (
                    isinstance(u, dict)
                    and (
                        (nom_f and os.path.basename(str(u.get("fichier") or "")) == nom_f)
                        or (vid and str(u.get("video_id") or "").strip() == vid)
                    )
                )
            ]
            suppr_rec = avant - len(etat_data["derniers_uploads"])
            if suppr_rec > 0:
                ecrire_json_atomique(self.fichier_state, etat_data, garder_backup=True)

        return {
            "ok": True,
            "trouve": (suppr_cat + suppr_rec) > 0,
            "removed_catalog": suppr_cat,
            "removed_recent": suppr_rec,
            "fichier": nom_f,
            "video_id": vid,
        }

    def purger_entrees_supprimees_youtube(self):
        """Purges all entries flagged as deleted on YouTube from vod_catalog.json and derniers_uploads."""
        if self.orch is not None and hasattr(self.orch, "purger_entrees_supprimees_youtube"):
            return self.orch.purger_entrees_supprimees_youtube()

        purges_cat = 0
        cat_data, _ = lire_json_avec_secours(self.fichier_vod_catalog, autoriser_backup=True, type_attendu=dict)
        courant = dict(cat_data) if isinstance(cat_data, dict) else {}
        cles_suppr = [
            k for k, e in courant.items()
            if isinstance(e, dict) and (e.get("youtube_deleted") or e.get("statut_upload") == "supprimee_youtube")
        ]
        for k in cles_suppr:
            courant.pop(k, None)
        purges_cat = len(cles_suppr)
        if purges_cat > 0:
            ecrire_json_atomique(self.fichier_vod_catalog, courant, garder_backup=True)

        purges_rec = 0
        etat_data, _ = lire_json_avec_secours(self.fichier_state, autoriser_backup=True, type_attendu=dict)
        if isinstance(etat_data, dict) and isinstance(etat_data.get("derniers_uploads"), list):
            avant = len(etat_data["derniers_uploads"])
            etat_data["derniers_uploads"] = [
                u for u in etat_data["derniers_uploads"]
                if not (isinstance(u, dict) and u.get("youtube_deleted"))
            ]
            purges_rec = avant - len(etat_data["derniers_uploads"])
            if purges_rec > 0:
                ecrire_json_atomique(self.fichier_state, etat_data, garder_backup=True)

        return {
            "ok": True,
            "purged_catalog": purges_cat,
            "purged_recent": purges_rec,
            "purged_total": max(purges_cat, purges_rec),
        }

    def synchroniser_statut_youtube(self, youtube_client=None):
        """Checks local YouTube IDs in batches of 50 via OAuth YouTube Data API v3 without modifying state on error."""
        if self.orch is not None and hasattr(self.orch, "synchroniser_statut_youtube"):
            return self.orch.synchroniser_statut_youtube(youtube_client=youtube_client)

        import orchestrateur as _orch_mod
        cat_data, _ = lire_json_avec_secours(self.fichier_vod_catalog, autoriser_backup=True, type_attendu=dict)
        courant = dict(cat_data) if isinstance(cat_data, dict) else {}
        etat_data, _ = lire_json_avec_secours(self.fichier_state, autoriser_backup=True, type_attendu=dict)
        recents = list((etat_data or {}).get("derniers_uploads") or []) if isinstance(etat_data, dict) else []

        tous_ids = []
        for e in courant.values():
            if isinstance(e, dict) and e.get("video_id"):
                tous_ids.append(str(e["video_id"]).strip())
        for u in recents:
            if isinstance(u, dict) and u.get("video_id"):
                tous_ids.append(str(u["video_id"]).strip())

        token_path = os.path.join(self.dir_secrets, "yt_chapters_token.json")
        res_api = _orch_mod.verifier_ids_youtube_en_lot(
            tous_ids,
            youtube_client=youtube_client,
            fichier_token=token_path,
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

        exist_set = set(res_api["existing_ids"])
        del_set = set(res_api["deleted_ids"])
        horodatage = datetime.now(timezone.utc).isoformat(timespec="seconds")

        mod_cat = 0
        for e in courant.values():
            if not isinstance(e, dict):
                continue
            vid = str(e.get("video_id") or "").strip()
            if not vid:
                continue
            if vid in del_set and (not e.get("youtube_deleted") or e.get("statut_upload") != "supprimee_youtube"):
                e["youtube_deleted"] = True
                e["youtube_deleted_at"] = e.get("youtube_deleted_at") or horodatage
                e["statut_upload"] = "supprimee_youtube"
                mod_cat += 1
            elif vid in exist_set and (e.get("youtube_deleted") or e.get("statut_upload") == "supprimee_youtube"):
                e["youtube_deleted"] = False
                e["youtube_deleted_at"] = ""
                e["statut_upload"] = "uploade"
                mod_cat += 1
        if mod_cat > 0:
            ecrire_json_atomique(self.fichier_vod_catalog, courant, garder_backup=True)

        mod_rec = 0
        if isinstance(etat_data, dict) and isinstance(etat_data.get("derniers_uploads"), list):
            for u in etat_data["derniers_uploads"]:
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
                ecrire_json_atomique(self.fichier_state, etat_data, garder_backup=True)

        return {
            "ok": True,
            "checked": res_api["checked"],
            "batches": res_api["batches"],
            "existing": len(res_api["existing_ids"]),
            "deleted": len(res_api["deleted_ids"]),
            "deleted_ids": res_api["deleted_ids"],
            "updated_catalog": mod_cat,
            "updated_recent": mod_rec,
        }

    def lire_sources_twitch(self):
        from twitch_recovery import normaliser_sources_twitch, TYPES_SOURCES_TWITCH
        cfg = self.lire_config()
        twitch_logins = [
            str(s.get("id_ou_url") or "").strip().lower()
            for s in self.lire_streamers()
            if str(s.get("plateforme", "")).lower() == "twitch" and str(s.get("id_ou_url") or "").strip()
        ]
        sources = normaliser_sources_twitch(cfg.get("twitch_recovery_sources"))
        resultats = self.orch.watcher_monitor.results() if self.orch is not None else {}
        for s in sources:
            for base in watcher_health.watcher_bases([s]):
                if base in resultats:
                    s["watcher"] = {k: resultats[base][k] for k in ("state", "detail")}
        return {
            "sources": sources,
            "types": list(TYPES_SOURCES_TWITCH),
            "default_login": twitch_logins[0] if twitch_logins else "mn3",
            "twitch_logins": twitch_logins,
        }

    def chaines_pour_guetteur(self, ip):
        """Twitch logins served without a token, but only to the router hosting a configured watcher."""
        if not watcher_health.is_watcher_address(ip, self.lire_config().get("twitch_recovery_sources")):
            return None
        return watcher_health.twitch_logins(self.lire_streamers())

    def enregistrer_sources_twitch(self, sources_brutes):
        from twitch_recovery import normaliser_sources_twitch
        if not isinstance(sources_brutes, list):
            raise ValueError("Invalid Twitch sources list.")
        norm = normaliser_sources_twitch(sources_brutes)
        cfg = self.lire_config()
        cfg["twitch_recovery_sources"] = norm
        ecrire_json_atomique(self.fichier_config, cfg, garder_backup=True)
        if self.orch is not None:
            self.orch.recharger_parametres_config()
        return norm

    def tester_source_twitch(self, source_cfg, login=""):
        from twitch_recovery import TwitchHelixClient, TwitchRecoveryManager
        if not isinstance(source_cfg, dict):
            raise ValueError("Missing source object.")
        login_cible = str(login or "").strip().lower()
        if not login_cible:
            for s in self.lire_streamers():
                if str(s.get("plateforme", "")).lower() == "twitch" and s.get("id_ou_url"):
                    login_cible = str(s["id_ou_url"]).strip().lower()
                    break
        if not login_cible:
            login_cible = "mn3"
        if self.orch is not None and hasattr(self.orch, "twitch_recovery"):
            mgr = self.orch.twitch_recovery
        else:
            helix = TwitchHelixClient(self.fichier_secrets, timeout=8)
            mgr = TwitchRecoveryManager("", helix, http_timeout=8)
        return mgr.tester_source_twitch(source_cfg, login=login_cible)


# ==============================================================================
# 4. HTTP HANDLER & REST + SSE ROUTES
# ==============================================================================

def _calculer_cookie_session(token):
    return hmac.new(token.encode("utf-8"), b"orch-webui-session-v1", hashlib.sha256).hexdigest()


@lru_cache(maxsize=8)
def _generer_icone_png_memoire(taille=192):
    """Generates a geometric PNG icon in memory (matching icon.svg) for favicon and PWA manifest."""
    sz = int(taille)
    try:
        from PIL import Image, ImageDraw
        scale = 4
        s = sz * scale
        img = Image.new("RGBA", (s, s), (15, 17, 23, 255))
        draw = ImageDraw.Draw(img)

        # Cadre interne arrondi subtil (compatible maskable sur Android / GrapheneOS)
        m = int(s * 0.04)
        rad = int(s * 0.19)
        draw.rounded_rectangle(
            [m, m, s - m, s - m],
            radius=rad,
            fill=(23, 29, 44, 255),
            outline=(44, 53, 76, 255),
            width=max(2, int(s * 0.024)),
        )

        # Anneau bleu central
        cx, cy = s // 2, s // 2
        r_ring = int(s * 0.285)
        w_ring = max(4, int(s * 0.055))
        draw.ellipse(
            [cx - r_ring, cy - r_ring, cx + r_ring, cy + r_ring],
            fill=(20, 27, 44, 255),
            outline=(91, 140, 255, 255),
            width=w_ring,
        )

        # Triangle Play blanc centré (léger décalage optique vers la droite)
        p1 = (int(s * 0.435), int(s * 0.36))
        p2 = (int(s * 0.655), int(s * 0.50))
        p3 = (int(s * 0.435), int(s * 0.64))
        draw.polygon([p1, p2, p3], fill=(238, 243, 255, 255))

        # Pastille REC rouge en haut à droite avec halo sombre
        rx, ry = int(s * 0.726), int(s * 0.274)
        r_halo = int(s * 0.108)
        r_dot = int(s * 0.074)
        draw.ellipse([rx - r_halo, ry - r_halo, rx + r_halo, ry + r_halo], fill=(15, 19, 29, 255))
        draw.ellipse([rx - r_dot, ry - r_dot, rx + r_dot, ry + r_dot], fill=(231, 76, 60, 255))

        resample = getattr(getattr(Image, "Resampling", Image), "LANCZOS", Image.BICUBIC)
        out = img.resize((sz, sz), resample=resample)
        buf = io.BytesIO()
        out.save(buf, format="PNG", optimize=True)
        return buf.getvalue()
    except Exception:
        # Repli PNG minimal pur stdlib si Pillow est absent
        def _chunk(tag, data):
            return struct.pack("!I", len(data)) + tag + data + struct.pack("!I", zlib.crc32(tag + data) & 0xFFFFFFFF)

        raw = b"".join(b"\x00" + bytes((15, 17, 23, 255)) * sz for _ in range(sz))
        ihdr = struct.pack("!IIBBBBB", sz, sz, 8, 6, 0, 0, 0)
        return b"\x89PNG\r\n\x1a\n" + _chunk(b"IHDR", ihdr) + _chunk(b"IDAT", zlib.compress(raw)) + _chunk(b"IEND", b"")


def _creer_handler(ctx: WebUIContext):
    session_sig = _calculer_cookie_session(ctx.auth_token) if ctx.auth_token else ""

    class WebUIHandler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"
        server_version = "VODOrchestrator"
        sys_version = ""
        timeout = 60  # idle or stalled connections do not hold a thread forever

        def log_message(self, fmt, *args):
            # Avoids polluting the orchestrator console with every HTTP poll
            ligne = re.sub(r"([?&]token=)[^&\s\"]+", r"\1***", fmt % args)
            logger.debug(f"[HTTP] {self.address_string()} - {ligne}")

        def end_headers(self):
            for cle, valeur in ENTETES_SECURITE.items():
                self.send_header(cle, valeur)
            super().end_headers()

        def _vider_corps(self):
            """
            Discards the body of a request that will not be processed. Left unread, it would be parsed as the
            next request; and Windows resets a connection closed with unread data, losing the response.
            """
            brut = self.headers.get("Content-Length")
            if not brut and not self.headers.get("Transfer-Encoding"):
                return
            self.close_connection = True
            try:
                longueur = int(brut or 0)
                if 0 < longueur <= MAX_JSON_BODY:
                    self.connection.settimeout(5)
                    self.rfile.read(longueur)
            except (OSError, ValueError):
                pass

        def _refuser(self, status, message, entetes=None):
            self._emettre_cookie_session = False
            self._vider_corps()
            body = json.dumps({"error": message}).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Cache-Control", "no-store")
            for cle, valeur in (entetes or {}).items():
                self.send_header(cle, valeur)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return False

        def _origine_autorisee(self):
            """Blocks requests sent by another website through the user's browser (CSRF, DNS rebinding)."""
            hote = self.headers.get("Host", "").strip().lower()
            if not ctx.auth_token and hote:
                # Without a token, only a page opened through a loopback address may talk to this server
                try:
                    if not est_hote_loopback(urlparse(f"//{hote}").hostname):
                        return False
                except ValueError:
                    return False
            if self.command == "GET":
                return True
            if self.headers.get("Sec-Fetch-Site", "").strip().lower() == "cross-site":
                return False
            origine = self.headers.get("Origin")
            return origine is None or urlparse(origine.strip().lower()).netloc == hote != ""

        def _jeton_fourni(self):
            """Returns `(token_bytes, from_url)`; token is None if the request carries none."""
            hdr_tok = self.headers.get("X-Auth-Token", "").strip()
            if hdr_tok:
                return hdr_tok.encode("latin-1", "replace"), False
            auth = self.headers.get("Authorization", "").strip()
            if auth.lower().startswith("bearer "):
                return auth[7:].strip().encode("latin-1", "replace"), False
            if auth.lower().startswith("basic "):
                try:
                    return base64.b64decode(auth[6:].strip()).partition(b":")[2], False
                except ValueError:
                    return b"", False
            # ?token= support for EventSource (SSE) which cannot send custom headers
            tok = parse_qs(urlparse(self.path).query).get("token")
            return (tok[0].encode("utf-8", "replace"), True) if tok else (None, False)

        def _a_cookie_session_valide(self):
            if not session_sig:
                return False
            raw_cookie = self.headers.get("Cookie", "")
            if not raw_cookie:
                return False
            try:
                c = SimpleCookie()
                c.load(raw_cookie)
                m = c.get("orch_session")
                return bool(m and hmac.compare_digest(m.value, session_sig))
            except Exception:
                return False

        def _ajouter_entete_session_si_besoin(self):
            if session_sig and getattr(self, "_emettre_cookie_session", False):
                self.send_header(
                    "Set-Cookie",
                    f"orch_session={session_sig}; Path=/; HttpOnly; SameSite=Lax; Max-Age=2592000",
                )

        def _verifier_auth(self):
            self._emettre_cookie_session = False
            self._jeton_dans_url = False
            if not self._origine_autorisee():
                return self._refuser(HTTPStatus.FORBIDDEN, "Request refused: unexpected Host or Origin.")
            if ctx.auth_verrouillee:
                return self._refuser(
                    HTTPStatus.SERVICE_UNAVAILABLE,
                    "Web UI locked: secrets.json is unreadable. Fix the file, then restart.",
                )
            if not ctx.auth_token:
                return True
            # Signed session cookie (ensures EventSource SSE works on Android/iOS)
            if self._a_cookie_session_valide():
                return True
            ip = self.client_address[0]
            jeton, self._jeton_dans_url = self._jeton_fourni()
            if jeton is not None:
                if ctx.auth_bloquee(ip):
                    return self._refuser(
                        HTTPStatus.TOO_MANY_REQUESTS,
                        "Too many wrong access tokens. Try again in a few minutes.",
                        {"Retry-After": str(AUTH_ECHECS_FENETRE_SEC)},
                    )
                if hmac.compare_digest(jeton, ctx.auth_token.encode("utf-8")):
                    ctx.oublier_echecs_auth(ip)
                    self._emettre_cookie_session = True
                    return True
                ctx.noter_echec_auth(ip)
            return self._refuser(
                HTTPStatus.UNAUTHORIZED,
                "Authentication required",
                {"WWW-Authenticate": 'Basic realm="VOD Orchestrator"'},
            )

        def _envoyer_json(self, data, status=HTTPStatus.OK):
            body = json.dumps(data, ensure_ascii=False).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Cache-Control", "no-store")
            self._ajouter_entete_session_si_besoin()
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def _envoyer_fichier(self, chemin, content_type):
            try:
                with open(chemin, "rb") as f:
                    data = f.read()
            except OSError:
                self._envoyer_json({"error": "File not found"}, status=HTTPStatus.NOT_FOUND)
                return
            self.send_response(HTTPStatus.OK)
            self.send_header("Content-Type", content_type)
            self.send_header("Cache-Control", "no-cache")
            self._ajouter_entete_session_si_besoin()
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def _lire_json_body(self, max_bytes=MAX_JSON_BODY):
            try:
                longueur = int(self.headers.get("Content-Length") or 0)
                if self.headers.get("Transfer-Encoding") or longueur < 0:
                    raise ValueError("A valid Content-Length is required.")
                if longueur > max_bytes:
                    raise ValueError(f"Request body too large (> {max_bytes} bytes).")
            except ValueError:
                self._vider_corps()
                raise
            if longueur == 0:
                return {}
            corps = json.loads(self.rfile.read(longueur).decode("utf-8"))
            if not isinstance(corps, dict):
                raise ValueError("JSON object expected.")
            return corps

        def _stream_sse_logs(self, since_id=0):
            self.send_response(HTTPStatus.OK)
            self.send_header("Content-Type", "text/event-stream; charset=utf-8")
            self.send_header("Cache-Control", "no-cache, no-transform")
            self.send_header("X-Accel-Buffering", "no")
            self.send_header("Connection", "keep-alive")
            self._ajouter_entete_session_si_besoin()
            self.end_headers()

            dernier_id = max(0, int(since_id))
            dernier_pipeline_rev = ctx.pipeline_tracker.get_revision()
            dernier_pipeline_push = 0.0
            dernier_keepalive = time.monotonic()
            try:
                # Immediately confirm stream open (prevents mobile clients from stalling before first event)
                self.wfile.write(b": connected\n\n")
                initiaux = ctx.lister_logs(since_id=dernier_id, limit=250)
                for entry in initiaux:
                    dernier_id = max(dernier_id, entry["id"])
                    payload = f"id: {entry['id']}\ndata: {json.dumps(entry, ensure_ascii=False)}\n\n"
                    self.wfile.write(payload.encode("utf-8"))
                self.wfile.flush()

                # Real-time loop (logs + throttled event: pipeline updates)
                while not ctx.stop_event.is_set():
                    if ctx.orch is not None and ctx.orch.stop_event.is_set():
                        break
                    if ctx.orch is not None and hasattr(ctx.orch, "ring_log_handler"):
                        nouveaux = ctx.orch.ring_log_handler.attendre_nouveaux(dernier_id, timeout=0.45)
                    else:
                        ctx.pipeline_tracker.wait_for_change(dernier_pipeline_rev, timeout=0.45)
                        nouveaux = []

                    if ctx.stop_event.is_set():
                        break

                    envoye = False
                    if nouveaux:
                        for entry in nouveaux:
                            dernier_id = max(dernier_id, entry["id"])
                            payload = f"id: {entry['id']}\ndata: {json.dumps(entry, ensure_ascii=False)}\n\n"
                            self.wfile.write(payload.encode("utf-8"))
                        envoye = True

                    maintenant_m = time.monotonic()
                    rev_courant = ctx.pipeline_tracker.get_revision()
                    if rev_courant != dernier_pipeline_rev and (
                        dernier_pipeline_push == 0.0 or (maintenant_m - dernier_pipeline_push) >= 0.75
                    ):
                        snap_pl = ctx.obtenir_snapshot_pipeline()
                        pl_payload = f"event: pipeline\ndata: {json.dumps(snap_pl, ensure_ascii=False)}\n\n"
                        self.wfile.write(pl_payload.encode("utf-8"))
                        dernier_pipeline_rev = snap_pl["revision"]
                        dernier_pipeline_push = maintenant_m
                        envoye = True

                    if envoye:
                        dernier_keepalive = maintenant_m
                        self.wfile.flush()
                    elif (maintenant_m - dernier_keepalive) >= 1.5:
                        self.wfile.write(b": keepalive\n\n")
                        self.wfile.flush()
                        dernier_keepalive = maintenant_m
            except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError, OSError):
                return

        def _envoyer_octets(self, data, content_type, cache_control="public, max-age=3600", extra_headers=None):
            self.send_response(HTTPStatus.OK)
            self.send_header("Content-Type", content_type)
            self.send_header("Cache-Control", cache_control)
            if extra_headers:
                for hk, hv in extra_headers.items():
                    self.send_header(hk, hv)
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def _servir_asset_pwa_public(self, path):
            """Serves static PWA/favicon assets without exposing private data (avoids 401 during Brave/Android install)."""
            if path == "/icon.svg":
                self._envoyer_fichier(os.path.join(DIR_WEB_ASSETS, "icon.svg"), "image/svg+xml; charset=utf-8")
                return True
            if path == "/manifest.webmanifest":
                self._envoyer_fichier(
                    os.path.join(DIR_WEB_ASSETS, "manifest.webmanifest"),
                    "application/manifest+json; charset=utf-8",
                )
                return True
            if path == "/sw.js":
                try:
                    with open(os.path.join(DIR_WEB_ASSETS, "sw.js"), "rb") as f:
                        data = f.read()
                except OSError:
                    self._envoyer_json({"error": "File not found"}, status=HTTPStatus.NOT_FOUND)
                    return True
                self._envoyer_octets(
                    data,
                    "application/javascript; charset=utf-8",
                    cache_control="no-cache",
                    extra_headers={"Service-Worker-Allowed": "/"},
                )
                return True
            if path in ("/favicon.ico", "/icon-192.png", "/icon-512.png", "/apple-touch-icon.png"):
                tailles = {
                    "/favicon.ico": 32,
                    "/apple-touch-icon.png": 180,
                    "/icon-192.png": 192,
                    "/icon-512.png": 512,
                }
                self._envoyer_octets(_generer_icone_png_memoire(tailles[path]), "image/png")
                return True
            return False

        def do_GET(self):
            parsed = urlparse(self.path)
            path = parsed.path
            if self._servir_asset_pwa_public(path):
                return
            if path == "/api/watcher/channels":
                chaines = ctx.chaines_pour_guetteur(self.client_address[0])
                if chaines is not None:
                    self._envoyer_json({"chaines": chaines})
                    return
            if not self._verifier_auth():
                return
            self._vider_corps()
            qs = parse_qs(parsed.query)

            if path in ("/", "/index.html"):
                if self._jeton_dans_url:
                    # The session cookie takes over: keep the token out of the address bar and history
                    self.send_response(HTTPStatus.SEE_OTHER)
                    self.send_header("Location", "/")
                    self.send_header("Cache-Control", "no-store")
                    self._ajouter_entete_session_si_besoin()
                    self.send_header("Content-Length", "0")
                    self.end_headers()
                    return
                self._envoyer_fichier(os.path.join(DIR_WEB_ASSETS, "index.html"), "text/html; charset=utf-8")
                return

            if path == "/i18n.js":
                self._envoyer_fichier(os.path.join(DIR_WEB_ASSETS, "i18n.js"), "application/javascript; charset=utf-8")
                return

            if path in SUPPORTED_LOCALE_FILES:
                self._envoyer_fichier(
                    os.path.join(DIR_LOCALES, SUPPORTED_LOCALE_FILES[path]),
                    "application/json; charset=utf-8",
                )
                return

            if path == "/api/status":
                self._envoyer_json(ctx.obtenir_statut())
                return

            if path == "/api/logs":
                try:
                    since_id = max(0, int((qs.get("since_id") or ["0"])[0]))
                    limit = max(1, min(int((qs.get("limit") or ["300"])[0]), 1000))
                except ValueError:
                    self._envoyer_json({"error": "Invalid since_id/limit parameters"}, status=HTTPStatus.BAD_REQUEST)
                    return
                self._envoyer_json({"logs": ctx.lister_logs(since_id=since_id, limit=limit)})
                return

            if path == "/api/logs/stream":
                try:
                    since_id = max(0, int((qs.get("since_id") or ["0"])[0]))
                except ValueError:
                    since_id = 0
                self._stream_sse_logs(since_id=since_id)
                return

            if path.startswith("/api/recordings/") and path.endswith("/log"):
                cle = unquote(path[len("/api/recordings/"):-len("/log")]).strip("/")
                self._envoyer_json(ctx.lire_log_enregistrement(cle))
                return

            if path == "/api/streamers":
                self._envoyer_json({"streamers": ctx.lire_streamers()})
                return

            if path == "/api/config":
                self._envoyer_json({"config": ctx.lire_config(), "editable_keys": sorted(CLES_CONFIG_EDITABLES.keys())})
                return

            if path == "/api/discord/config":
                self._envoyer_json({
                    "statut": ctx.discord_notifier.statut_configuration(),
                    **ctx.discord_notifier.exporter_schema_evenements(),
                })
                return

            if path == "/api/catchup/skipped":
                self._envoyer_json({"skipped": ctx.lire_vods_ignorees()})
                return

            if path == "/api/backups":
                import backup_critique
                cfg = ctx.lire_config()
                out_dir = str(cfg.get("backup_dir") or "").strip() or os.path.join(ctx.dir_state, "backups_critiques")
                self._envoyer_json({
                    "backups": backup_critique.lister_backups_critiques(out_dir),
                    "dernier_backup": ctx.lire_dernier_backup(),
                    "output_dir": os.path.abspath(os.path.expanduser(out_dir)),
                })
                return

            if path.startswith("/api/backups/download/"):
                nom_bkp = unquote(path[len("/api/backups/download/"):]).strip("/")
                if (
                    not nom_bkp
                    or "/" in nom_bkp
                    or "\\" in nom_bkp
                    or ".." in nom_bkp
                    or not (nom_bkp.startswith("orchestrateur_backup_") and nom_bkp.endswith(".tar.gz"))
                ):
                    self._envoyer_json({"error": "Invalid archive filename"}, status=HTTPStatus.BAD_REQUEST)
                    return
                cfg = ctx.lire_config()
                out_dir = os.path.abspath(os.path.expanduser(
                    str(cfg.get("backup_dir") or "").strip() or os.path.join(ctx.dir_state, "backups_critiques")
                ))
                chemin_bkp = os.path.abspath(os.path.join(out_dir, nom_bkp))
                if not chemin_bkp.startswith(out_dir + os.sep) or not os.path.isfile(chemin_bkp):
                    self._envoyer_json({"error": "Archive not found"}, status=HTTPStatus.NOT_FOUND)
                    return
                try:
                    with open(chemin_bkp, "rb") as bf:
                        data = bf.read()
                except OSError:
                    self._envoyer_json({"error": "Failed to read archive"}, status=HTTPStatus.INTERNAL_SERVER_ERROR)
                    return
                self._envoyer_octets(
                    data,
                    "application/gzip",
                    cache_control="no-store",
                    extra_headers={"Content-Disposition": f'attachment; filename="{nom_bkp}"'},
                )
                return

            if path == "/api/health":
                try:
                    minutes = max(1, min(int((qs.get("minutes") or ["60"])[0]), 60))
                except ValueError:
                    minutes = 60
                snap_h = ctx.system_health.obtenir_snapshot(fenetre_min=minutes)
                snap_h["healthchecks"] = ctx.healthcheck_pinger.obtenir_statut()
                snap_h["auth_sante"] = ctx.diagnostiquer_sante_auth()
                self._envoyer_json(snap_h)
                return

            if path == "/api/auth/health":
                self._envoyer_json(ctx.diagnostiquer_sante_auth())
                return

            if path == "/api/history":
                q = (qs.get("q") or [""])[0]
                src = (qs.get("source") or ["all"])[0]
                try:
                    lim = int((qs.get("limit") or ["200"])[0])
                except ValueError:
                    lim = 200
                self._envoyer_json(ctx.lister_historique(q=q, source=src, limit=lim))
                return

            if path == "/api/vods/catalog":
                self._envoyer_json({"entries": ctx.lister_vod_catalog()})
                return

            if path == "/api/twitch/sources":
                self._envoyer_json(ctx.lire_sources_twitch())
                return

            if path == "/api/ocr/description-backups":
                self._envoyer_json({"backups": ctx.lister_backups_descriptions()})
                return

            if path == "/api/tools/check":
                import tool_updater
                forcer = str((qs.get("force") or ["0"])[0]).lower() in ("1", "true", "yes")
                self._envoyer_json(tool_updater.verifier_mises_a_jour(forcer=forcer))
                return

            if path == "/api/ocr/local-videos":
                self._envoyer_json({"videos": ctx.lister_videos_locales()})
                return

            if path == "/api/ocr/jobs":
                self._envoyer_json({"jobs": ctx.ocr_jobs.lister_jobs()})
                return

            if path.startswith("/api/ocr/jobs/"):
                job_id = unquote(path[len("/api/ocr/jobs/"):]).strip("/")
                job = ctx.ocr_jobs.obtenir_job(job_id)
                if not job:
                    self._envoyer_json({"error": "Job not found"}, status=HTTPStatus.NOT_FOUND)
                    return
                self._envoyer_json({"job": job})
                return

            if path.startswith("/api/ocr/crops/"):
                reste = path[len("/api/ocr/crops/"):]
                morceaux = reste.split("/", 1)
                if len(morceaux) != 2:
                    self._envoyer_json({"error": "Invalid crop path"}, status=HTTPStatus.BAD_REQUEST)
                    return
                chemin_crop = ctx.ocr_jobs.obtenir_chemin_crop_securise(unquote(morceaux[0]), unquote(morceaux[1]))
                if not chemin_crop:
                    self._envoyer_json({"error": "Thumbnail not found"}, status=HTTPStatus.NOT_FOUND)
                    return
                ct = "image/jpeg" if chemin_crop.lower().endswith((".jpg", ".jpeg")) else "image/png"
                self._envoyer_fichier(chemin_crop, ct)
                return

            self._envoyer_json({"error": f"Unknown route: {path}"}, status=HTTPStatus.NOT_FOUND)

        def do_POST(self):
            if not self._verifier_auth():
                return
            parsed = urlparse(self.path)
            path = parsed.path

            try:
                if path == "/api/actions/backup/import":
                    max_sz = MAX_BACKUP_BODY
                elif path == "/api/ocr/test-image":
                    max_sz = MAX_IMAGE_BODY
                else:
                    max_sz = MAX_JSON_BODY
                body = self._lire_json_body(max_bytes=max_sz)
            except Exception as e:
                self._envoyer_json({"error": f"Invalid JSON request: {e}"}, status=HTTPStatus.BAD_REQUEST)
                return

            if path.startswith("/api/actions/backup") and body.get("include_secrets"):
                self._envoyer_json({"error": MSG_SECRETS_REFUSES}, status=HTTPStatus.BAD_REQUEST)
                return

            # --- Real-time control actions ---
            if path == "/api/actions/pause-uploads":
                if ctx.orch is None:
                    self._envoyer_json({"error": "Orchestrator not connected (standalone mode)"}, status=HTTPStatus.CONFLICT)
                    return
                nouvel_etat = ctx.orch.definir_pause_uploads(bool(body.get("paused", True)))
                self._envoyer_json({"ok": True, "uploads_en_pause": nouvel_etat})
                return

            if path == "/api/actions/drain":
                if ctx.orch is None:
                    self._envoyer_json({"error": "Orchestrator not connected (standalone mode)"}, status=HTTPStatus.CONFLICT)
                    return
                res_d = ctx.orch.definir_mode_drain(bool(body.get("enabled", True)))
                self._envoyer_json({"ok": True, **res_d})
                return

            if path == "/api/actions/cookies/import":
                try:
                    res_c = ctx.importer_cookies_ytdlp(
                        content_text=body.get("content_text", ""),
                        filename=str(body.get("filename") or "yt_cookies.txt"),
                    )
                    self._envoyer_json(res_c)
                except Exception as e:
                    self._envoyer_json({"error": str(e)}, status=HTTPStatus.BAD_REQUEST)
                return

            if path == "/api/actions/backup/import-local":
                if ctx.orch is not None and hasattr(ctx.orch, "est_pipeline_occupe_pour_maj"):
                    occupe, raison = ctx.orch.est_pipeline_occupe_pour_maj()
                    if occupe and not bool(body.get("forcer", False)):
                        self._envoyer_json(
                            {"error": f"Restore refused while tasks are active ({raison})."},
                            status=HTTPStatus.CONFLICT,
                        )
                        return
                try:
                    import backup_critique
                    nom_bkp = str(body.get("archive") or "").strip()
                    if (
                        not nom_bkp
                        or "/" in nom_bkp
                        or "\\" in nom_bkp
                        or ".." in nom_bkp
                        or not (nom_bkp.startswith("orchestrateur_backup_") and nom_bkp.endswith(".tar.gz"))
                    ):
                        raise ValueError("Invalid archive filename.")
                    cfg = ctx.lire_config()
                    out_dir = os.path.abspath(os.path.expanduser(
                        str(cfg.get("backup_dir") or "").strip() or os.path.join(ctx.dir_state, "backups_critiques")
                    ))
                    chemin_bkp = os.path.abspath(os.path.join(out_dir, nom_bkp))
                    if not chemin_bkp.startswith(out_dir + os.sep) or not os.path.isfile(chemin_bkp):
                        raise ValueError(f"Archive not found: {nom_bkp}")
                    res = backup_critique.restaurer_backup_critique(
                        chemin_archive=chemin_bkp,
                        chemins=ctx.construire_chemins_backup(),
                        creer_backup_avant=True,
                        output_dir_securite=out_dir,
                    )
                    if ctx.orch is not None:
                        ctx.orch.recharger_parametres_config()
                    else:
                        ctx.discord_notifier.configurer_options(ctx.lire_config())
                    self._envoyer_json(res)
                except Exception as e:
                    logger.error(f"[Web UI] Local backup restore error: {e}", exc_info=True)
                    self._envoyer_json({"error": str(e)}, status=HTTPStatus.BAD_REQUEST)
                return

            if path == "/api/history/remove":
                try:
                    res_h = ctx.retirer_de_historique(body.get("vod_id", ""))
                    self._envoyer_json(res_h)
                except Exception as e:
                    self._envoyer_json({"error": str(e)}, status=HTTPStatus.BAD_REQUEST)
                return

            if path == "/api/vods/catalog/remove":
                try:
                    res_rm = ctx.supprimer_entree_catalog_upload(
                        fichier=body.get("fichier", ""),
                        video_id=body.get("video_id", ""),
                    )
                    self._envoyer_json(res_rm)
                except Exception as e:
                    self._envoyer_json({"error": str(e)}, status=HTTPStatus.BAD_REQUEST)
                return

            if path == "/api/vods/catalog/purge-deleted":
                try:
                    res_pg = ctx.purger_entrees_supprimees_youtube()
                    self._envoyer_json(res_pg)
                except Exception as e:
                    self._envoyer_json({"error": str(e)}, status=HTTPStatus.BAD_REQUEST)
                return

            if path == "/api/vods/check-now":
                if ctx.orch is None:
                    self._envoyer_json(
                        {"ok": False, "error": "Orchestrator not connected (standalone mode)"},
                        status=HTTPStatus.SERVICE_UNAVAILABLE,
                    )
                    return
                session_id = str(body.get("session_id") or "").strip()
                if not session_id:
                    self._envoyer_json({"ok": False, "error": "Missing session_id."}, status=HTTPStatus.BAD_REQUEST)
                    return
                ok, code_http, msg = ctx.orch.forcer_verification_vod(session_id)
                self._envoyer_json(
                    {"ok": ok, "message": msg, "session_id": session_id}
                    if ok
                    else {"ok": False, "error": msg, "session_id": session_id},
                    status=HTTPStatus(code_http),
                )
                return

            if path == "/api/vods/sync-youtube":
                try:
                    res_sy = ctx.synchroniser_statut_youtube()
                    self._envoyer_json(res_sy)
                except Exception as e:
                    logger.warning(f"[Web UI] YouTube Sync failed (no local state modified): {e}")
                    self._envoyer_json({"ok": False, "error": str(e)}, status=HTTPStatus.BAD_REQUEST)
                return

            if path == "/api/ocr/restore-description":
                try:
                    res_r = ctx.restaurer_backup_description(body.get("fichier", ""))
                    self._envoyer_json(res_r)
                except Exception as e:
                    logger.error(f"[Web OCR] Description restore failed: {e}", exc_info=True)
                    self._envoyer_json({"error": str(e)}, status=HTTPStatus.BAD_REQUEST)
                return

            if path == "/api/actions/trigger-catchup":
                if ctx.orch is None:
                    self._envoyer_json({"error": "Orchestrator not connected (standalone mode)"}, status=HTTPStatus.CONFLICT)
                    return
                ctx.orch.demander_rattrapage_immediat()
                self._envoyer_json({"ok": True, "message": "Catch-up cycle triggered."})
                return

            if path == "/api/actions/retry-failed":
                if ctx.orch is None:
                    self._envoyer_json({"error": "Orchestrator not connected (standalone mode)"}, status=HTTPStatus.CONFLICT)
                    return
                ok, msg = ctx.orch.relancer_failed_maintenant(body.get("fichier", ""))
                self._envoyer_json({"ok": ok, "message": msg}, status=HTTPStatus.OK if ok else HTTPStatus.BAD_REQUEST)
                return

            if path == "/api/actions/stop-recording":
                if ctx.orch is None:
                    self._envoyer_json({"error": "Orchestrator not connected (standalone mode)"}, status=HTTPStatus.CONFLICT)
                    return
                ok, msg = ctx.orch.arreter_enregistrement_streamer(body.get("cle_unique", ""))
                self._envoyer_json({"ok": ok, "message": msg}, status=HTTPStatus.OK if ok else HTTPStatus.BAD_REQUEST)
                return

            if path == "/api/actions/reset-quota-block":
                ctx.quota_tracker.lever_blocage_manuel()
                logger.info("[Web UI] YouTube quota circuit-breaker cleared manually.")
                self._envoyer_json({"ok": True, "quota_youtube": ctx.quota_tracker.obtenir_resume()})
                return

            if path == "/api/actions/backup":
                try:
                    import backup_critique
                    cfg = ctx.lire_config()
                    out_dir = str(cfg.get("backup_dir") or "").strip() or os.path.join(ctx.dir_state, "backups_critiques")
                    keep = int(cfg.get("backup_keep", 14))
                    res = backup_critique.creer_backup_critique(
                        output_dir=out_dir,
                        chemins=ctx.construire_chemins_backup(),
                        keep=keep,
                    )
                    ctx.discord_notifier.notifier_backup_cree(res["archive"], res["taille_ko"], res["nb_fichiers"])
                    self._envoyer_json({"ok": True, "backup": res})
                except Exception as e:
                    logger.error(f"[Web UI] Critical backup error: {e}", exc_info=True)
                    self._envoyer_json({"error": str(e)}, status=HTTPStatus.BAD_REQUEST)
                return

            if path == "/api/actions/backup/import":
                if ctx.orch is not None and hasattr(ctx.orch, "est_pipeline_occupe_pour_maj"):
                    occupe, raison = ctx.orch.est_pipeline_occupe_pour_maj()
                    if occupe and not bool(body.get("forcer", False)):
                        self._envoyer_json(
                            {"error": f"Import refused while tasks are active ({raison})."},
                            status=HTTPStatus.CONFLICT,
                        )
                        return
                tmp_path = None
                try:
                    import backup_critique
                    b64 = str(body.get("archive_b64") or "")
                    if "," in b64:
                        b64 = b64.split(",", 1)[1]
                    raw_bytes = base64.b64decode(b64)
                    if not raw_bytes:
                        raise ValueError("Archive is empty.")
                    cfg = ctx.lire_config()
                    out_dir = str(cfg.get("backup_dir") or "").strip() or os.path.join(ctx.dir_state, "backups_critiques")
                    os.makedirs(ctx.dir_state, exist_ok=True)
                    tmp_path = os.path.join(ctx.dir_state, f".import_backup_{os.getpid()}_{time.time_ns()}.tar.gz")
                    with open(tmp_path, "wb") as tf:
                        tf.write(raw_bytes)
                    res = backup_critique.restaurer_backup_critique(
                        chemin_archive=tmp_path,
                        chemins=ctx.construire_chemins_backup(),
                        creer_backup_avant=True,
                        output_dir_securite=out_dir,
                    )
                    if ctx.orch is not None:
                        ctx.orch.recharger_parametres_config()
                    else:
                        ctx.discord_notifier.configurer_options(ctx.lire_config())
                    self._envoyer_json(res)
                except Exception as e:
                    logger.error(f"[Web UI] Backup import error: {e}", exc_info=True)
                    self._envoyer_json({"error": str(e)}, status=HTTPStatus.BAD_REQUEST)
                finally:
                    if tmp_path and os.path.exists(tmp_path):
                        try:
                            os.remove(tmp_path)
                        except OSError:
                            pass
                return

            if path == "/api/actions/cookies/test":
                res_ck = ctx.tester_cookies_ytdlp()
                self._envoyer_json(res_ck, status=HTTPStatus.OK)
                return

            if path == "/api/actions/discord-test":
                canal = str(body.get("canal") or "alertes").strip().lower()
                if canal not in ("alertes", "uploads", "default"):
                    canal = "alertes"
                ok, msg = ctx.discord_notifier.envoyer_test(canal=canal, is_test=True)
                self._envoyer_json(
                    {"ok": ok, "message": f"Test notification sent (#{canal})." if ok else msg},
                    status=HTTPStatus.OK if ok else HTTPStatus.BAD_REQUEST,
                )
                return

            if path == "/api/discord/test-event":
                event_id = str(body.get("event_id") or "").strip()
                override = body.get("override") if isinstance(body.get("override"), dict) else None
                ok, msg = ctx.discord_notifier.envoyer_test_evenement(event_id, override=override, is_test=True)
                self._envoyer_json(
                    {"ok": ok, "message": f"Preview '{event_id}' sent to Discord." if ok else msg},
                    status=HTTPStatus.OK if ok else HTTPStatus.BAD_REQUEST,
                )
                return

            if path == "/api/twitch/sources/test":
                try:
                    src = body.get("source")
                    login = str(body.get("login") or "").strip()
                    res_t = ctx.tester_source_twitch(src, login=login)
                    self._envoyer_json(res_t, status=HTTPStatus.OK)
                except Exception as e:
                    self._envoyer_json({"ok": False, "error": str(e), "message": str(e)}, status=HTTPStatus.BAD_REQUEST)
                return

            if path == "/api/health/ping":
                ok, msg = ctx.healthcheck_pinger.envoyer_ping()
                self._envoyer_json(
                    {"ok": ok, "message": msg, "healthchecks": ctx.healthcheck_pinger.obtenir_statut()},
                    status=HTTPStatus.OK if ok else HTTPStatus.BAD_REQUEST,
                )
                return

            if path == "/api/tools/update":
                import tool_updater
                outil = str(body.get("outil") or "").strip().lower()
                cb_occupe = ctx.orch.est_pipeline_occupe_pour_maj if ctx.orch is not None else None
                try:
                    res = tool_updater.mettre_a_jour_outil(outil, est_occupe_cb=cb_occupe)
                    self._envoyer_json(res)
                except ValueError as e:
                    self._envoyer_json({"error": str(e)}, status=HTTPStatus.BAD_REQUEST)
                except RuntimeError as e:
                    err_low = str(e).lower()
                    st = HTTPStatus.CONFLICT if ("refused" in err_low or "already in progress" in err_low) else HTTPStatus.BAD_REQUEST
                    self._envoyer_json({"error": str(e)}, status=st)
                return

            # --- Selective VOD catch-up & persistent skip ---
            if path == "/api/catchup/scan":
                if ctx.orch is None:
                    self._envoyer_json(
                        {"error": "Orchestrator not connected (standalone mode). Start the orchestrator daemon to scan VODs."},
                        status=HTTPStatus.CONFLICT,
                    )
                    return
                try:
                    streamers_sel = body.get("streamers")
                    if streamers_sel is not None and not isinstance(streamers_sel, list):
                        raise ValueError("Parameter 'streamers' must be a list.")
                    limite = max(1, min(int(body.get("limite", 15)), 50))
                    res = ctx.orch.scanner_vods_streamers(cles_streamers=streamers_sel or None, limite=limite)
                    self._envoyer_json({"ok": True, **res})
                except Exception as e:
                    logger.error(f"[Web Catch-up] VOD scan error: {e}", exc_info=True)
                    self._envoyer_json({"error": str(e)}, status=HTTPStatus.BAD_REQUEST)
                return

            if path == "/api/catchup/skip":
                try:
                    vod_id = str(body.get("vod_id") or body.get("id") or "").strip()
                    ignorer = bool(body.get("skip", True))
                    maj = ctx.definir_vod_ignoree(vod_id, ignorer=ignorer, meta=body)
                    self._envoyer_json({
                        "ok": True,
                        "vod_id": vod_id,
                        "skipped": ignorer,
                        "nb_ignorees": len(maj),
                    })
                except Exception as e:
                    self._envoyer_json({"error": str(e)}, status=HTTPStatus.BAD_REQUEST)
                return

            if path == "/api/catchup/run":
                if ctx.orch is None:
                    self._envoyer_json(
                        {"error": "Orchestrator not connected (standalone mode). Start the orchestrator daemon to run catch-up."},
                        status=HTTPStatus.CONFLICT,
                    )
                    return
                try:
                    vods_sel = body.get("vods") or []
                    res = ctx.orch.lancer_rattrapage_cible(vods_sel)
                    self._envoyer_json({"ok": True, **res}, status=HTTPStatus.ACCEPTED)
                except Exception as e:
                    self._envoyer_json({"error": str(e)}, status=HTTPStatus.BAD_REQUEST)
                return

            # --- Streamers CRUD (create) ---
            if path == "/api/streamers":
                try:
                    nouveau = normaliser_et_valider_streamer(body)
                except ValueError as e:
                    self._envoyer_json({"error": str(e)}, status=HTTPStatus.BAD_REQUEST)
                    return
                liste = ctx.lire_streamers()
                cle_new = f"{nouveau['nom']}_{nouveau['plateforme']}".lower()
                if any(f"{s.get('nom')}_{s.get('plateforme')}".lower() == cle_new for s in liste):
                    self._envoyer_json(
                        {"error": f"Streamer '{nouveau['nom']}' on {nouveau['plateforme']} already exists."},
                        status=HTTPStatus.CONFLICT,
                    )
                    return
                liste.append(nouveau)
                ctx.ecrire_streamers(liste)
                logger.info(f"[Web UI] Streamer added: {nouveau['nom']} ({nouveau['plateforme']})")
                self._envoyer_json({"ok": True, "streamer": nouveau, "streamers": liste}, status=HTTPStatus.CREATED)
                return

            # --- OCR Control & Preview ---
            if path == "/api/ocr/preview-youtube":
                try:
                    job_id = ctx.ocr_jobs.lancer_preview_youtube(
                        video_url_ou_id=body.get("video", ""),
                        profil=body.get("profil", "auto"),
                        lang=body.get("lang", "auto"),
                        format_affichage=body.get("format", "auto"),
                        quality=int(body.get("quality", 720)),
                        force_ocr=bool(body.get("force_ocr", False)),
                        deep_scan_sec=float(body.get("deep_scan_sec", 0.0)),
                        capture_crops=bool(body.get("capture_crops", True)),
                    )
                    self._envoyer_json({"ok": True, "job_id": job_id}, status=HTTPStatus.ACCEPTED)
                except Exception as e:
                    self._envoyer_json({"error": str(e)}, status=HTTPStatus.BAD_REQUEST)
                return

            if path == "/api/ocr/preview-local":
                try:
                    job_id = ctx.ocr_jobs.lancer_preview_local(
                        chemin_video=ctx.verifier_chemin_dans_base(body.get("chemin_video", "")),
                        profil=body.get("profil", "auto"),
                        lang=body.get("lang", "auto"),
                        format_affichage=body.get("format", "auto"),
                        deep_scan_sec=float(body.get("deep_scan_sec", 0.0)),
                        capture_crops=bool(body.get("capture_crops", True)),
                    )
                    self._envoyer_json({"ok": True, "job_id": job_id}, status=HTTPStatus.ACCEPTED)
                except Exception as e:
                    self._envoyer_json({"error": str(e)}, status=HTTPStatus.BAD_REQUEST)
                return

            if path == "/api/ocr/apply-youtube":
                try:
                    import ow2_chapters
                    import retro_chapitres
                    video_id = retro_chapitres.extraire_video_id(body.get("video_id", ""))
                    bloc_chapitres = str(body.get("bloc_chapitres") or "").strip()
                    if len([l for l in bloc_chapitres.splitlines() if l.strip()]) < 2:
                        raise ValueError("At least 2 chapter lines are required to update YouTube.")

                    youtube = retro_chapitres.creer_client_youtube()
                    item = retro_chapitres.recuperer_infos_video_yt(youtube, video_id)
                    snippet = item["snippet"]
                    desc_actuelle = snippet.get("description", "")
                    nouvelle_desc, _ = ow2_chapters.mettre_a_jour_description_chapitres(desc_actuelle, bloc_chapitres)

                    if nouvelle_desc == desc_actuelle:
                        self._envoyer_json({"ok": True, "message": "YouTube description is already up to date.", "backup": ""})
                        return

                    chemin_backup = retro_chapitres.sauvegarder_backup_description(video_id, snippet, nouvelle_desc)
                    retro_chapitres.appliquer_description_youtube(youtube, video_id, snippet, nouvelle_desc)
                    nb_ch = len([l for l in bloc_chapitres.splitlines() if l.strip()])
                    pl_jid = ctx.pipeline_tracker.find_latest_ocr_for_video(video_id)
                    if pl_jid:
                        ctx.pipeline_tracker.update_completed_step(
                            pl_jid,
                            "apply_chapters",
                            status="done",
                            detail=f"Applied {nb_ch} chapter(s) to {video_id}",
                            outcome="applied",
                            done_detail=f"Applied ({video_id})",
                            video_id=video_id,
                            url_youtube=f"https://youtu.be/{video_id}",
                        )
                        ctx.persister_pipeline_si_possible()
                    logger.info(f"[Web OCR] Chapters applied on YouTube ({video_id}) | Backup: {os.path.basename(chemin_backup)}")
                    self._envoyer_json({
                        "ok": True,
                        "message": f"YouTube description updated for {video_id}.",
                        "backup": os.path.basename(chemin_backup),
                        "nouvelle_description": nouvelle_desc,
                    })
                except Exception as e:
                    logger.error(f"[Web OCR] YouTube apply failed: {e}", exc_info=True)
                    self._envoyer_json({"error": str(e)}, status=HTTPStatus.BAD_REQUEST)
                return

            if path == "/api/ocr/save-cache":
                try:
                    cache_path = ctx.sauvegarder_cache_chapitres_local(
                        body.get("chemin_video", ""),
                        body.get("bloc_chapitres", ""),
                    )
                    chemin_abs = os.path.abspath(os.path.expanduser(str(body.get("chemin_video") or "").strip()))
                    pl_jid = ctx.pipeline_tracker.find_latest_ocr_for_path(chemin_abs)
                    if pl_jid:
                        ctx.pipeline_tracker.update_completed_step(
                            pl_jid,
                            "apply_chapters",
                            status="done",
                            detail=f"Saved {os.path.basename(cache_path)}",
                            outcome="cached",
                            done_detail="Cache saved",
                        )
                        ctx.persister_pipeline_si_possible()
                    logger.info(f"[Web OCR] Chapter cache saved: {os.path.basename(cache_path)}")
                    self._envoyer_json({"ok": True, "cache_path": os.path.basename(cache_path)})
                except Exception as e:
                    self._envoyer_json({"error": str(e)}, status=HTTPStatus.BAD_REQUEST)
                return

            if path == "/api/ocr/test-image":
                try:
                    b64 = str(body.get("image_b64") or "")
                    if "," in b64:
                        b64 = b64.split(",", 1)[1]
                    img_bytes = base64.b64decode(b64)
                    if not img_bytes:
                        raise ValueError("Empty image payload.")
                    res = ctx.ocr_jobs.tester_image_unique(
                        image_bytes=img_bytes,
                        filename=str(body.get("filename") or "capture.png"),
                        profil=str(body.get("profil") or "auto"),
                        lang=str(body.get("lang") or "ko"),
                        format_affichage=str(body.get("format") or "ko_en"),
                    )
                    self._envoyer_json({"ok": True, "result": res})
                except Exception as e:
                    logger.error(f"[Web OCR] Image test error: {e}", exc_info=True)
                    self._envoyer_json({"error": str(e)}, status=HTTPStatus.BAD_REQUEST)
                return

            if path == "/api/ocr/sync-maps":
                try:
                    if ctx.orch is not None and hasattr(ctx.orch, "executer_sync_maps_overfast"):
                        ajoutees = ctx.orch.executer_sync_maps_overfast(timeout=15)
                    else:
                        import ow2_chapters
                        ajoutees = ow2_chapters.synchroniser_maps_overfast(ctx.fichier_maps)
                    self._envoyer_json({
                        "ok": True,
                        "ajoutees": ajoutees,
                        "message": f"{len(ajoutees)} new map(s) added." if ajoutees else "ow2_maps.json is already up to date.",
                    })
                except Exception as e:
                    self._envoyer_json({"error": str(e)}, status=HTTPStatus.BAD_REQUEST)
                return

            if path == "/api/ocr/update-map-ko":
                try:
                    import ow2_chapters
                    maj = ow2_chapters.mettre_a_jour_traduction_map_ko(
                        body.get("map_id", ""),
                        body.get("nom_ko", ""),
                        chemin_json=ctx.fichier_maps,
                    )
                    self._envoyer_json({"ok": True, "map": maj, "message": f"{maj['en']} → {maj['ko']} saved."})
                except Exception as e:
                    self._envoyer_json({"error": str(e)}, status=HTTPStatus.BAD_REQUEST)
                return

            self._envoyer_json({"error": f"Unknown POST route: {path}"}, status=HTTPStatus.NOT_FOUND)

        def do_PUT(self):
            if not self._verifier_auth():
                return
            parsed = urlparse(self.path)
            path = parsed.path

            try:
                body = self._lire_json_body()
            except Exception as e:
                self._envoyer_json({"error": f"Invalid JSON: {e}"}, status=HTTPStatus.BAD_REQUEST)
                return

            # Update existing streamer (/api/streamers/<nom>_<plateforme>)
            if path.startswith("/api/streamers/"):
                cle_cible = unquote(path[len("/api/streamers/"):]).strip("/").lower()
                try:
                    modifie = normaliser_et_valider_streamer(body)
                except ValueError as e:
                    self._envoyer_json({"error": str(e)}, status=HTTPStatus.BAD_REQUEST)
                    return

                liste = ctx.lire_streamers()
                idx_trouve = None
                for i, s in enumerate(liste):
                    if f"{s.get('nom')}_{s.get('plateforme')}".lower() == cle_cible:
                        idx_trouve = i
                        break
                if idx_trouve is None:
                    self._envoyer_json({"error": f"Streamer not found: {cle_cible}"}, status=HTTPStatus.NOT_FOUND)
                    return

                cle_nouv = f"{modifie['nom']}_{modifie['plateforme']}".lower()
                if cle_nouv != cle_cible and any(
                    f"{s.get('nom')}_{s.get('plateforme')}".lower() == cle_nouv for s in liste
                ):
                    self._envoyer_json({"error": "A streamer with this name and platform already exists."}, status=HTTPStatus.CONFLICT)
                    return

                liste[idx_trouve] = modifie
                ctx.ecrire_streamers(liste)
                logger.info(f"[Web UI] Streamer updated: {modifie['nom']} ({modifie['plateforme']})")
                self._envoyer_json({"ok": True, "streamer": modifie, "streamers": liste})
                return

            # Safe update of config.json settings
            if path == "/api/config":
                cfg = ctx.lire_config()
                modifs = 0
                for cle, (type_cible, _defaut) in CLES_CONFIG_EDITABLES.items():
                    if cle not in body:
                        continue
                    val = body[cle]
                    try:
                        if type_cible is bool:
                            cfg[cle] = bool(val)
                        elif type_cible is int:
                            if isinstance(val, bool):
                                raise ValueError("Boolean not allowed for int")
                            i_val = int(val)
                            if cle == "yt_dlp_pause_every_n" and i_val < 0:
                                raise ValueError("Must be >= 0")
                            if cle == "web_ui_port" and not 1 <= i_val <= 65535:
                                raise ValueError("Port out of range")
                            cfg[cle] = i_val
                        elif type_cible is float:
                            if isinstance(val, bool):
                                raise ValueError("Boolean not allowed for float")
                            f_val = float(val)
                            if not math.isfinite(f_val):
                                raise ValueError("Must be finite")
                            if cle in (
                                "yt_dlp_delay_min_sec",
                                "yt_dlp_delay_max_sec",
                                "yt_dlp_pause_min_sec",
                                "yt_dlp_pause_max_sec",
                            ) and f_val < 0.0:
                                raise ValueError("Must be >= 0")
                            cfg[cle] = f_val
                        else:
                            if cle == "yt_dlp_proxy":
                                if val is None:
                                    s_val = ""
                                elif isinstance(val, str):
                                    s_val = valider_url_proxy(val)
                                else:
                                    raise ValueError("Invalid proxy URL")
                            else:
                                s_val = str(val).strip()
                                if cle == "yt_dlp_cookies_browser" and s_val:
                                    s_val = valider_spec_cookies_browser(s_val)
                                elif cle == "yt_dlp_cookies_file" and s_val:
                                    # yt-dlp and the cookie import both write to this path
                                    if not s_val.lower().endswith(".txt") or any(ord(c) < 32 for c in s_val):
                                        raise ValueError("Cookies file must be a .txt file")
                                elif cle == "web_ui_host":
                                    if not s_val or any(c.isspace() for c in s_val):
                                        raise ValueError("Invalid listen address")
                            cfg[cle] = s_val
                        modifs += 1
                    except (ValueError, TypeError):
                        self._envoyer_json({"error": f"Invalid value for '{cle}'"}, status=HTTPStatus.BAD_REQUEST)
                        return
                if ("yt_dlp_delay_min_sec" in body or "yt_dlp_delay_max_sec" in body) and (
                    float(cfg.get("yt_dlp_delay_max_sec", 45.0)) < float(cfg.get("yt_dlp_delay_min_sec", 15.0))
                ):
                    self._envoyer_json(
                        {"error": "Invalid value for 'yt_dlp_delay_max_sec': must be >= yt_dlp_delay_min_sec"},
                        status=HTTPStatus.BAD_REQUEST,
                    )
                    return
                if ("yt_dlp_pause_min_sec" in body or "yt_dlp_pause_max_sec" in body) and (
                    float(cfg.get("yt_dlp_pause_max_sec", 240.0)) < float(cfg.get("yt_dlp_pause_min_sec", 120.0))
                ):
                    self._envoyer_json(
                        {"error": "Invalid value for 'yt_dlp_pause_max_sec': must be >= yt_dlp_pause_min_sec"},
                        status=HTTPStatus.BAD_REQUEST,
                    )
                    return
                ecrire_json_atomique(ctx.fichier_config, cfg, garder_backup=True)
                if ctx.orch is not None:
                    ctx.orch.recharger_parametres_config()
                else:
                    ctx.discord_notifier.configurer_options(cfg)
                logger.info(f"[Web UI] Configuration updated ({modifs} setting(s)).")
                self._envoyer_json({"ok": True, "config": cfg})
                return

            # Update Discord events & templates
            if path == "/api/discord/config":
                cfg = ctx.lire_config()
                if "actif" in body:
                    cfg["discord_notifications_activer"] = bool(body["actif"])
                if "username" in body:
                    cfg["discord_username"] = str(body["username"] or "VOD Orchestrator").strip()[:80] or "VOD Orchestrator"
                if "mention_alertes" in body:
                    cfg["discord_mention_alertes"] = str(body["mention_alertes"] or "").strip()[:120]
                if "allow_pytest_notifications" in body:
                    cfg["discord_allow_pytest_notifications"] = bool(body["allow_pytest_notifications"])

                evs_in = body.get("evenements")
                if isinstance(evs_in, dict):
                    propres = {}
                    for eid, ov in evs_in.items():
                        if eid not in EVENEMENTS_DISCORD_DEFAUT or not isinstance(ov, dict):
                            continue
                        canal = str(ov.get("canal") or EVENEMENTS_DISCORD_DEFAUT[eid]["canal"]).strip().lower()
                        if canal not in ("uploads", "alertes", "default"):
                            canal = EVENEMENTS_DISCORD_DEFAUT[eid]["canal"]
                        propres[eid] = {
                            "actif": bool(ov.get("actif", EVENEMENTS_DISCORD_DEFAUT[eid]["actif"])),
                            "canal": canal,
                            "mention": bool(ov.get("mention", EVENEMENTS_DISCORD_DEFAUT[eid]["mention"])),
                            "titre": str(ov.get("titre") or EVENEMENTS_DISCORD_DEFAUT[eid]["titre"]).strip()[:240],
                            "corps": str(ov.get("corps") if ov.get("corps") is not None else EVENEMENTS_DISCORD_DEFAUT[eid]["corps"]).strip()[:1600],
                        }
                    cfg["discord_events"] = propres

                ecrire_json_atomique(ctx.fichier_config, cfg, garder_backup=True)
                if ctx.orch is not None:
                    ctx.orch.recharger_parametres_config()
                else:
                    ctx.discord_notifier.configurer_options(cfg)
                logger.info("[Web UI] Discord customization saved and hot-reloaded.")
                self._envoyer_json({
                    "ok": True,
                    "statut": ctx.discord_notifier.statut_configuration(),
                    **ctx.discord_notifier.exporter_schema_evenements(),
                })
                return

            # Update Twitch recovery sources (built-in + custom)
            if path == "/api/twitch/sources":
                try:
                    norm = ctx.enregistrer_sources_twitch(body.get("sources"))
                    logger.info(f"[Web UI] Twitch sources updated ({sum(1 for s in norm if s.get('actif'))}/{len(norm)} active).")
                    self._envoyer_json({"ok": True, "sources": norm})
                except Exception as e:
                    self._envoyer_json({"error": str(e)}, status=HTTPStatus.BAD_REQUEST)
                return

            self._envoyer_json({"error": f"Unknown PUT route: {path}"}, status=HTTPStatus.NOT_FOUND)

        def do_DELETE(self):
            if not self._verifier_auth():
                return
            self._vider_corps()
            parsed = urlparse(self.path)
            path = parsed.path

            if path.startswith("/api/streamers/"):
                cle_cible = unquote(path[len("/api/streamers/"):]).strip("/").lower()
                liste = ctx.lire_streamers()
                nouvelle = [s for s in liste if f"{s.get('nom')}_{s.get('plateforme')}".lower() != cle_cible]
                if len(nouvelle) == len(liste):
                    self._envoyer_json({"error": f"Streamer not found: {cle_cible}"}, status=HTTPStatus.NOT_FOUND)
                    return
                ctx.ecrire_streamers(nouvelle)
                logger.info(f"[Web UI] Streamer deleted: {cle_cible}")
                self._envoyer_json({"ok": True, "streamers": nouvelle})
                return

            self._envoyer_json({"error": f"Unknown DELETE route: {path}"}, status=HTTPStatus.NOT_FOUND)

    return WebUIHandler


# ==============================================================================
# 5. SERVER LIFECYCLE & STANDALONE ENTRYPOINT
# ==============================================================================

class _QuietThreadingHTTPServer(ThreadingHTTPServer):
    """ThreadingHTTPServer that silently ignores client disconnect errors (WinError 10053/10054/BrokenPipe)."""

    daemon_threads = True

    def handle_error(self, request, client_address):
        exc_type, exc_val, _ = sys.exc_info()
        if exc_type is not None and issubclass(
            exc_type, (ConnectionAbortedError, ConnectionResetError, BrokenPipeError, TimeoutError)
        ):
            logger.debug(f"[HTTP] Connection aborted by client {client_address}: {exc_val}")
            return
        super().handle_error(request, client_address)


def est_hote_loopback(host):
    """True only for addresses reachable from this machine alone ("" and 0.0.0.0 mean all interfaces)."""
    h = str(host or "").strip().lower()
    if h == "localhost":
        return True
    try:
        return ipaddress.ip_address(h).is_loopback
    except ValueError:
        return False


class ServeurWebUI:
    def __init__(self, host="127.0.0.1", port=8080, orchestrateur_mod=None, auth_token=""):
        self.host = host
        self.port = int(port)
        self.ctx = WebUIContext(orchestrateur_mod=orchestrateur_mod, auth_token=auth_token)
        if not self.ctx.auth_token and not est_hote_loopback(self.host):
            logger.error(
                f"[Web UI] Network access refused on {self.host or '(all interfaces)'}:{self.port}: no access token. "
                "Listening on 127.0.0.1 only. Set 'web_ui_token' in secrets.json (or ORCH_WEB_TOKEN), then restart."
            )
            self.host = "127.0.0.1"
        handler_cls = _creer_handler(self.ctx)
        self.httpd = _QuietThreadingHTTPServer((self.host, self.port), handler_cls)
        self.httpd.daemon_threads = True
        self.port_reel = self.httpd.server_address[1]
        self._thread = None

    def demarrer(self):
        if getattr(self.ctx, "_owns_health", False):
            self.ctx.system_health.demarrer()
        self._thread = threading.Thread(
            target=self.httpd.serve_forever,
            kwargs={"poll_interval": 0.5},
            name="WebUI",
            daemon=True,
        )
        self._thread.start()
        return self

    def arreter(self):
        self.ctx.stop_event.set()
        if getattr(self.ctx, "_owns_health", False):
            self.ctx.system_health.arreter()
        try:
            self.httpd.shutdown()
            self.httpd.server_close()
        except Exception:
            pass


def demarrer_serveur_web(host="127.0.0.1", port=8080, orchestrateur_mod=None, auth_token=""):
    srv = ServeurWebUI(host=host, port=port, orchestrateur_mod=orchestrateur_mod, auth_token=auth_token)
    srv.demarrer()
    return srv


def main():
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(message)s",
        datefmt="%H:%M:%S",
    )
    chemins = resoudre_chemins_runtime(DIR_SCRIPT)
    cfg = {}
    try:
        data, _ = lire_json_avec_secours(chemins["fichier_config"], autoriser_backup=True, type_attendu=dict)
        if isinstance(data, dict):
            cfg = data
    except Exception:
        pass

    host_defaut = os.environ.get("ORCH_WEB_HOST") or str(cfg.get("web_ui_host") or "127.0.0.1").strip() or "127.0.0.1"
    port_defaut = int(os.environ.get("ORCH_WEB_PORT") or cfg.get("web_ui_port") or 8080)

    parser = argparse.ArgumentParser(description="Local Web UI dashboard for VOD Orchestrator (standalone mode).")
    parser.add_argument("--host", default=host_defaut)
    parser.add_argument("--port", type=int, default=port_defaut)
    args = parser.parse_args()

    srv = demarrer_serveur_web(host=args.host, port=args.port)
    print("=== VOD Orchestrator Web UI (standalone mode) ===")
    print(f"  Local   : http://127.0.0.1:{srv.port_reel}")
    if srv.host in ("0.0.0.0", "::"):
        ip_lan = detecter_ip_lan_locale()
        if ip_lan:
            print(f"  LAN/VPN : http://{ip_lan}:{srv.port_reel}")
    elif not est_hote_loopback(srv.host):
        print(f"  Network : http://{srv.host}:{srv.port_reel}")
    if srv.ctx.auth_token:
        print("  Security: token authentication active (ORCH_WEB_TOKEN / secrets.json).")
    elif srv.ctx.auth_verrouillee:
        print("  [!] Locked: secrets.json is unreadable. Fix the file, then restart.")
    elif srv.host != args.host:
        print("  [!] LAN/VPN access refused: set 'web_ui_token' in secrets.json (or ORCH_WEB_TOKEN), then restart.")
    print("Press Ctrl+C to stop.")
    try:
        while True:
            time.sleep(1.0)
    except KeyboardInterrupt:
        print("\nStopping Web UI server...")
    finally:
        srv.arreter()


if __name__ == "__main__":
    main()
