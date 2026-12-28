import os
import re
import sys
import json
import time
import random
import shutil
import logging
import argparse
import tempfile
import subprocess
from datetime import datetime
from urllib.parse import urlparse, parse_qs

from ow2_chapters import (
    FICHIER_MAPS_DEFAUT,
    MoteurOCR,
    detecter_chapitres_video,
    mettre_a_jour_description_chapitres,
    parser_roi_str,
    synchroniser_maps_overfast,
    traduire_chapitres_existants,
)
from vod_common import (
    COUT_YT_PLAYLIST_LIST,
    COUT_YT_VIDEO_LIST,
    COUT_YT_VIDEO_UPDATE,
    YouTubeQuotaTracker,
    detecter_type_erreur_quota_youtube,
    deviner_config_chapitres_depuis_titre,
    ecrire_json_atomique,
    ecrire_texte_atomique,
    extraire_date_vod,
    lire_json_avec_secours,
    masquer_credentials_url,
    resoudre_chemins_runtime,
    valider_spec_cookies_browser,
    valider_url_proxy,
    valider_video_id_youtube,
    verifier_permissions_secrets,
)
from process_runner import executer_commande_streamee, parser_progression_ytdlp_detaillee

logger = logging.getLogger("OrchestrateurVOD.RetroChapitres")

DIR_SCRIPT = os.path.dirname(os.path.abspath(__file__))
CHEMINS = resoudre_chemins_runtime(DIR_SCRIPT)
FICHIER_CLIENT_SECRETS = CHEMINS["fichier_client_secrets"]
FICHIER_YT_TOKEN = CHEMINS["fichier_yt_chapters_token"]
FICHIER_CONFIG = CHEMINS["fichier_config"]
FICHIER_STREAMERS = CHEMINS["fichier_streamers"]
FICHIER_QUOTA = CHEMINS["fichier_quota"]
FICHIER_MAPS_RUNTIME = CHEMINS["fichier_maps"] if os.path.isfile(CHEMINS["fichier_maps"]) else FICHIER_MAPS_DEFAUT
DIR_BACKUPS = CHEMINS["dir_backups"]

SCOPES_YOUTUBE = ["https://www.googleapis.com/auth/youtube"]
quota_tracker = YouTubeQuotaTracker(FICHIER_QUOTA)

DELAI_MIN_DEFAUT = 15.0
DELAI_MAX_DEFAUT = 45.0
PAUSE_EVERY_DEFAUT = 12
PAUSE_MIN_DEFAUT = 120.0
PAUSE_MAX_DEFAUT = 240.0


class YtDlpAuthError(RuntimeError):
    """Raised when yt-dlp fails due to invalid/expired/missing YouTube cookies or bot check."""


class YtDlpBlockedError(RuntimeError):
    """Raised when yt-dlp is blocked by YouTube with HTTP 403 Forbidden."""


# ==============================================================================
# 1. EXTRACTION IDs YOUTUBE & DÉTECTION AUTO DE LA LANGUE DU STREAMER
# ==============================================================================

def extraire_video_id(url_ou_id):
    s = str(url_ou_id).strip()
    candidat = valider_video_id_youtube(s)
    if candidat:
        return candidat
    parsed = urlparse(s)
    if parsed.hostname and "youtu.be" in parsed.hostname:
        candidat = valider_video_id_youtube(parsed.path.lstrip("/").split("/")[0])
        if candidat:
            return candidat
    qs = parse_qs(parsed.query)
    if "v" in qs and qs["v"]:
        candidat = valider_video_id_youtube(qs["v"][0])
        if candidat:
            return candidat
    m = re.search(r"/(?:shorts|live|embed)/([A-Za-z0-9_-]{11})(?:[/?#]|$)", parsed.path)
    if m:
        return m.group(1)
    raise ValueError(f"Unable to extract a valid YouTube video ID from: {url_ou_id}")


def extraire_playlist_id(url_ou_id):
    s = str(url_ou_id).strip()
    if "://" not in s and "list=" not in s:
        return s
    parsed = urlparse(s)
    qs = parse_qs(parsed.query)
    if "list" in qs and qs["list"]:
        return qs["list"][0]
    raise ValueError(f"Unable to extract a valid YouTube playlist ID from: {url_ou_id}")


def deviner_langue_et_format(titre_video):
    """
    Détermine `(lang_ocr, format_affichage)` depuis le titre de la vidéo en
    s'appuyant sur `streamers.json` (incluant Asking, kermit, MN3, Proud, etc.).
    """
    return deviner_config_chapitres_depuis_titre(titre_video, FICHIER_STREAMERS)


def est_erreur_quota_http(exc):
    """
    Détecte une erreur de quota YouTube Data API v3 (HTTP 403 quotaExceeded / dailyLimitExceeded)
    et retourne le type ('quota', 'upload_limit') ou None.
    """
    status = getattr(getattr(exc, "resp", None), "status", None)
    contenu = ""
    raw = getattr(exc, "content", None)
    if isinstance(raw, bytes):
        contenu = raw.decode("utf-8", errors="replace")
    elif raw:
        contenu = str(raw)
    texte = f"{exc}\n{contenu}"
    type_q = detecter_type_erreur_quota_youtube(texte)
    if type_q:
        return type_q
    if status == 403 and "quota" in texte.lower():
        return "quota"
    return None


# ==============================================================================
# 2. CLIENT YOUTUBE DATA API v3 (TOKEN SÉPARÉ + BACKUP AVANT ÉCRITURE)
# ==============================================================================

def creer_client_youtube(
    fichier_secrets=FICHIER_CLIENT_SECRETS,
    fichier_token=FICHIER_YT_TOKEN,
    oauth_port=0,
    no_browser=False,
):
    try:
        from google.auth.transport.requests import Request
        from google.oauth2.credentials import Credentials
        from google_auth_oauthlib.flow import InstalledAppFlow
        from googleapiclient.discovery import build
    except ImportError as e:
        raise RuntimeError(
            "Google API libraries are not installed. Run:\n"
            "  pip install -r requirements.txt"
        ) from e

    if not os.path.isfile(fichier_secrets):
        raise FileNotFoundError(
            f"File not found: {fichier_secrets}\n"
            "Place client_secrets.json in the project directory or set ORCH_SECRETS_DIR."
        )

    verifier_permissions_secrets([fichier_secrets, fichier_token])

    creds = None
    if os.path.isfile(fichier_token):
        creds = Credentials.from_authorized_user_file(fichier_token, SCOPES_YOUTUBE)

    if not creds or not creds.valid:
        if creds and creds.expired and creds.refresh_token:
            creds.refresh(Request())
        else:
            flow = InstalledAppFlow.from_client_secrets_file(fichier_secrets, SCOPES_YOUTUBE)
            if no_browser:
                logger.info(
                    f"[YouTube API] Headless OAuth mode (port={oauth_port}). "
                    f"Over SSH, forward the port: ssh -L {oauth_port or 8080}:localhost:{oauth_port or 8080} <host>"
                )
            creds = flow.run_local_server(port=int(oauth_port), open_browser=(not no_browser))
        ecrire_texte_atomique(fichier_token, creds.to_json(), permissions=0o600)
        logger.info(f"[YouTube API] OAuth token saved (0600) to {fichier_token}")

    return build("youtube", "v3", credentials=creds)


def recuperer_infos_video_yt(youtube, video_id):
    resp = youtube.videos().list(part="snippet,status,contentDetails", id=video_id).execute()
    quota_tracker.enregistrer_consommation("retro_chapitres", "videos.list", COUT_YT_VIDEO_LIST)
    items = resp.get("items", [])
    if not items:
        raise RuntimeError(f"Video not found or inaccessible on YouTube: {video_id}")
    return items[0]


def lister_videos_playlist_yt(youtube, playlist_id):
    videos = []
    page_token = None
    while True:
        resp = youtube.playlistItems().list(
            part="snippet,contentDetails",
            playlistId=playlist_id,
            maxResults=50,
            pageToken=page_token,
        ).execute()
        quota_tracker.enregistrer_consommation("retro_chapitres", "playlistItems.list", COUT_YT_PLAYLIST_LIST)
        for item in resp.get("items", []):
            vid = item.get("contentDetails", {}).get("videoId")
            titre = item.get("snippet", {}).get("title", "")
            if vid:
                videos.append((vid, titre))
        page_token = resp.get("nextPageToken")
        if not page_token:
            break
    return videos


def sauvegarder_backup_description(video_id, snippet_original, nouvelle_description):
    os.makedirs(DIR_BACKUPS, exist_ok=True)
    vid_sur = valider_video_id_youtube(video_id) or re.sub(r"[^A-Za-z0-9_-]+", "_", str(video_id))
    horodatage = datetime.now().strftime("%Y%m%d_%H%M%S")
    chemin = os.path.join(DIR_BACKUPS, f"{vid_sur}_{horodatage}.json")
    payload = {
        "video_id": video_id,
        "backup_date": datetime.now().isoformat(timespec="seconds"),
        "title": snippet_original.get("title", ""),
        "original_description": snippet_original.get("description", ""),
        "new_description": nouvelle_description,
        "snippet_original": {
            k: snippet_original[k]
            for k in ("title", "description", "categoryId", "tags", "defaultLanguage", "defaultAudioLanguage")
            if k in snippet_original
        },
    }
    ecrire_json_atomique(chemin, payload)
    return chemin


def appliquer_description_youtube(youtube, video_id, snippet_original, nouvelle_description):
    snippet_update = {
        "title": snippet_original["title"],
        "categoryId": snippet_original.get("categoryId", "20"),
        "description": nouvelle_description,
    }
    for cle_opt in ("tags", "defaultLanguage", "defaultAudioLanguage"):
        if cle_opt in snippet_original and snippet_original[cle_opt]:
            snippet_update[cle_opt] = snippet_original[cle_opt]

    body = {
        "id": video_id,
        "snippet": snippet_update,
    }
    youtube.videos().update(part="snippet", body=body).execute()
    quota_tracker.enregistrer_consommation("retro_chapitres", "videos.update", COUT_YT_VIDEO_UPDATE)


def restaurer_depuis_backup(chemin_backup, apply=False, oauth_port=0, no_browser=False):
    with open(chemin_backup, "r", encoding="utf-8") as f:
        data = json.load(f)

    video_id = data["video_id"]
    snippet_orig = data["snippet_original"]
    desc_orig = data["original_description"]

    print(f"Backup: {chemin_backup}")
    print(f"Video : {video_id} ({data.get('title', '')})")
    print("\n--- Original description to restore ---")
    print(desc_orig)
    print("---------------------------------------")

    if not apply:
        print("\n[DRY-RUN] No changes sent. Pass --apply to restore on YouTube.")
        return

    youtube = creer_client_youtube(oauth_port=oauth_port, no_browser=no_browser)
    appliquer_description_youtube(youtube, video_id, snippet_orig, desc_orig)
    logger.info(f"[Restore] Original description restored for {video_id}.")


# ==============================================================================
# 3. TÉLÉCHARGEMENT LÉGER TEMPORAIRE (VIDÉO SEULE 480p-720p VIA YT-DLP)
# ==============================================================================

def _charger_config_retro(chemin_config=None):
    cfg_path = chemin_config or FICHIER_CONFIG
    if cfg_path and os.path.isfile(cfg_path):
        try:
            data, _ = lire_json_avec_secours(cfg_path, autoriser_backup=True, type_attendu=dict)
            if isinstance(data, dict):
                return data
        except Exception:
            pass
    return {}


def resoudre_proxy_ytdlp(proxy=None, chemin_config=None):
    """
    Resolves the yt-dlp proxy URL with priority:
    1. Explicit `proxy` argument
    2. `ORCH_YTDLP_PROXY` environment variable
    3. `yt_dlp_proxy` in `config.json`
    4. "" (direct connection)
    Always validates the resolved value via `valider_url_proxy`.
    """
    candidat = ""
    if proxy is not None and str(proxy) != "":
        candidat = str(proxy)
    else:
        env_val = os.environ.get("ORCH_YTDLP_PROXY", "")
        if env_val != "":
            candidat = env_val
        else:
            cfg = _charger_config_retro(chemin_config=chemin_config)
            cfg_val = cfg.get("yt_dlp_proxy")
            if cfg_val is not None and str(cfg_val) != "":
                candidat = str(cfg_val)
    return valider_url_proxy(candidat)


def calculer_attente_lot(
    nb_telechargements,
    telechargement_effectue,
    delay_fixe=None,
    delay_min=DELAI_MIN_DEFAUT,
    delay_max=DELAI_MAX_DEFAUT,
    pause_every=PAUSE_EVERY_DEFAUT,
    pause_min=PAUSE_MIN_DEFAUT,
    pause_max=PAUSE_MAX_DEFAUT,
    rng=None,
):
    """
    Computes the wait duration before the next batch video: returns `(secondes, est_pause_longue)`.
    - Returns `(0.0, False)` if no yt-dlp download occurred (`telechargement_effectue` is False).
    - If `delay_fixe` is explicitly set (not None):
      - `<= 0` disables all waits -> `(0.0, False)`.
      - `> 0` returns exact `(float(delay_fixe), False)`.
    - Otherwise inserts a long pause every `pause_every` downloads (`0` = disabled),
      or a random delay between `delay_min` and `delay_max`.
    """
    if not telechargement_effectue:
        return 0.0, False

    if delay_fixe is not None:
        d = float(delay_fixe)
        return (d, False) if d > 0.0 else (0.0, False)

    uniform_fn = rng.uniform if rng is not None else random.uniform

    p_every = int(pause_every or 0)
    if p_every > 0 and int(nb_telechargements) > 0 and (int(nb_telechargements) % p_every == 0):
        p_min = max(0.0, float(pause_min))
        p_max = max(p_min, float(pause_max))
        if p_max <= 0.0:
            return 0.0, False
        return round(uniform_fn(p_min, p_max), 2), True

    d_min = max(0.0, float(delay_min))
    d_max = max(d_min, float(delay_max))
    if d_max <= 0.0:
        return 0.0, False
    return round(uniform_fn(d_min, d_max), 2), False


def resoudre_config_pacing(args=None, chemin_config=None):
    """Resolves batch pacing parameters from config.json defaults and CLI overrides."""
    cfg = _charger_config_retro(chemin_config=chemin_config)

    def _cfg_float(cle, defaut):
        try:
            v = cfg.get(cle)
            return max(0.0, float(v)) if v is not None else defaut
        except (TypeError, ValueError):
            return defaut

    def _cfg_int(cle, defaut):
        try:
            v = cfg.get(cle)
            return max(0, int(v)) if v is not None else defaut
        except (TypeError, ValueError):
            return defaut

    delay_fixe = getattr(args, "delay", None) if args is not None else None
    delay_min = getattr(args, "delay_min", None) if args is not None else None
    delay_max = getattr(args, "delay_max", None) if args is not None else None
    pause_every = getattr(args, "pause_every", None) if args is not None else None
    pause_min = getattr(args, "pause_min", None) if args is not None else None
    pause_max = getattr(args, "pause_max", None) if args is not None else None

    d_min = max(0.0, float(delay_min)) if delay_min is not None else _cfg_float("yt_dlp_delay_min_sec", DELAI_MIN_DEFAUT)
    d_max = max(d_min, float(delay_max)) if delay_max is not None else max(d_min, _cfg_float("yt_dlp_delay_max_sec", DELAI_MAX_DEFAUT))
    p_every = max(0, int(pause_every)) if pause_every is not None else _cfg_int("yt_dlp_pause_every_n", PAUSE_EVERY_DEFAUT)
    p_min = max(0.0, float(pause_min)) if pause_min is not None else _cfg_float("yt_dlp_pause_min_sec", PAUSE_MIN_DEFAUT)
    p_max = max(p_min, float(pause_max)) if pause_max is not None else max(p_min, _cfg_float("yt_dlp_pause_max_sec", PAUSE_MAX_DEFAUT))

    return {
        "delay_fixe": float(delay_fixe) if delay_fixe is not None else None,
        "delay_min": d_min,
        "delay_max": d_max,
        "pause_every": p_every,
        "pause_min": p_min,
        "pause_max": p_max,
    }


def resoudre_options_cookies_ytdlp(cookies_file=None, cookies_browser=None, chemin_config=None):
    """
    Résout les arguments officiels d'authentification yt-dlp (`--cookies` ou `--cookies-from-browser`).
    Priorité :
    1. Arguments explicites (`cookies_file` / `cookies_browser`)
    2. Variables d'environnement (`ORCH_YTDLP_COOKIES_FILE` / `ORCH_YTDLP_COOKIES_BROWSER`)
    3. `config.json` (`yt_dlp_cookies_file` / `yt_dlp_cookies_browser`)
    4. Fichier `yt_cookies.txt` présent automatiquement dans `DIR_CONFIG` ou `DIR_SCRIPT`
    Retourne `(args_ytdlp: list[str], description: str)`.
    """
    cfg_path = chemin_config or FICHIER_CONFIG
    cfg = _charger_config_retro(chemin_config=cfg_path)

    f_cand = (
        str(cookies_file or "").strip()
        or os.environ.get("ORCH_YTDLP_COOKIES_FILE", "").strip()
        or str(cfg.get("yt_dlp_cookies_file") or "").strip()
    )
    if f_cand:
        p_exp = os.path.expanduser(f_cand)
        if os.path.isabs(p_exp):
            chemins_test = [p_exp]
        else:
            # Priorité au dossier de config.json, puis secrets, puis CWD / DIR_SCRIPT
            chemins_test = [
                os.path.join(os.path.dirname(os.path.abspath(cfg_path)), p_exp),
                os.path.join(CHEMINS["dir_secrets"], p_exp),
                p_exp,
                os.path.join(DIR_SCRIPT, p_exp),
            ]
        for p in chemins_test:
            if os.path.isfile(p):
                p_abs = os.path.abspath(p)
                verifier_permissions_secrets([p_abs])
                return ["--cookies", p_abs], f"cookies file ({os.path.basename(p_abs)})"
        logger.warning(f"[Light DL] Configured cookies file not found: {f_cand}")

    b_cand = (
        str(cookies_browser or "").strip()
        or os.environ.get("ORCH_YTDLP_COOKIES_BROWSER", "").strip()
        or str(cfg.get("yt_dlp_cookies_browser") or "").strip()
    )
    if b_cand:
        b_sur = valider_spec_cookies_browser(b_cand)
        return ["--cookies-from-browser", b_sur], f"browser ({b_sur})"

    # Auto-detect yt_cookies.txt in secrets, config, or script directory
    dossiers_auto = [os.path.dirname(os.path.abspath(cfg_path))]
    if chemin_config is None:
        dossiers_auto.extend([CHEMINS["dir_secrets"], DIR_SCRIPT])
    for dossier in dossiers_auto:
        p_auto = os.path.join(dossier, "yt_cookies.txt")
        if os.path.isfile(p_auto):
            verifier_permissions_secrets([p_auto])
            return ["--cookies", p_auto], "yt_cookies.txt (auto)"

    return [], "none (anonymous)"


def _invalider_cookies_passif(cookies_args, detail=""):
    """Passive invalidation: bot-check error with a cookies file -> mark it EXPIRED/INVALID + Discord alert."""
    try:
        if "--cookies" not in cookies_args:
            return
        chemin = cookies_args[cookies_args.index("--cookies") + 1]
        from discord_notifier import DiscordNotifier
        import cookie_health
        cookie_health.marquer_invalide(
            chemin, "Sign in to confirm you're not a bot",
            notifier=DiscordNotifier(CHEMINS["fichier_secrets"]),
        )
    except Exception as e:
        logger.warning(f"[Cookies] Passive invalidation failed: {e}")


def telecharger_video_legere_yt(
    video_id,
    dossier_temp,
    quality=720,
    cookies_file=None,
    cookies_browser=None,
    chemin_config=None,
    on_progress=None,
    proxy=None,
):
    """
    Télécharge uniquement le flux vidéo (sans audio) le plus léger en 720p (ou 480p/360p).
    Intègre :
    - Support officiel `--cookies` / `--cookies-from-browser` (authentification YouTube).
    - Support optionnel `--proxy` (ex. Cloudflare WARP local http://127.0.0.1:1080).
    - Forçage IPv4 (--force-ipv4) + timeout court (--socket-timeout 15 --retries 3)
      pour éviter de rester bloqué 4 min sur un nœud CDN Google injoignable.
    - Repli automatique sur un autre client/format YouTube pour obtenir un autre serveur CDN.
    """
    url = f"https://www.youtube.com/watch?v={video_id}"
    sortie_tpl = os.path.join(dossier_temp, f"{video_id}.%(ext)s")
    cookies_args, cookies_label = resoudre_options_cookies_ytdlp(
        cookies_file=cookies_file,
        cookies_browser=cookies_browser,
        chemin_config=chemin_config,
    )
    proxy_url = resoudre_proxy_ytdlp(proxy=proxy, chemin_config=chemin_config)
    proxy_args = ["--proxy", proxy_url] if proxy_url else []
    proxy_log = f", proxy={masquer_credentials_url(proxy_url)}" if proxy_url else ""
    q = int(quality)
    if q <= 360:
        fmt_sel = "bv[height<=360][height>=240]/bv[height<=360]/b[height<=360]"
    elif q <= 480:
        fmt_sel = "bv[height<=480][height>=360]/bv[height<=480]/b[height<=480]"
    else:
        fmt_sel = "bv[height<=720][height>=480]/bv[height<=720]/b[height<=720]"

    strategies = [
        ("IPv4 + light video", ["--force-ipv4", "-f", fmt_sel, "-S", "+size,+br"]),
        (
            "IPv4 + alternate client",
            [
                "--force-ipv4",
                "--extractor-args", "youtube:player_client=android_vr,web_safari,web",
                "-f", fmt_sel,
                "-S", "+size,+br",
            ],
        ),
        (
            "IPv4 + alternate format",
            ["--force-ipv4", "-f", f"bv[height<={q}][ext=mp4]/bv[height<={q}]/b[height<={q}]"],
        ),
    ]

    tmp_cookies = None
    ytdlp_cookies_args = list(cookies_args)
    try:
        if "--cookies" in ytdlp_cookies_args:
            idx_ck = ytdlp_cookies_args.index("--cookies")
            if idx_ck + 1 < len(ytdlp_cookies_args):
                chemin_original = ytdlp_cookies_args[idx_ck + 1]
                fd, tmp_cookies = tempfile.mkstemp(prefix="yt_cookies_retro_", suffix=".txt")
                os.close(fd)
                shutil.copyfile(chemin_original, tmp_cookies)
                ytdlp_cookies_args[idx_ck + 1] = tmp_cookies

        derniere_erreur = ""
        for num_essai, (nom_strat, extra_args) in enumerate(strategies, start=1):
            # Clean leftover files from previous attempt
            for ancien in os.listdir(dossier_temp):
                if ancien.startswith(video_id):
                    try:
                        os.remove(os.path.join(dossier_temp, ancien))
                    except OSError:
                        pass

            cmd = [
                "yt-dlp",
                "--no-part",
                "--no-quiet",
                "--progress",
                "--newline",
                "--progress-delta", "5",
                "--socket-timeout", "15",
                "--retries", "1",
                "--fragment-retries", "3",
                "--sleep-requests", "1.5",
                *ytdlp_cookies_args,
                *proxy_args,
                "--print", "after_move:%(format_id)s|%(ext)s|%(vcodec)s|%(width)sx%(height)s|%(fps)s",
                *extra_args,
                "-o", sortie_tpl,
                "--",
                url,
            ]
            t0 = time.time()
            logger.info(
                f"[Light DL] Attempt {num_essai}/{len(strategies)} ({nom_strat}, {q}p video-only, auth={cookies_label}{proxy_log}) "
                f"for {video_id}..."
            )
            def _on_line_ytdlp(ligne):
                if on_progress is None:
                    return
                prog = parser_progression_ytdlp_detaillee(ligne)
                if prog:
                    on_progress(prog)

            res = executer_commande_streamee(
                cmd,
                on_line=_on_line_ytdlp if on_progress else None,
                timeout_global=1800,
                timeout_inactivite=120,
                label=f"yt-dlp-retro-{video_id}",
            )
            if res.returncode == 0:
                fichiers = [
                    os.path.join(dossier_temp, f)
                    for f in os.listdir(dossier_temp)
                    if f.startswith(video_id) and not f.endswith(".part")
                ]
                if fichiers:
                    chemin = max(fichiers, key=os.path.getsize)
                    duree_dl = max(0.1, time.time() - t0)
                    taille_mo = os.path.getsize(chemin) / (1024 * 1024)
                    debit_mbps = (taille_mo * 8.0) / duree_dl
                    fmt_info = next((l for l in reversed(res.lignes) if l.count("|") == 4), "?")
                    logger.info(
                        f"[Light DL] Completed in {duree_dl:.1f}s: {taille_mo:.1f} MB (~{debit_mbps:.1f} Mbps) "
                        f"| format={fmt_info}"
                    )
                    return chemin

            derniere_erreur = res.sortie_extrait[-400:]
            sortie_complete = "\n".join(res.lignes) if res.lignes else res.sortie_extrait
            err_min = sortie_complete.lower()
            import cookie_health
            if (
                cookie_health.erreur_indique_cookies_invalides(sortie_complete)
                or cookie_health.erreur_indique_cookies_invalides(derniere_erreur)
                or "sign in to confirm" in err_min
                or "use --cookies" in err_min
            ):
                _invalider_cookies_passif(cookies_args, derniere_erreur)
                raise YtDlpAuthError(
                    f"YouTube authentication required by yt-dlp for {video_id} (current auth: {cookies_label}). "
                    f"Import Netscape cookies into 'yt_cookies.txt' (or configure 'yt_dlp_cookies_file' / "
                    f"'yt_dlp_cookies_browser' in Configuration). Details: {derniere_erreur}"
                )
            if "http error 403" in err_min or "403: forbidden" in err_min:
                raise YtDlpBlockedError(
                    f"yt-dlp blocked by YouTube (HTTP 403 Forbidden) for {video_id} "
                    f"(auth={cookies_label}): {derniere_erreur}"
                )
            if num_essai < len(strategies):
                logger.warning(
                    f"[Light DL] Attempt {num_essai}/{len(strategies)} failed for {video_id} "
                    f"(timeout/CDN), retrying with fallback strategy..."
                )
                time.sleep(2.0)

        raise RuntimeError(f"yt-dlp failed for {video_id} after {len(strategies)} attempts: {derniere_erreur}")
    finally:
        if tmp_cookies:
            try:
                os.unlink(tmp_cookies)
            except OSError:
                pass


# ==============================================================================
# 4. TRAITEMENT D'UNE VIDÉO YOUTUBE (TRADUCTION INSTANTANÉE OU OCR MULTI-ROI)
# ==============================================================================

def traiter_video_youtube(
    youtube,
    video_id,
    lang_arg="auto",
    format_arg=None,
    roi_override=None,
    chemin_maps=FICHIER_MAPS_DEFAUT,
    apply=False,
    fichier_local_override=None,
    dossier_debug=None,
    cache_moteurs=None,
    profil_roi="auto",
    deep_scan_sec=0.0,
    translate_existing=False,
    force_ocr=False,
    dl_quality=720,
    cookies_file=None,
    cookies_browser=None,
    proxy=None,
    meta_out=None,
):
    if isinstance(meta_out, dict):
        meta_out["downloaded"] = False
    item = recuperer_infos_video_yt(youtube, video_id)
    snippet = item["snippet"]
    titre = snippet.get("title", "")
    desc_actuelle = snippet.get("description", "")
    date_vod = extraire_date_vod(
        titre=titre,
        nom_fichier=fichier_local_override or "",
        published_at=snippet.get("publishedAt", ""),
    )

    if lang_arg == "auto":
        lang_ocr, fmt_auto = deviner_langue_et_format(titre)
        fmt = format_arg or fmt_auto
    else:
        lang_ocr = lang_arg
        fmt = format_arg or ("ko_en" if lang_ocr == "ko" else "en")

    logger.info(
        f"=== Processing video {video_id} | '{titre}' | Date={date_vod or '?'} | OCR={lang_ocr} | Format={fmt} ==="
    )

    lignes = []
    bloc = ""
    stats = {}

    # Default behavior: if chapters already exist at the bottom of the description,
    # translate/reformat them immediately (0 download, 0 OCR) unless --force-ocr is set.
    if translate_existing or not force_ocr:
        lignes_tr, bloc_tr, nb_trad = traduire_chapitres_existants(
            desc_actuelle, format_affichage=fmt, chemin_maps=chemin_maps
        )
        if nb_trad > 0 and len(lignes_tr) >= 2:
            logger.info(
                f"[{video_id}] Existing chapters detected and reformatted immediately "
                f"({nb_trad} map(s) formatted as '{fmt}', 0 downloads)."
            )
            lignes = lignes_tr
            bloc = bloc_tr
            stats = {"mode": "translate_existing", "maps_traduites": nb_trad}
        elif translate_existing:
            logger.warning(f"[{video_id}] No translatable chapter block found in description.")
            return False

    # Option 2 : Analyse vidéo multi-ROI (cascade ban_top_right -> vs_bottom_right)
    if not bloc:
        if cache_moteurs is None:
            cache_moteurs = {}
        if lang_ocr not in cache_moteurs:
            cache_moteurs[lang_ocr] = MoteurOCR(lang=lang_ocr)

        dossier_tmp = None
        try:
            if fichier_local_override:
                chemin_vid = fichier_local_override
            else:
                dossier_tmp = tempfile.mkdtemp(prefix=f"ow2_chap_{video_id}_")
                chemin_vid = telecharger_video_legere_yt(
                    video_id,
                    dossier_tmp,
                    quality=dl_quality,
                    cookies_file=cookies_file,
                    cookies_browser=cookies_browser,
                    proxy=proxy,
                )
                if isinstance(meta_out, dict):
                    meta_out["downloaded"] = True

            debug_vid = os.path.join(dossier_debug, video_id) if dossier_debug else None
            resultat = detecter_chapitres_video(
                chemin_vid,
                lang=lang_ocr,
                format_affichage=fmt,
                roi_override=roi_override,
                chemin_maps=chemin_maps,
                dossier_debug=debug_vid,
                moteur_ocr=cache_moteurs[lang_ocr],
                profil_roi=profil_roi,
                deep_scan_sec=deep_scan_sec,
                date_vod=date_vod,
            )
            lignes = resultat["lignes"]
            bloc = resultat["bloc_texte"]
            stats = resultat["stats"]
        finally:
            if dossier_tmp and os.path.isdir(dossier_tmp):
                shutil.rmtree(dossier_tmp, ignore_errors=True)

    print(f"\n--- Chapters for {video_id} ({titre}) ---")
    print(bloc if bloc else "(No map detected)")
    print(f"Stats: {json.dumps(stats, ensure_ascii=False)}")

    if len(lignes) < 2:
        logger.warning(f"[{video_id}] Too few chapters detected ({len(lignes)}). No changes applied.")
        return False

    nouvelle_desc, remplace = mettre_a_jour_description_chapitres(desc_actuelle, bloc)
    action_label = "replacing existing chapters" if remplace else "appending to description"

    print(f"\n--- New description preview ({action_label}) ---")
    print(nouvelle_desc)
    print("-------------------------------------------------")

    if nouvelle_desc == desc_actuelle:
        logger.info(f"[{video_id}] Description is already identical. Nothing to update.")
        return True

    if not apply:
        logger.info(f"[{video_id}] [DRY-RUN] Simulation completed. Pass --apply to update YouTube.")
        return True

    chemin_backup = sauvegarder_backup_description(video_id, snippet, nouvelle_desc)
    logger.info(f"[{video_id}] Backup saved to: {chemin_backup}")

    appliquer_description_youtube(youtube, video_id, snippet, nouvelle_desc)
    logger.info(f"[{video_id}] SUCCESS: YouTube description updated ({len(lignes)} chapters).")
    return True


# ==============================================================================
# 5. CLI ENTRYPOINT
# ==============================================================================

def main():
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(message)s",
        datefmt="%H:%M:%S",
    )

    parser = argparse.ArgumentParser(
        description=(
            "Safe Overwatch 2 chapter generation and updates for YouTube VODs "
            "(multi-ROI cascade 2022-2026+, existing chapter translation, dry-run by default)."
        )
    )
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--local", help="Test on a local video file (.mp4/.mkv) without YouTube API calls")
    mode.add_argument("--video", nargs="+", help="One or more YouTube video URLs or IDs")
    mode.add_argument("--playlist", help="Full YouTube playlist URL or ID")
    mode.add_argument("--restore", help="Path to a backup JSON file to restore the original description")
    mode.add_argument("--sync-maps", action="store_true",
                      help="Query OverFast API and append new OW2 maps to ow2_maps.json")

    parser.add_argument("--local-file", default=None,
                        help="With --video: analyze this local file instead of downloading from YouTube")
    parser.add_argument("--lang", choices=["auto", "ko", "fr_en"], default="auto",
                        help="OCR model language (default: auto from title)")
    parser.add_argument("--format", dest="format_affichage", choices=["ko_en", "en", "fr_en"], default=None,
                        help="Chapter display format ('ko_en' = 네팔 (Nepal), 'en' = Nepal)")
    parser.add_argument("--profil", default="auto",
                        help="ROI profile: 'auto' (ban -> VS -> TAB cascade), 'ban_top_right', 'vs_bottom_right', or 'tab_top_left'")
    parser.add_argument("--deep-scan", type=float, default=0.0,
                        help="Sample every N seconds instead of keyframes only (e.g. 2.5 for legacy VODs)")
    parser.add_argument("--force-ocr", action="store_true",
                        help="Ignore existing chapters in description and force full OCR scan")
    parser.add_argument("--translate-existing", action="store_true",
                        help="Only reformat existing chapters (no download if absent)")
    parser.add_argument("--quality", type=int, choices=[360, 480, 720], default=720,
                        help="Target resolution for temporary light download (default: 720)")
    parser.add_argument("--cookies", dest="cookies_file", default=None,
                        help="Path to a Netscape cookies file for yt-dlp (e.g. yt_cookies.txt)")
    parser.add_argument("--cookies-from-browser", dest="cookies_browser", default=None,
                        help="Browser spec for yt-dlp --cookies-from-browser (e.g. firefox)")
    parser.add_argument("--proxy", default=None,
                        help="Dedicated proxy URL for yt-dlp (e.g. http://127.0.0.1:1080); overrides yt_dlp_proxy")
    parser.add_argument("--roi", default=None,
                        help="Manual relative ROI override 'x1,y1,x2,y2'")
    parser.add_argument("--maps-json", default=FICHIER_MAPS_RUNTIME,
                        help="Path to ow2_maps.json")
    parser.add_argument("--debug-crops", default=None,
                        help="Directory to save detected ROI crop thumbnails for visual verification")
    parser.add_argument("--apply", action="store_true",
                        help="Apply changes to YouTube (omitting this flag runs in dry-run mode)")
    parser.add_argument("--oauth-port", type=int, default=0,
                        help="Fixed port for local OAuth callback (e.g. 8080 with SSH tunnel)")
    parser.add_argument("--no-browser", action="store_true",
                        help="Headless Linux server mode: prints OAuth URL without opening a browser")
    parser.add_argument("--max-videos", type=int, default=0,
                        help="With --playlist: maximum videos to process in this batch (0 = all)")
    parser.add_argument("--start-index", type=int, default=1,
                        help="With --playlist: 1-based starting index (default: 1)")
    parser.add_argument("--end-index", type=int, default=0,
                        help="With --playlist: 1-based inclusive end index (e.g. --start-index 1 --end-index 15)")
    parser.add_argument("--delay", type=float, default=None,
                        help="Explicit fixed delay in seconds between downloaded videos (--delay 0 disables all pauses)")
    parser.add_argument("--delay-min", type=float, default=None,
                        help="Minimum random delay in seconds between downloaded videos (default: config or 15s)")
    parser.add_argument("--delay-max", type=float, default=None,
                        help="Maximum random delay in seconds between downloaded videos (default: config or 45s)")
    parser.add_argument("--pause-every", type=int, default=None,
                        help="Insert a periodic long pause every N downloaded videos (default: config or 12; 0 = disabled)")
    parser.add_argument("--pause-min", type=float, default=None,
                        help="Minimum periodic long pause in seconds (default: config or 120s)")
    parser.add_argument("--pause-max", type=float, default=None,
                        help="Maximum periodic long pause in seconds (default: config or 240s)")

    args = parser.parse_args()
    roi_ov = parser_roi_str(args.roi) if args.roi else None

    if args.sync_maps:
        ajoutees = synchroniser_maps_overfast(args.maps_json)
        if ajoutees:
            print("New maps added (fill in the 'ko' field in ow2_maps.json if needed):")
            for m in ajoutees:
                print(f" - {m['en']} (mode={m['mode']}, id={m['id']})")
        return

    if args.restore:
        restaurer_depuis_backup(
            args.restore,
            apply=args.apply,
            oauth_port=args.oauth_port,
            no_browser=args.no_browser,
        )
        return

    if args.local:
        if args.lang == "auto":
            nom_fichier = os.path.basename(args.local)
            lang, fmt_auto = deviner_langue_et_format(nom_fichier)
            fmt = args.format_affichage or fmt_auto
        else:
            lang = args.lang
            fmt = args.format_affichage or ("ko_en" if lang == "ko" else "en")
        logger.info(f"[Local] OCR={lang} | Format={fmt} | Profile={args.profil}")
        res = detecter_chapitres_video(
            args.local,
            lang=lang,
            format_affichage=fmt,
            roi_override=roi_ov,
            chemin_maps=args.maps_json,
            dossier_debug=args.debug_crops,
            profil_roi=args.profil,
            deep_scan_sec=args.deep_scan,
        )
        print("\n================ DETECTED CHAPTERS (LOCAL) ================")
        print(res["bloc_texte"] or "(No map detected)")
        print("===========================================================")
        print("Stats:", json.dumps(res["stats"], ensure_ascii=False))
        return

    # Validate proxy configuration upfront before running API/download batches
    resoudre_proxy_ytdlp(proxy=args.proxy)
    pacing_cfg = resoudre_config_pacing(args)

    youtube = creer_client_youtube(oauth_port=args.oauth_port, no_browser=args.no_browser)
    cache_moteurs = {}

    if args.video:
        cibles = []
        for elem in args.video:
            for morceau in str(elem).split(","):
                m = morceau.strip()
                if m:
                    cibles.append(extraire_video_id(m))

        ok, echecs_ids, nb_dl = 0, [], 0
        for i_vid, vid in enumerate(cibles, start=1):
            if len(cibles) > 1:
                logger.info(f"\n[Video {i_vid}/{len(cibles)}] {vid}")
            meta_vid = {}
            try:
                succes = traiter_video_youtube(
                    youtube=youtube,
                    video_id=vid,
                    lang_arg=args.lang,
                    format_arg=args.format_affichage,
                    roi_override=roi_ov,
                    chemin_maps=args.maps_json,
                    apply=args.apply,
                    fichier_local_override=args.local_file if len(cibles) == 1 else None,
                    dossier_debug=args.debug_crops,
                    cache_moteurs=cache_moteurs,
                    profil_roi=args.profil,
                    deep_scan_sec=args.deep_scan,
                    translate_existing=args.translate_existing,
                    force_ocr=args.force_ocr,
                    dl_quality=args.quality,
                    cookies_file=args.cookies_file,
                    cookies_browser=args.cookies_browser,
                    proxy=args.proxy,
                    meta_out=meta_vid,
                )
                if succes:
                    ok += 1
                else:
                    echecs_ids.append(vid)
            except (YtDlpAuthError, YtDlpBlockedError) as e:
                echecs_ids.append(vid)
                restantes = cibles[i_vid - 1:]
                flag_apply = " --apply" if args.apply else ""
                label_err = "YouTube Auth" if isinstance(e, YtDlpAuthError) else "YouTube 403 Blocked"
                logger.error(
                    f"[{label_err}] Fatal yt-dlp error on {vid}: {e}\n"
                    f"Stopping batch immediately to avoid further YouTube blocks.\n"
                    f"Resume command:\n  python retro_chapitres.py --video {' '.join(restantes)}{flag_apply}"
                )
                break
            except Exception as e:
                echecs_ids.append(vid)
                type_q = est_erreur_quota_http(e)
                if type_q:
                    jusqua = quota_tracker.signaler_quota_depasse("retro_chapitres", type_erreur=type_q, raison=str(e))
                    heure_reset = datetime.fromtimestamp(jusqua).strftime("%Y-%m-%d %H:%M:%S")
                    restantes = cibles[i_vid - 1:]
                    flag_apply = " --apply" if args.apply else ""
                    logger.error(
                        f"[YouTube Quota] API quota reached on {vid} ({type_q}). "
                        f"Stopping batch immediately (expected reset around {heure_reset}).\n"
                        f"Resume command:\n  python retro_chapitres.py --video {' '.join(restantes)}{flag_apply}"
                    )
                    break
                logger.error(f"[Video] Error on {vid}: {e}", exc_info=True)

            dl_effectue = bool(meta_vid.get("downloaded"))
            if dl_effectue:
                nb_dl += 1
            if i_vid < len(cibles):
                attente, est_pause_longue = calculer_attente_lot(
                    nb_telechargements=nb_dl,
                    telechargement_effectue=dl_effectue,
                    **pacing_cfg,
                )
                if attente > 0:
                    if est_pause_longue:
                        logger.info(
                            f"[Pacing] Periodic long pause after {nb_dl} yt-dlp download(s): waiting {attente:.1f}s..."
                        )
                    else:
                        logger.info(f"[Pacing] Waiting {attente:.1f}s before next video...")
                    time.sleep(attente)

        if len(cibles) > 1:
            logger.info(f"\n=== Processing finished: {ok}/{len(cibles)} OK ===")
            if echecs_ids:
                logger.warning(f"Failed videos ({len(echecs_ids)}): {' '.join(echecs_ids)}")
        return

    if args.playlist:
        pl_id = extraire_playlist_id(args.playlist)
        videos = lister_videos_playlist_yt(youtube, pl_id)
        total_pl = len(videos)

        debut = max(0, args.start_index - 1)
        if args.end_index > 0:
            fin = min(total_pl, args.end_index)
            selection = videos[debut:fin] if fin > debut else []
        else:
            selection = videos[debut:]

        if args.max_videos > 0:
            selection = selection[:args.max_videos]

        nb_lot = len(selection)
        if nb_lot == 0:
            logger.warning(
                f"[Playlist] {total_pl} video(s) in {pl_id}, none within requested range "
                f"(start={args.start_index}, end={args.end_index}, max={args.max_videos})."
            )
            return

        fin_reelle = debut + nb_lot
        logger.info(
            f"[Playlist] {total_pl} video(s) in {pl_id} | "
            f"Selected batch: {nb_lot} video(s) (index {debut + 1} to {fin_reelle})."
        )

        ok, echecs, nb_dl = 0, 0, 0
        echecs_details = []
        prochain_index = debut + 1
        try:
            for num_lot, (vid, titre) in enumerate(selection, start=1):
                idx_pl = debut + num_lot
                prochain_index = idx_pl
                logger.info(f"\n[Batch {num_lot}/{nb_lot} | Playlist {idx_pl}/{total_pl}] {vid} - {titre}")
                meta_vid = {}
                try:
                    succes = traiter_video_youtube(
                        youtube=youtube,
                        video_id=vid,
                        lang_arg=args.lang,
                        format_arg=args.format_affichage,
                        roi_override=roi_ov,
                        chemin_maps=args.maps_json,
                        apply=args.apply,
                        dossier_debug=args.debug_crops,
                        cache_moteurs=cache_moteurs,
                        profil_roi=args.profil,
                        deep_scan_sec=args.deep_scan,
                        translate_existing=args.translate_existing,
                        force_ocr=args.force_ocr,
                        dl_quality=args.quality,
                        cookies_file=args.cookies_file,
                        cookies_browser=args.cookies_browser,
                        proxy=args.proxy,
                        meta_out=meta_vid,
                    )
                    if succes:
                        ok += 1
                    else:
                        echecs += 1
                        echecs_details.append((idx_pl, vid, titre, "too few chapters"))
                except KeyboardInterrupt:
                    raise
                except (YtDlpAuthError, YtDlpBlockedError) as e:
                    echecs += 1
                    echecs_details.append((idx_pl, vid, titre, str(e).splitlines()[0][:120]))
                    flag_apply = " --apply" if args.apply else ""
                    label_err = "YouTube Auth" if isinstance(e, YtDlpAuthError) else "YouTube 403 Blocked"
                    logger.error(
                        f"[{label_err}] Fatal yt-dlp error on [{idx_pl}/{total_pl}] {vid}: {e}\n"
                        f"Stopping batch immediately to avoid further YouTube blocks.\n"
                        f"Resume command: "
                        f"python retro_chapitres.py --playlist \"{pl_id}\" --start-index {idx_pl}{flag_apply}"
                    )
                    break
                except Exception as e:
                    echecs += 1
                    echecs_details.append((idx_pl, vid, titre, str(e).splitlines()[0][:120]))
                    type_q = est_erreur_quota_http(e)
                    if type_q:
                        jusqua = quota_tracker.signaler_quota_depasse("retro_chapitres", type_erreur=type_q, raison=str(e))
                        heure_reset = datetime.fromtimestamp(jusqua).strftime("%Y-%m-%d %H:%M:%S")
                        flag_apply = " --apply" if args.apply else ""
                        logger.error(
                            f"[YouTube Quota] API quota reached on [{idx_pl}/{total_pl}] {vid} ({type_q}). "
                            f"Stopping batch immediately to avoid unnecessary download/OCR "
                            f"(expected reset around {heure_reset}).\n"
                            f"Resume command: "
                            f"python retro_chapitres.py --playlist \"{pl_id}\" --start-index {idx_pl}{flag_apply}"
                        )
                        break
                    logger.error(f"[Playlist] Error on {vid}: {e}", exc_info=True)

                prochain_index = idx_pl + 1
                dl_effectue = bool(meta_vid.get("downloaded"))
                if dl_effectue:
                    nb_dl += 1
                if num_lot < nb_lot:
                    attente, est_pause_longue = calculer_attente_lot(
                        nb_telechargements=nb_dl,
                        telechargement_effectue=dl_effectue,
                        **pacing_cfg,
                    )
                    if attente > 0:
                        if est_pause_longue:
                            logger.info(
                                f"[Pacing] Periodic long pause after {nb_dl} yt-dlp download(s): waiting {attente:.1f}s..."
                            )
                        else:
                            logger.info(f"[Pacing] Waiting {attente:.1f}s before next video...")
                        time.sleep(attente)
        except KeyboardInterrupt:
            logger.warning(
                f"\n[Playlist] Interrupted (Ctrl+C). "
                f"Resume command: --playlist \"{pl_id}\" --start-index {prochain_index}"
            )

        logger.info(
            f"\n=== Playlist batch completed ({ok} OK, {echecs} skipped/failed | "
            f"last processed index: {prochain_index - 1}/{total_pl}) ==="
        )
        if echecs_details:
            logger.warning("Failed videos summary:")
            for idx_e, vid_e, titre_e, raison_e in echecs_details:
                logger.warning(f"  - [{idx_e}/{total_pl}] {vid_e} ({titre_e}) -> {raison_e}")
            ids_str = " ".join(v for _, v, _, _ in echecs_details)
            flag_apply = " --apply" if args.apply else ""
            logger.warning(f"Retry command:\n  python retro_chapitres.py --video {ids_str}{flag_apply}")


if __name__ == "__main__":
    main()
