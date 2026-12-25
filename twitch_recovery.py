import os
import re
import sys
import json
import time
import hashlib
import logging
import requests
import subprocess
import threading
from pathlib import Path
from urllib.parse import urljoin
from datetime import datetime, timezone, timedelta
from concurrent.futures import ThreadPoolExecutor, as_completed

from vod_common import (
    extraire_extrait_logs,
    valider_identifiant_numerique,
    valider_url_http,
)
from process_runner import (
    executer_commande_streamee,
    parser_progression_ffmpeg,
    parser_progression_ytdlp,
    parser_progression_ytdlp_detaillee,
)

logger = logging.getLogger("OrchestrateurVOD.Twitch")

# Fallback CloudFront domain list synchronized with MacielG1/VodRecovery v1.6.3 (lib/domains.txt)
DOMAINES_CLOUDFRONT_DEFAUT = [
    "https://vod-secure.twitch.tv/",
    "https://vod-metro.twitch.tv/",
    "https://vod-pop-secure.twitch.tv/",
    "https://ds0h3roq6wcgc.cloudfront.net/",
    "https://d2nvs31859zcd8.cloudfront.net/",
    "https://d2aba1wr3818hz.cloudfront.net/",
    "https://d3c27h4odz752x.cloudfront.net/",
    "https://dgeft87wbj63p.cloudfront.net/",
    "https://d1m7jfoe9zdc1j.cloudfront.net/",
    "https://d3vd9lfkzbru3h.cloudfront.net/",
    "https://ddacn6pr5v0tl.cloudfront.net/",
    "https://d3aqoihi2n8ty8.cloudfront.net/",
    "https://d3fi1amfgojobc.cloudfront.net/",
    "https://d3stzm2eumvgb4.cloudfront.net/",
    "https://d2vi6trrdongqn.cloudfront.net/",
    "https://d1ndex63qxojbr.cloudfront.net/",
]

USER_AGENT_DEFAUT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)

TYPES_SOURCES_TWITCH = ("vodvod_json", "auto_json", "sullygnome_json", "html_streams")

# Built-in working sources (no Cloudflare anti-bot wall).
# Additional custom JSON/HTML endpoints can be added via config.json or the Web UI.
SOURCES_TWITCH_DEFAUT = [
    {
        "id": "vodvod_top",
        "nom": "vodvod.top",
        "url": "https://api.vodvod.top/channels/@{login}",
        "type": "vodvod_json",
        "actif": True,
        "builtin": True,
        "note": "Open JSON API without Cloudflare (primary source for hidden or unpublished Twitch streams).",
    },
]

_ANCIENS_BUILTINS_OBSOLETES = {"twitchtracker", "streamscharts", "sullygnome", "twitchstats"}


def normaliser_sources_twitch(sources_brutes=None):
    """
    Validates and normalizes configured Twitch sources (working built-ins + custom sources).
    Automatically strips legacy built-in sources permanently blocked with HTTP 403.
    """
    par_id_defaut = {s["id"]: dict(s) for s in SOURCES_TWITCH_DEFAUT}
    resultat = []
    vus = set()

    entrees = sources_brutes if isinstance(sources_brutes, list) else []
    for raw in entrees:
        if not isinstance(raw, dict):
            continue
        sid = re.sub(r"[^a-zA-Z0-9_-]", "", str(raw.get("id") or "").strip()).lower()[:40]
        nom = str(raw.get("nom") or "").strip()[:80]
        url = str(raw.get("url") or "").strip()
        stype = str(raw.get("type") or "auto_json").strip().lower()
        if stype not in TYPES_SOURCES_TWITCH:
            stype = "auto_json"

        # Retire les anciennes sources intégrées systématiquement bloquées (403 / JS-only)
        if sid in _ANCIENS_BUILTINS_OBSOLETES and raw.get("builtin", True):
            continue

        est_builtin = sid in par_id_defaut
        if est_builtin:
            base = dict(par_id_defaut[sid])
            base["actif"] = bool(raw.get("actif", base["actif"]))
            if url and valider_url_http(url.replace("{login}", "testuser").replace("{channel_id}", "123")):
                base["url"] = url
            resultat.append(base)
            vus.add(sid)
            continue

        # Source personnalisée ajoutée par l'utilisateur
        if not nom or not url:
            continue
        url_test = url.replace("{login}", "testuser").replace("{channel_id}", "123")
        if not valider_url_http(url_test):
            continue
        if not sid:
            sid = "custom_" + hashlib.sha1(f"{nom}:{url}".encode("utf-8")).hexdigest()[:8]
        if sid in vus:
            continue
        vus.add(sid)
        resultat.append({
            "id": sid,
            "nom": nom,
            "url": url,
            "type": stype,
            "actif": bool(raw.get("actif", True)),
            "builtin": False,
            "note": str(raw.get("note") or "Custom source").strip()[:160],
        })

    # Ajoute toute source intégrée absente
    for s_def in SOURCES_TWITCH_DEFAUT:
        if s_def["id"] not in vus:
            resultat.append(dict(s_def))
            vus.add(s_def["id"])

    return resultat


def parser_duree_helix(duree_str):
    """Convertit une durée Helix ('3h21m15s', '45m10s', '52s') en secondes (float)."""
    if not duree_str:
        return 0.0
    total = 0.0
    for valeur, unite in re.findall(r"(\d+)\s*([dhms])", str(duree_str).lower()):
        v = float(valeur)
        if unite == "d":
            total += v * 86400
        elif unite == "h":
            total += v * 3600
        elif unite == "m":
            total += v * 60
        elif unite == "s":
            total += v
    return total


def parser_iso_utc(iso_str):
    """Convertit une date ISO-8601 UTC Twitch ('2026-12-09T10:15:23Z') en timestamp Unix."""
    if not iso_str:
        return 0.0
    try:
        dt = datetime.fromisoformat(str(iso_str).strip().replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.timestamp()
    except Exception:
        return 0.0


def calculer_duree_m3u8(contenu_m3u8):
    """Calcule la durée totale (en secondes) d'une playlist HLS en sommant les balises #EXTINF."""
    total = 0.0
    if not contenu_m3u8:
        return 0.0
    for ligne in contenu_m3u8.splitlines():
        if ligne.startswith("#EXTINF:"):
            try:
                val = ligne.split(":", 1)[1].split(",", 1)[0].strip()
                total += float(val)
            except Exception:
                continue
    return total


def generer_offsets_ordonnes(min_offset=-30, max_offset=60):
    """Génère les offsets en partant de 0 puis en élargissant : 0, 1, -1, 2, -2, ..."""
    offsets = [0]
    limite = max(abs(min_offset), abs(max_offset))
    for d in range(1, limite + 1):
        if d <= max_offset:
            offsets.append(d)
        if -d >= min_offset:
            offsets.append(-d)
    return offsets


# ==============================================================================
# CLIENT API TWITCH HELIX (APP ACCESS TOKEN - CLIENT CREDENTIALS)
# ==============================================================================

class TwitchHelixClient:
    """Client léger et thread-safe pour l'API officielle Twitch Helix."""

    def __init__(self, fichier_secrets, timeout=15):
        self.fichier_secrets = fichier_secrets
        self.timeout = timeout
        self.client_id = ""
        self.client_secret = ""
        self._access_token = None
        self._token_expire_at = 0.0
        self._lock = threading.Lock()
        self._cache_user_ids = {}
        self._avertissement_affiche = False
        self.recharger_credentials()

    def recharger_credentials(self):
        """Charge client_id / client_secret depuis variables d'environnement ou secrets.json."""
        cid = os.environ.get("TWITCH_CLIENT_ID", "").strip()
        csec = os.environ.get("TWITCH_CLIENT_SECRET", "").strip()

        if (not cid or not csec) and self.fichier_secrets and os.path.exists(self.fichier_secrets):
            try:
                with open(self.fichier_secrets, "r", encoding="utf-8") as f:
                    data = json.load(f)
                if not cid:
                    cid = str(data.get("twitch_client_id", "")).strip()
                if not csec:
                    csec = str(data.get("twitch_client_secret", "")).strip()
            except Exception as e:
                logger.error(f"[Twitch Helix] Failed to read {self.fichier_secrets}: {e}")

        placeholders_prefixes = ("COLLER_", "TON_TWITCH_")
        placeholders_exacts = ("CHANGEME", "YOUR_SECRET", "YOUR_CLIENT_ID", "")
        if cid.upper().startswith(placeholders_prefixes) or cid.upper() in placeholders_exacts:
            cid = ""
        if csec.upper().startswith(placeholders_prefixes) or csec.upper() in placeholders_exacts:
            csec = ""

        self.client_id = cid
        self.client_secret = csec

    @property
    def est_configure(self):
        return bool(self.client_id and self.client_secret)

    def _obtenir_token(self, forcer=False, token_echoue=None):
        with self._lock:
            if not self.est_configure:
                self.recharger_credentials()
            if not self.est_configure:
                if not self._avertissement_affiche:
                    logger.warning(
                        f"[Twitch Helix] Missing API credentials or client_secret in {self.fichier_secrets}. "
                        f"Falling back to yt-dlp (without live broadcast_id capture)."
                    )
                    self._avertissement_affiche = True
                return None

            maintenant = time.time()
            # Évite un double rafraîchissement si un autre thread vient déjà de renouveler le token
            if (
                forcer
                and token_echoue
                and self._access_token
                and self._access_token != token_echoue
                and maintenant < (self._token_expire_at - 300)
            ):
                return self._access_token

            if not forcer and self._access_token and maintenant < (self._token_expire_at - 300):
                return self._access_token

            try:
                resp = requests.post(
                    "https://id.twitch.tv/oauth2/token",
                    data={
                        "client_id": self.client_id,
                        "client_secret": self.client_secret,
                        "grant_type": "client_credentials",
                    },
                    timeout=self.timeout,
                )
                if resp.status_code != 200:
                    logger.error(f"[Twitch Helix] OAuth token request failed ({resp.status_code}): {resp.text[:250]}")
                    return None
                payload = resp.json()
                self._access_token = payload.get("access_token")
                expires_in = float(payload.get("expires_in", 3600))
                self._token_expire_at = maintenant + expires_in
                self._avertissement_affiche = False
                logger.info(f"[Twitch Helix] App Access Token renewed (valid ~{int(expires_in // 86400)}d).")
                return self._access_token
            except Exception as e:
                logger.error(f"[Twitch Helix] OAuth authentication error: {e}")
                return None

    def _requete_get(self, endpoint, params=None):
        """Exécute un GET Helix avec renouvellement automatique sur HTTP 401 et backoff sur HTTP 429."""
        token_precedent = None
        for tentative in range(3):
            token = self._obtenir_token(forcer=(token_precedent is not None), token_echoue=token_precedent)
            if not token:
                return None
            headers = {
                "Client-Id": self.client_id,
                "Authorization": f"Bearer {token}",
                "User-Agent": USER_AGENT_DEFAUT,
            }
            try:
                resp = requests.get(
                    f"https://api.twitch.tv/helix/{endpoint.lstrip('/')}",
                    headers=headers,
                    params=params,
                    timeout=self.timeout,
                )
                if resp.status_code == 401 and token_precedent is None:
                    token_precedent = token
                    continue
                if resp.status_code == 429 and tentative < 2:
                    reset_hdr = resp.headers.get("Ratelimit-Reset")
                    try:
                        attente = max(1.0, min(30.0, float(reset_hdr) - time.time() + 0.5)) if reset_hdr else 5.0
                    except Exception:
                        attente = 5.0
                    logger.warning(f"[Twitch Helix] HTTP 429 rate-limit on {endpoint}, backing off {attente:.1f}s...")
                    time.sleep(attente)
                    continue
                if resp.status_code != 200:
                    logger.warning(f"[Twitch Helix] HTTP {resp.status_code} on {endpoint}: {resp.text[:200]}")
                    return None
                return resp.json()
            except Exception as e:
                logger.warning(f"[Twitch Helix] Network error on {endpoint}: {e}")
                return None
        return None

    def verifier_lives_batch(self, logins):
        """
        Vérifie en un seul appel Helix quelles chaînes Twitch sont en live.
        Retourne None si Helix est indisponible/non configuré, sinon un dict :
        { login_lower: {"broadcast_id": str, "started_at": str, "started_timestamp": float, "title": str, "user_id": str} }
        """
        logins_propres = [l.strip().lower() for l in logins if l and l.strip()]
        if not logins_propres:
            return {}
        if not self.est_configure:
            self.recharger_credentials()
            if not self.est_configure:
                self._obtenir_token()  # affiche le warning une seule fois
                return None

        lives = {}
        # Helix accepte jusqu'à 100 user_login par requête
        for i in range(0, len(logins_propres), 100):
            lot = logins_propres[i:i + 100]
            params = [("user_login", login) for login in lot]
            data = self._requete_get("streams", params=params)
            if data is None:
                return None
            for s in data.get("data", []):
                if s.get("type") != "live":
                    continue
                login = str(s.get("user_login", "")).lower()
                if not login:
                    continue
                started_at = s.get("started_at", "")
                lives[login] = {
                    "broadcast_id": str(s.get("id", "")),
                    "user_id": str(s.get("user_id", "")),
                    "started_at": started_at,
                    "started_timestamp": parser_iso_utc(started_at),
                    "title": s.get("title", ""),
                }
                if s.get("user_id"):
                    self._cache_user_ids[login] = str(s["user_id"])
        return lives

    def obtenir_user_id(self, login):
        login_low = login.strip().lower()
        if login_low in self._cache_user_ids:
            return self._cache_user_ids[login_low]
        data = self._requete_get("users", params=[("login", login_low)])
        if not data or not data.get("data"):
            return None
        uid = str(data["data"][0].get("id", ""))
        if uid:
            self._cache_user_ids[login_low] = uid
        return uid or None

    def lister_vods_publiques(self, login, limite=20, tz_loc=None):
        """
        Liste les VODs publiques (archives) via Helix.
        Retourne None si Helix indisponible/non configuré, sinon une liste normalisée.
        """
        if not self.est_configure:
            self.recharger_credentials()
            if not self.est_configure:
                return None

        uid = self.obtenir_user_id(login)
        if not uid:
            return None

        data = self._requete_get(
            "videos",
            params={"user_id": uid, "type": "archive", "first": min(int(limite), 100)}
        )
        if data is None:
            return None

        resultats = []
        for v in data.get("data", []):
            vid = str(v.get("id", "")).lstrip("v")
            if not vid:
                continue
            stream_id = str(v.get("stream_id") or "").strip()
            ts = parser_iso_utc(v.get("created_at", ""))
            duree = parser_duree_helix(v.get("duration", ""))
            if ts > 0:
                pref = datetime.fromtimestamp(ts, tz=tz_loc).strftime("%Y%m%d_%H%M")
            else:
                pref = datetime.now(tz_loc).strftime("%Y%m%d_%H%M")

            alt_ids = [f"twitch_stream_{stream_id}"] if stream_id else []
            resultats.append({
                "id": f"twitch_{vid}",
                "alt_ids": alt_ids,
                "broadcast_id": stream_id,
                "url": v.get("url") or f"https://www.twitch.tv/videos/{vid}",
                "duration": duree,
                "timestamp": ts,
                "ts_type": "start",
                "prefixe_date": pref,
                "source": "twitch_public",
                "title": v.get("title", ""),
            })
        return resultats


# ==============================================================================
# GESTIONNAIRE DE RÉCUPÉRATION TWITCH (CLOUDFRONT NATIF + VODVOD.TOP + VODRECOVERY)
# ==============================================================================

class TwitchRecoveryManager:
    """
    Combine :
    1. Résolution CloudFront SHA-1 native multi-threadée (0 Cloudflare, 0 tracker)
    2. Découverte des streams cachés/non publiés via api.vodvod.top
    3. Unmute HLS (fMP4 / TS) fidèle à MacielG1/VodRecovery v1.6.3
    4. Repli CLI sur MacielG1/VodRecovery (--metadata) si la résolution native échoue
    """

    def __init__(
        self,
        vodrecovery_dir,
        helix_client,
        http_timeout=15,
        unmute_vod=True,
        utiliser_cli_fallback=True,
        max_workers=24,
        sources=None,
    ):
        self.vodrecovery_dir = os.path.expanduser(vodrecovery_dir) if vodrecovery_dir else ""
        self.helix = helix_client
        self.http_timeout = http_timeout
        self.unmute_vod = unmute_vod
        self.utiliser_cli_fallback = utiliser_cli_fallback
        self.max_workers = max(4, min(int(max_workers), 64))
        self.sources = normaliser_sources_twitch(sources)

    def configurer_sources(self, sources_brutes):
        """Met à jour à chaud la liste des sources Twitch configurées."""
        self.sources = normaliser_sources_twitch(sources_brutes)
        return self.sources

    def charger_domaines(self):
        """Charge lib/domains.txt depuis VodRecovery s'il existe, sinon utilise la liste intégrée."""
        domaines = []
        if self.vodrecovery_dir:
            chemin_domains = os.path.join(self.vodrecovery_dir, "lib", "domains.txt")
            if os.path.isfile(chemin_domains):
                try:
                    with open(chemin_domains, "r", encoding="utf-8") as f:
                        for ligne in f:
                            d = ligne.strip()
                            if d and d.startswith("http"):
                                if not d.endswith("/"):
                                    d += "/"
                                domaines.append(d)
                except Exception as e:
                    logger.warning(f"[Twitch Recovery] Failed to read {chemin_domains}: {e}")

        if not domaines:
            domaines = list(DOMAINES_CLOUDFRONT_DEFAUT)
        return domaines

    @staticmethod
    def _normaliser_item_stream_cache(
        login_low,
        stream_id,
        start_ts,
        duree_sec,
        titre,
        nom_source,
        maintenant,
        age_max_sec,
        tz_loc,
        url_page="",
        ignorer_filtre_recent=False,
    ):
        sid = valider_identifiant_numerique(stream_id)
        if not sid or not start_ts or start_ts <= 0:
            return None
        if age_max_sec > 0 and (maintenant - start_ts) > age_max_sec:
            return None
        duree = float(duree_sec or 0.0)
        if 0 < duree < 120:
            return None
        if not ignorer_filtre_recent:
            fin_estimee = start_ts + duree
            if (maintenant - fin_estimee) < 1800:
                return None

        pref = datetime.fromtimestamp(start_ts, tz=tz_loc).strftime("%Y%m%d_%H%M")
        return {
            "id": f"twitch_stream_{sid}",
            "alt_ids": [],
            "broadcast_id": sid,
            "url": url_page or f"https://twitchtracker.com/{login_low}/streams/{sid}",
            "duration": duree,
            "timestamp": float(start_ts),
            "ts_type": "start",
            "prefixe_date": pref,
            "source": "twitch_hidden",
            "source_detail": nom_source,
            "title": str(titre or "").strip(),
        }

    def _parser_streams_json(self, data, login_low, nom_source, max_age_sec, maintenant, tz_loc, ignorer_filtre_recent=False):
        """Parseur JSON universel (vodvod.top, SullyGnome DataTable, ou API JSON personnalisée)."""
        items = None
        if isinstance(data, list):
            items = data
        elif isinstance(data, dict):
            for cle in ("data", "streams", "items", "videos", "results"):
                if isinstance(data.get(cle), list):
                    items = data[cle]
                    break
        if not items:
            return []

        resultats = []
        for item in items:
            try:
                if not isinstance(item, dict):
                    continue
                # Format natif vodvod.top : {"Metadata": {"StreamID": ..., "StartTime": ..., "HlsDurationSeconds": ...}}
                meta = item.get("Metadata") if isinstance(item.get("Metadata"), dict) else item
                stream_id = (
                    meta.get("StreamID")
                    or meta.get("stream_id")
                    or meta.get("streamId")
                    or meta.get("broadcast_id")
                    or meta.get("broadcastId")
                    or meta.get("id")
                )

                start_raw = (
                    meta.get("StartTime")
                    or meta.get("start_time")
                    or meta.get("started_at")
                    or meta.get("startDateTime")
                    or meta.get("created_at")
                    or meta.get("timestamp")
                )
                if isinstance(start_raw, (int, float)):
                    start_ts = float(start_raw)
                    if start_ts > 1e12:  # millisecondes
                        start_ts /= 1000.0
                else:
                    start_ts = parser_iso_utc(start_raw)

                duree_sec = 0.0
                hls_dur = meta.get("HlsDurationSeconds")
                if isinstance(hls_dur, dict) and hls_dur.get("Valid"):
                    duree_sec = float(hls_dur.get("Float64") or 0.0)
                elif meta.get("duration") is not None:
                    d_raw = meta.get("duration")
                    duree_sec = float(d_raw) if isinstance(d_raw, (int, float)) else parser_duree_helix(d_raw)
                elif meta.get("duration_sec") is not None:
                    duree_sec = float(meta.get("duration_sec") or 0.0)
                elif meta.get("length") is not None:
                    # SullyGnome renvoie souvent length en minutes
                    duree_sec = float(meta.get("length") or 0.0) * 60.0

                titre = (
                    meta.get("TitleAtStart")
                    or meta.get("title")
                    or meta.get("stream_title")
                    or ""
                )
                url_p = str(meta.get("url") or "").strip()
                entree = self._normaliser_item_stream_cache(
                    login_low=login_low,
                    stream_id=stream_id,
                    start_ts=start_ts,
                    duree_sec=duree_sec,
                    titre=titre,
                    nom_source=nom_source,
                    maintenant=maintenant,
                    age_max_sec=max_age_sec,
                    tz_loc=tz_loc,
                    url_page=url_p,
                    ignorer_filtre_recent=ignorer_filtre_recent,
                )
                if entree:
                    resultats.append(entree)
            except Exception:
                continue
        return resultats

    def _parser_streams_html(self, html_txt, login_low, nom_source, base_url, max_age_sec, maintenant, tz_loc, ignorer_filtre_recent=False):
        """
        Extracteur HTML générique sans contournement anti-bot : repère les couples
        (stream_id, date ISO/UTC) dans les pages d'historique de streams (ex: TwitchTracker, StreamsCharts, etc.).
        """
        if not html_txt:
            return []
        resultats = []
        vus = set()
        # Cherche les occurrences /streams/<stream_id> et une date proche (ISO, texte DD Mon YYYY ou epoch data-order)
        pat_id = re.compile(r"/streams/(\d{8,14})\b", re.IGNORECASE)
        pat_iso = re.compile(r"(\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}(?::\d{2})?(?:Z|[+-]\d{2}:?\d{2})?)")
        pat_epoch = re.compile(r'(?:data-order|data-timestamp|data-dt|data-time)\s*=\s*["\']?(1[5-9]\d{8}|20\d{8})\b', re.IGNORECASE)
        pat_dmy = re.compile(r"\b(\d{1,2})[/\s-](Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)[a-z]*[/\s-](\d{4})(?:[\s,]+(\d{1,2}):(\d{2}))?", re.IGNORECASE)
        mois_map = {
            "jan": 1, "feb": 2, "mar": 3, "apr": 4, "may": 5, "jun": 6,
            "jul": 7, "aug": 8, "sep": 9, "oct": 10, "nov": 11, "dec": 12,
        }

        for m in pat_id.finditer(html_txt):
            sid = m.group(1)
            if sid in vus:
                continue
            fenetre = html_txt[max(0, m.start() - 500):min(len(html_txt), m.end() + 600)]
            start_ts = 0.0

            m_dt = pat_iso.search(fenetre)
            if m_dt:
                dt_str = m_dt.group(1).replace(" ", "T")
                if len(dt_str) == 16:
                    dt_str += ":00Z"
                elif not dt_str.endswith("Z") and "+" not in dt_str[10:] and "-" not in dt_str[10:]:
                    dt_str += "Z"
                start_ts = parser_iso_utc(dt_str)
            if start_ts <= 0:
                m_ep = pat_epoch.search(fenetre)
                if m_ep:
                    try:
                        start_ts = float(m_ep.group(1))
                    except Exception:
                        start_ts = 0.0
            if start_ts <= 0:
                m_dmy = pat_dmy.search(fenetre)
                if m_dmy:
                    try:
                        dd = int(m_dmy.group(1))
                        mm = mois_map[m_dmy.group(2).lower()[:3]]
                        yy = int(m_dmy.group(3))
                        hh = int(m_dmy.group(4) or 0)
                        mi = int(m_dmy.group(5) or 0)
                        start_ts = datetime(yy, mm, dd, hh, mi, tzinfo=timezone.utc).timestamp()
                    except Exception:
                        start_ts = 0.0

            if start_ts <= 0:
                continue
            url_page = urljoin(base_url, f"/{login_low}/streams/{sid}") if "twitchtracker" in base_url else urljoin(base_url, m.group(0))
            entree = self._normaliser_item_stream_cache(
                login_low=login_low,
                stream_id=sid,
                start_ts=start_ts,
                duree_sec=0.0,
                titre="",
                nom_source=nom_source,
                maintenant=maintenant,
                age_max_sec=max_age_sec,
                tz_loc=tz_loc,
                url_page=url_page,
                ignorer_filtre_recent=ignorer_filtre_recent,
            )
            if entree:
                vus.add(sid)
                resultats.append(entree)
        return resultats

    def interroger_source_twitch(self, source_cfg, login, max_age_jours=14, tz_loc=None, timeout=None, ignorer_filtre_recent=False):
        """
        Interroge une source individuelle (JSON ou HTML) sans contournement anti-bot.
        Retourne `(streams: list, statut: dict)`.
        """
        login_low = str(login or "").strip().lower()
        nom_source = str(source_cfg.get("nom") or source_cfg.get("id") or "source").strip()
        stype = str(source_cfg.get("type") or "auto_json").strip().lower()
        url_tpl = str(source_cfg.get("url") or "").strip()
        if not login_low or not url_tpl:
            return [], {"ok": False, "http_status": 0, "nb_streams": 0, "message": "Missing login or URL."}

        url = url_tpl.replace("{login}", login_low)
        if "{channel_id}" in url:
            uid = self.helix.obtenir_user_id(login_low) if self.helix else ""
            if not uid:
                return [], {"ok": False, "http_status": 0, "nb_streams": 0, "message": "channel_id required (Helix unavailable)."}
            url = url.replace("{channel_id}", uid)

        if not valider_url_http(url):
            return [], {"ok": False, "http_status": 0, "nb_streams": 0, "message": "Invalid source URL."}

        headers = {
            "User-Agent": USER_AGENT_DEFAUT,
            "Accept": "application/json, text/html;q=0.8, */*;q=0.5",
        }
        try:
            resp = requests.get(url, headers=headers, timeout=timeout or min(self.http_timeout, 10))
        except Exception as e:
            logger.warning(f"[Twitch Recovery] Network error on {nom_source} ({login_low}): {e}")
            return [], {"ok": False, "http_status": 0, "nb_streams": 0, "message": f"Network error: {e}"}

        if resp.status_code in (403, 503):
            msg = f"HTTP {resp.status_code} (protected / anti-bot access on {nom_source})"
            logger.debug(f"[Twitch Recovery] {msg} for {login_low}")
            return [], {"ok": False, "http_status": resp.status_code, "nb_streams": 0, "message": msg}
        if resp.status_code != 200:
            msg = f"HTTP {resp.status_code} on {nom_source}"
            logger.debug(f"[Twitch Recovery] {msg} for {login_low}")
            return [], {"ok": False, "http_status": resp.status_code, "nb_streams": 0, "message": msg}

        maintenant = time.time()
        age_max_sec = 0 if int(max_age_jours) <= 0 else (min(int(max_age_jours), 60) * 86400)
        resp_headers = getattr(resp, "headers", None) or {}
        ct = str(resp_headers.get("Content-Type") or "").lower()
        body_txt = str(getattr(resp, "text", "") or "")

        # Detect Cloudflare/anti-bot interstitial served with HTTP 200
        if "cf-browser-verification" in body_txt or "Just a moment..." in body_txt[:1500]:
            msg = f"Cloudflare anti-bot page detected on {nom_source}"
            logger.debug(f"[Twitch Recovery] {msg} ({login_low})")
            return [], {"ok": False, "http_status": 200, "nb_streams": 0, "message": msg}

        resultats = []
        if stype in ("vodvod_json", "auto_json") or "json" in ct:
            try:
                data = resp.json()
                resultats = self._parser_streams_json(
                    data, login_low, nom_source, age_max_sec, maintenant, tz_loc,
                    ignorer_filtre_recent=ignorer_filtre_recent,
                )
            except Exception:
                if stype == "auto_json":
                    resultats = self._parser_streams_html(
                        body_txt, login_low, nom_source, url, age_max_sec, maintenant, tz_loc,
                        ignorer_filtre_recent=ignorer_filtre_recent,
                    )
                else:
                    return [], {"ok": False, "http_status": 200, "nb_streams": 0, "message": f"Non-JSON response from {nom_source}"}
        elif stype == "sullygnome_json":
            try:
                data = resp.json()
                resultats = self._parser_streams_json(
                    data, login_low, nom_source, age_max_sec, maintenant, tz_loc,
                    ignorer_filtre_recent=ignorer_filtre_recent,
                )
            except Exception:
                resultats = self._parser_streams_html(
                    body_txt, login_low, nom_source, url, age_max_sec, maintenant, tz_loc,
                    ignorer_filtre_recent=ignorer_filtre_recent,
                )
        else:
            resultats = self._parser_streams_html(
                body_txt, login_low, nom_source, url, age_max_sec, maintenant, tz_loc,
                ignorer_filtre_recent=ignorer_filtre_recent,
            )

        resultats.sort(key=lambda x: x["timestamp"], reverse=True)
        return resultats, {
            "ok": True,
            "http_status": 200,
            "nb_streams": len(resultats),
            "message": f"OK · {len(resultats)} recent stream(s) detected on {nom_source}",
        }

    def tester_source_twitch(self, source_cfg, login="mn3"):
        """Tests an individual source (built-in or custom) from the Web UI (reports 30d recent + total)."""
        login_low = str(login or "mn3").strip().lower()
        streams, statut = self.interroger_source_twitch(
            source_cfg,
            login=login_low,
            max_age_jours=0,
            tz_loc=timezone.utc,
            timeout=8,
            ignorer_filtre_recent=True,
        )
        statut["login_teste"] = login_low
        statut["exemple"] = streams[0]["id"] if streams else ""
        if statut.get("ok"):
            maintenant = time.time()
            nb_total = len(streams)
            nb_recents = sum(1 for s in streams if (maintenant - float(s.get("timestamp", 0))) <= 30 * 86400)
            statut["nb_streams"] = nb_recents
            statut["nb_total"] = nb_total
            if nb_recents > 0:
                statut["message"] = f"OK (@{login_low}) · {nb_recents} recent ({nb_total} total)"
            elif nb_total > 0:
                statut["message"] = f"OK (@{login_low}) · 0 recent in 30d ({nb_total} older)"
            else:
                statut["message"] = f"OK (@{login_low}) · 0 streams detected"
        return statut

    def lister_streams_caches_multi_sources(self, login, max_age_jours=14, tz_loc=None):
        """
        Interroge toutes les sources Twitch activées (`actif: True`), fusionne et déduplique
        les streams découverts par broadcast_id et fenêtre temporelle (±10 min).
        """
        actives = [s for s in self.sources if s.get("actif")]
        if not actives:
            return []

        resultats = []
        bids_vus = set()
        ts_vus = []

        for src in actives:
            streams, _ = self.interroger_source_twitch(src, login=login, max_age_jours=max_age_jours, tz_loc=tz_loc)
            for sc in streams:
                bid = sc.get("broadcast_id", "")
                ts = float(sc.get("timestamp", 0.0))
                if bid and bid in bids_vus:
                    continue
                if ts > 0 and any(abs(ts - prev_ts) <= 600 for prev_ts in ts_vus):
                    continue
                if bid:
                    bids_vus.add(bid)
                if ts > 0:
                    ts_vus.append(ts)
                resultats.append(sc)

        resultats.sort(key=lambda x: x["timestamp"], reverse=True)
        return resultats

    def lister_streams_caches_vodvod(self, login, max_age_jours=14, tz_loc=None):
        """
        Interroge api.vodvod.top (conservé pour rétrocompatibilité directe et tests unitaires).
        """
        src_vodvod = next((s for s in self.sources if s.get("id") == "vodvod_top"), SOURCES_TWITCH_DEFAUT[0])
        streams, _ = self.interroger_source_twitch(src_vodvod, login=login, max_age_jours=max_age_jours, tz_loc=tz_loc)
        return streams

    @staticmethod
    def construire_url_cloudfront(domain, login, broadcast_id, epoch_int, quality="chunked", m3u8_name="index-dvr.m3u8"):
        login_low = login.strip().lower()
        cle_brute = f"{login_low}_{broadcast_id}_{int(epoch_int)}"
        h = hashlib.sha1(cle_brute.encode("utf-8")).hexdigest()[:20]
        dom = domain.strip()
        if not dom.endswith("/"):
            dom += "/"
        return f"{dom}{h}_{cle_brute}/{quality}/{m3u8_name}"

    def _tester_lot_urls(self, urls, stop_event=None, taille_lot=None):
        """
        Teste des URLs CloudFront en parallèle par lots bornés (chunks) avec une
        `requests.Session` dédiée par thread (`threading.local`), afin d'éviter
        les pics RAM de milliers de Futures simultanés et d'assurer la thread-safety.
        """
        if not urls:
            return None

        trouvee = threading.Event()
        resultat = {"url": None}
        headers = {"User-Agent": USER_AGENT_DEFAUT}
        tls = threading.local()
        sessions_creees = []
        sessions_lock = threading.Lock()

        def obtenir_session_thread():
            sess = getattr(tls, "session", None)
            if sess is None:
                sess = requests.Session()
                adapter = requests.adapters.HTTPAdapter(pool_connections=4, pool_maxsize=4)
                sess.mount("https://", adapter)
                sess.mount("http://", adapter)
                tls.session = sess
                with sessions_lock:
                    sessions_creees.append(sess)
            return sess

        def verifier_une(url):
            if trouvee.is_set() or (stop_event and stop_event.is_set()):
                return None
            sess = obtenir_session_thread()
            try:
                r = sess.head(url, headers=headers, timeout=6, allow_redirects=True)
                if r.status_code == 200:
                    # Confirme que c'est bien un fichier HLS #EXTM3U
                    r_get = sess.get(url, headers=headers, timeout=10)
                    if r_get.status_code == 200 and "#EXTM3U" in r_get.text:
                        return url
            except Exception:
                return None
            return None

        chunk_size = max(self.max_workers * 4, int(taille_lot or 96))
        try:
            with ThreadPoolExecutor(max_workers=self.max_workers) as pool:
                for debut in range(0, len(urls), chunk_size):
                    if trouvee.is_set() or (stop_event and stop_event.is_set()):
                        break
                    lot = urls[debut:debut + chunk_size]
                    futures = [pool.submit(verifier_une, u) for u in lot]
                    for fut in as_completed(futures):
                        if trouvee.is_set() or (stop_event and stop_event.is_set()):
                            for f_rest in futures:
                                f_rest.cancel()
                            break
                        try:
                            val = fut.result()
                        except Exception:
                            val = None
                        if val:
                            resultat["url"] = val
                            trouvee.set()
                            for f_rest in futures:
                                f_rest.cancel()
                            break
        finally:
            for sess in sessions_creees:
                try:
                    sess.close()
                except Exception:
                    pass

        return resultat["url"]

    def resoudre_m3u8_cloudfront(self, login, broadcast_id, start_timestamp, stop_event=None):
        """
        Résout l'URL CloudFront M3U8 par vagues progressives :
        - Vague 1 : offsets [-15..+15], chunked, index-dvr.m3u8 (très rapide avec Helix)
        - Vague 2 : offsets [-30..+60], chunked/1080p60/720p60, index-dvr.m3u8 & index.m3u8
        - Vague 3 : offsets [-15..+30], qualités secondaires (1080p30/720p30/480p30)
        """
        if not login or not broadcast_id or not start_timestamp or start_timestamp <= 0:
            return None

        login_low = login.strip().lower()
        bid = str(broadcast_id).strip()
        base_epoch = int(round(float(start_timestamp)))
        domaines = self.charger_domaines()

        # Vague 1 : fenêtre serrée [-15..+15], chunked/index-dvr.m3u8
        offsets_v1 = generer_offsets_ordonnes(-15, 15)
        urls_v1 = [
            self.construire_url_cloudfront(dom, login_low, bid, base_epoch + off, "chunked", "index-dvr.m3u8")
            for off in offsets_v1
            for dom in domaines
        ]
        url_trouvee = self._tester_lot_urls(urls_v1, stop_event=stop_event)
        if url_trouvee:
            logger.info(f"[Twitch CloudFront] M3U8 resolved (wave 1) for {login_low} ({bid}): {url_trouvee}")
            return url_trouvee

        if stop_event and stop_event.is_set():
            return None

        # Wave 2: wider window [-30..+60], common qualities
        deja_testes = set(urls_v1)
        offsets_v2 = generer_offsets_ordonnes(-30, 60)
        urls_v2 = []
        for quality in ("chunked", "1080p60", "720p60"):
            for m3u8_name in ("index-dvr.m3u8", "index.m3u8"):
                for off in offsets_v2:
                    for dom in domaines:
                        u = self.construire_url_cloudfront(dom, login_low, bid, base_epoch + off, quality, m3u8_name)
                        if u not in deja_testes:
                            urls_v2.append(u)
                            deja_testes.add(u)

        url_trouvee = self._tester_lot_urls(urls_v2, stop_event=stop_event)
        if url_trouvee:
            logger.info(f"[Twitch CloudFront] M3U8 resolved (wave 2) for {login_low} ({bid}): {url_trouvee}")
            return url_trouvee

        if stop_event and stop_event.is_set():
            return None

        # Wave 3: fallback lower qualities
        offsets_v3 = generer_offsets_ordonnes(-15, 30)
        urls_v3 = [
            self.construire_url_cloudfront(dom, login_low, bid, base_epoch + off, quality, "index-dvr.m3u8")
            for quality in ("1080p30", "720p30", "480p30")
            for off in offsets_v3
            for dom in domaines
        ]
        url_trouvee = self._tester_lot_urls(urls_v3, stop_event=stop_event)
        if url_trouvee:
            logger.info(f"[Twitch CloudFront] M3U8 resolved (wave 3) for {login_low} ({bid}): {url_trouvee}")
            return url_trouvee

        return None

    def resoudre_m3u8_via_gql_twitch(self, vod_url_ou_id, stop_event=None):
        """
        Résolution native sans tkinter ni Selenium d'une VOD Twitch (y compris sub-only)
        via l'endpoint GraphQL `seekPreviewsURL` -> reconstruction directe CloudFront.
        """
        if not vod_url_ou_id:
            return None
        s = str(vod_url_ou_id).strip()
        vod_id = valider_identifiant_numerique(s)
        if not vod_id:
            m = re.search(r"/videos/(\d+)", s)
            if m:
                vod_id = valider_identifiant_numerique(m.group(1))
        if not vod_id:
            return None

        try:
            resp = requests.post(
                "https://gql.twitch.tv/gql",
                headers={
                    "Client-ID": "kimne78kx3ncx6brgo4mv6wki5h1ko",
                    "User-Agent": USER_AGENT_DEFAUT,
                    "Content-Type": "application/json",
                },
                json={"query": f'query {{ video(id: "{vod_id}") {{ seekPreviewsURL }} }}'},
                timeout=self.http_timeout,
            )
            if resp.status_code != 200:
                return None
            payload = resp.json() or {}
            video = ((payload.get("data") or {}).get("video") or {})
            seek_url = str(video.get("seekPreviewsURL") or "").strip()
            if not seek_url or "/storyboards/" not in seek_url:
                return None
            base_prefix = seek_url.rsplit("/storyboards/", 1)[0].rstrip("/")
            if not valider_url_http(base_prefix, https_uniquement=True):
                return None
        except Exception as e:
            logger.debug(f"[Twitch GQL] seekPreviewsURL lookup failed for VOD {vod_id}: {e}")
            return None

        candidats = [
            f"{base_prefix}/{q}/{nom}"
            for q in ("chunked", "1080p60", "720p60", "1080p30", "720p30")
            for nom in ("index-dvr.m3u8", "index.m3u8")
        ]
        url_ok = self._tester_lot_urls(candidats, stop_event=stop_event)
        if url_ok:
            logger.info(f"[Twitch GQL] M3U8 resolved natively (sub-only/headless) for VOD {vod_id}: {url_ok}")
        return url_ok

    def recuperer_m3u8_via_vodrecovery_cli(self, url_cible, timeout=180):
        """
        Uses MacielG1/VodRecovery v1.6.3 in headless mode (--metadata) to retrieve the
        M3U8 JSON payload (optional fallback; disabled cleanly if tkinter is unavailable on Linux).
        """
        if not self.utiliser_cli_fallback or not self.vodrecovery_dir:
            return None
        script_vr = os.path.join(self.vodrecovery_dir, "vod_recovery.py")
        if not os.path.isfile(script_vr):
            logger.warning(f"[VodRecovery CLI] Script not found: {script_vr}")
            return None

        cmd = [sys.executable, script_vr, "--url", url_cible, "--metadata"]
        logger.info(f"[VodRecovery CLI] Running --metadata fallback for: {url_cible}")
        try:
            res = subprocess.run(
                cmd,
                cwd=self.vodrecovery_dir,
                capture_output=True,
                text=True,
                encoding="utf-8",
                errors="replace",
                timeout=timeout,
            )
            stdout = (res.stdout or "").strip()
            if not stdout:
                details = extraire_extrait_logs(res.stderr)
                if "tkinter" in (res.stderr or "").lower():
                    logger.warning(
                        "[VodRecovery CLI] GUI dependency 'tkinter' unavailable in this headless environment. "
                        "VodRecovery CLI fallback disabled (native CloudFront + GQL engine remains active)."
                    )
                    self.utiliser_cli_fallback = False
                else:
                    logger.warning(f"[VodRecovery CLI] Empty output (exit {res.returncode}) | {details}")
                return None

            debut_json = stdout.find("{")
            fin_json = stdout.rfind("}")
            if debut_json == -1 or fin_json == -1:
                logger.warning(f"[VodRecovery CLI] JSON payload not found in stdout: {extraire_extrait_logs(stdout)}")
                return None

            meta = json.loads(stdout[debut_json:fin_json + 1])
            m3u8_url = meta.get("m3u8_url")
            if m3u8_url:
                logger.info(f"[VodRecovery CLI] M3U8 retrieved: {m3u8_url}")
                return m3u8_url

            if meta.get("error"):
                logger.warning(f"[VodRecovery CLI] Returned error: {meta['error']}")
            return None
        except subprocess.TimeoutExpired:
            logger.warning(f"[VodRecovery CLI] Timeout ({timeout}s) for {url_cible}")
            return None
        except Exception as e:
            logger.warning(f"[VodRecovery CLI] Exception: {e}")
            return None

    @staticmethod
    def _verifier_playlist_lisible_ffprobe(chemin_m3u8):
        """Vérifie via ffprobe qu'une playlist locale unmutée est bien lisible (comme VodRecovery)."""
        cmd = [
            "ffprobe",
            "-v", "error",
            "-protocol_whitelist", "file,http,https,tcp,tls,crypto",
            "-i", chemin_m3u8,
        ]
        try:
            res = subprocess.run(
                cmd,
                capture_output=True,
                text=True,
                encoding="utf-8",
                errors="replace",
                timeout=25,
            )
            if res.returncode != 0 or "error" in (res.stderr or "").lower():
                return False
            return True
        except Exception:
            return False

    def preparer_source_m3u8(self, m3u8_url, dossier_cible):
        """
        Télécharge le texte de la playlist, calcule sa durée, et génère une playlist locale
        unmutée si nécessaire (règle fMP4/TS de VodRecovery v1.6.3).
        Retourne (source_a_dl, est_fichier_local, duree_sec).
        """
        try:
            resp = requests.get(
                m3u8_url,
                headers={"User-Agent": USER_AGENT_DEFAUT},
                timeout=self.http_timeout,
            )
            if resp.status_code != 200 or "#EXTM3U" not in resp.text:
                return None, False, 0.0
            contenu = resp.text
        except Exception as e:
            logger.warning(f"[Twitch Recovery] Unable to read {m3u8_url}: {e}")
            return None, False, 0.0

        duree_sec = calculer_duree_m3u8(contenu)
        is_fmp4 = "#EXT-X-MAP" in contenu
        contient_marqueurs = ("-muted" in contenu) or ((not is_fmp4) and ("-unmuted" in contenu))

        if not self.unmute_vod or not contient_marqueurs:
            return m3u8_url, False, duree_sec

        base_url = m3u8_url.rsplit("/", 1)[0] + "/"
        lignes_modifiees = []
        nb_modifs = 0

        for ligne in contenu.splitlines():
            s = ligne.strip()
            if not s:
                lignes_modifiees.append("")
                continue

            if s.startswith("#"):
                if s.startswith("#EXT-X-MAP") and "URI=" in s:
                    m = re.search(r'URI="([^"]+)"', s)
                    if m:
                        uri_abs = urljoin(base_url, m.group(1))
                        if not valider_url_http(uri_abs, https_uniquement=True):
                            logger.warning(f"[Twitch Recovery] Non-HTTPS #EXT-X-MAP URI rejected: {uri_abs}")
                            return m3u8_url, False, duree_sec
                        s = s[:m.start(1)] + uri_abs + s[m.end(1):]
                lignes_modifiees.append(s)
                continue

            seg = s
            if is_fmp4:
                if "-muted" in seg and "-unmuted" not in seg:
                    seg = seg.replace("-muted", "-unmuted")
                    nb_modifs += 1
            else:
                if "-unmuted" in seg:
                    seg = seg.replace("-unmuted", "-muted")
                    nb_modifs += 1

            seg_abs = urljoin(base_url, seg)
            if not valider_url_http(seg_abs, https_uniquement=True):
                logger.warning(f"[Twitch Recovery] Non-HTTPS segment URI rejected: {seg_abs}")
                return m3u8_url, False, duree_sec
            lignes_modifiees.append(seg_abs)

        if nb_modifs == 0:
            return m3u8_url, False, duree_sec

        os.makedirs(dossier_cible, exist_ok=True)
        chemin_local = os.path.join(dossier_cible, "vod_unmuted.m3u8")
        with open(chemin_local, "w", encoding="utf-8", newline="\n") as f:
            f.write("\n".join(lignes_modifiees) + "\n")

        if self._verifier_playlist_lisible_ffprobe(chemin_local):
            mode = "fMP4 unmute (-muted -> -unmuted)" if is_fmp4 else "TS fix (-unmuted -> -muted)"
            logger.info(f"[Twitch Recovery] Adjusted playlist ({mode}, {nb_modifs} segments) validated by ffprobe.")
            return chemin_local, True, duree_sec

        logger.warning("[Twitch Recovery] Unmuted playlist rejected by ffprobe; keeping original M3U8.")
        try:
            os.remove(chemin_local)
        except Exception:
            pass
        return m3u8_url, False, duree_sec

    def telecharger_m3u8(
        self,
        source_m3u8,
        est_fichier_local,
        dossier_cible,
        nom_base="vod_twitch",
        stop_event=None,
        on_progress=None,
        registry=None,
        timeout_global=10800,
        timeout_inactivite=300,
        duree_totale_sec=None,
    ):
        """
        Télécharge une playlist HLS (URL distante ou fichier .m3u8 local unmuté) vers MP4.
        Essaie yt-dlp (5 fragments concurrents, streamé avec timeouts), puis bascule sur ffmpeg.
        """
        os.makedirs(dossier_cible, exist_ok=True)
        sortie_mp4 = os.path.join(dossier_cible, f"{nom_base}.mp4")

        def _on_line_ytdlp(ligne):
            if on_progress is None:
                return
            prog = parser_progression_ytdlp_detaillee(ligne)
            if prog:
                on_progress({"outil": "yt-dlp", **prog})

        # 1. Tentative yt-dlp (rapide grâce au téléchargement multi-fragments)
        cible_ytdlp = Path(source_m3u8).resolve().as_uri() if est_fichier_local else source_m3u8
        cmd_ytdlp = [
            "yt-dlp",
            "--no-warnings",
            "--no-part",
            "--progress",
            "--newline",
            "--concurrent-fragments", "5",
            "--merge-output-format", "mp4",
        ]
        if est_fichier_local:
            cmd_ytdlp.append("--enable-file-urls")
        cmd_ytdlp.extend(["-o", sortie_mp4, "--", cible_ytdlp])

        res = executer_commande_streamee(
            cmd_ytdlp,
            on_line=_on_line_ytdlp if on_progress else None,
            timeout_global=timeout_global,
            timeout_inactivite=timeout_inactivite,
            stop_event=stop_event,
            registry=registry,
            label=f"yt-dlp-m3u8-{nom_base}",
        )
        if res.returncode == 0 and os.path.exists(sortie_mp4) and os.path.getsize(sortie_mp4) > 1024:
            return sortie_mp4

        if stop_event and stop_event.is_set():
            return None

        logger.warning(
            f"[Twitch Recovery] yt-dlp M3U8 failed (exit {res.returncode}, stop={res.raison_arret}), "
            f"falling back to ffmpeg... | {res.sortie_extrait}"
        )
        if os.path.exists(sortie_mp4):
            try:
                os.remove(sortie_mp4)
            except Exception:
                pass

        def _on_line_ffmpeg(ligne):
            if on_progress is None:
                return
            prog = parser_progression_ffmpeg(ligne, total_duration_sec=duree_totale_sec)
            if prog:
                on_progress({"outil": "ffmpeg", **prog})

        # 2. Repli FFmpeg direct
        cmd_ffmpeg = [
            "ffmpeg",
            "-y",
            "-protocol_whitelist", "file,http,https,tcp,tls,crypto",
            "-hide_banner",
            "-loglevel", "warning",
            "-stats",
            "-ignore_unknown",
            "-i", source_m3u8,
            "-c", "copy",
            "-f", "mp4",
            sortie_mp4,
        ]
        res_ff = executer_commande_streamee(
            cmd_ffmpeg,
            on_line=_on_line_ffmpeg if on_progress else None,
            timeout_global=timeout_global,
            timeout_inactivite=timeout_inactivite,
            stop_event=stop_event,
            registry=registry,
            label=f"ffmpeg-m3u8-{nom_base}",
        )
        if res_ff.returncode == 0 and os.path.exists(sortie_mp4) and os.path.getsize(sortie_mp4) > 1024:
            return sortie_mp4

        logger.error(
            f"[Twitch Recovery] FFmpeg M3U8 failed (exit {res_ff.returncode}, stop={res_ff.raison_arret}) "
            f"| {res_ff.sortie_extrait}"
        )
        return None

    def recuperer_et_telecharger_vod(
        self,
        login,
        dossier_cible,
        broadcast_id=None,
        start_timestamp=None,
        url_fallback_cli=None,
        duree_min_attendue=0.0,
        stop_event=None,
        on_progress=None,
        registry=None,
    ):
        """
        Pipeline complet de récupération d'une VOD Twitch cachée / sub-only :
        1. Résolution native CloudFront si broadcast_id + start_timestamp connus
        2. Repli CLI MacielG1/VodRecovery --metadata (si url_fallback_cli fourni)
        3. Vérification durée HLS >= duree_min_attendue
        4. Unmute + téléchargement dans dossier_cible
        Retourne (chemin_fichier_mp4_ou_None, m3u8_trouvee_bool).
        """
        m3u8_url = None

        if broadcast_id and start_timestamp and float(start_timestamp) > 0:
            m3u8_url = self.resoudre_m3u8_cloudfront(
                login=login,
                broadcast_id=broadcast_id,
                start_timestamp=start_timestamp,
                stop_event=stop_event,
            )

        if not m3u8_url and url_fallback_cli and not (stop_event and stop_event.is_set()):
            m3u8_url = self.resoudre_m3u8_via_gql_twitch(url_fallback_cli, stop_event=stop_event)

        if not m3u8_url and url_fallback_cli and not (stop_event and stop_event.is_set()):
            m3u8_url = self.recuperer_m3u8_via_vodrecovery_cli(url_fallback_cli)

        if not m3u8_url:
            return None, False

        source_dl, est_local, duree_m3u8 = self.preparer_source_m3u8(m3u8_url, dossier_cible)
        if not source_dl:
            return None, False

        if duree_min_attendue > 0 and duree_m3u8 > 0 and duree_m3u8 < duree_min_attendue:
            logger.warning(
                f"[Twitch Recovery] CloudFront VOD too short ({int(duree_m3u8)}s < {int(duree_min_attendue)}s) "
                f"for {login} ({broadcast_id}). Skipped in favor of local backup."
            )
            return None, True

        nom_base = f"twitch_{broadcast_id or int(time.time())}"
        chemin_mp4 = self.telecharger_m3u8(
            source_dl,
            est_local,
            dossier_cible,
            nom_base=nom_base,
            stop_event=stop_event,
            on_progress=on_progress,
            registry=registry,
            duree_totale_sec=duree_m3u8 if duree_m3u8 and duree_m3u8 > 0 else None,
        )
        return chemin_mp4, True
