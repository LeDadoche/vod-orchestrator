"""
Shared side-effect-free utilities for VOD Orchestrator:
- Atomic JSON / text persistence with unique temporary files and .bak backups
- Restrictive permissions (0600) on sensitive files under POSIX/Linux
- Strict ID and URL validation (anti path-traversal / anti-injection)
- Chapter config resolution from streamers.json
- Shared YouTube Data API v3 quota tracker and circuit-breaker (midnight America/Los_Angeles reset)
"""

import os
import re
import json
import time
import shutil
import logging
import tempfile
import threading
from datetime import datetime, timezone, timedelta
from urllib.parse import urlparse, urlunparse

try:
    from zoneinfo import ZoneInfo
except ImportError:
    ZoneInfo = None

logger = logging.getLogger("OrchestrateurVOD.Common")

# Barème officiel YouTube Data API v3 (https://developers.google.com/youtube/v3/determine_quota_cost)
# Depuis le 01/06/2026, videos.insert a son propre compteur (100 envois/jour) et ne consomme
# plus les 10 000 unités/jour partagées par les autres opérations ci-dessous.
QUOTA_YT_UPLOADS_JOURNALIER = 100
QUOTA_YT_JOURNALIER_DEFAUT = 10000
COUT_YT_THUMBNAIL = 50         # thumbnails.set
COUT_YT_PLAYLIST_ADD = 50      # playlistItems.insert
COUT_YT_VIDEO_UPDATE = 50      # videos.update
COUT_YT_VIDEO_LIST = 1         # videos.list
COUT_YT_PLAYLIST_LIST = 1      # playlistItems.list

RE_ID_NUMERIQUE = re.compile(r"^\d{1,30}$")
RE_VIDEO_ID_YT = re.compile(r"^[A-Za-z0-9_-]{11}$")
RE_SEGMENT_INVALIDE = re.compile(r'[<>:"/\\|?*\x00-\x1f]+')


class LectureJsonErreur(RuntimeError):
    """Raised when an existing JSON file (and its .bak fallback) cannot be read or parsed."""


# ==============================================================================
# 1. PERMISSIONS & PERSISTANCE ATOMIQUE (JSON / TEXTE)
# ==============================================================================

def restreindre_permissions_fichier(chemin, mode=0o600):
    """Applique un chmod restrictif sur POSIX/Linux (sans effet sur Windows)."""
    if os.name == "nt":
        return
    try:
        os.chmod(chemin, mode)
    except OSError as e:
        logger.debug(f"Unable to apply chmod {oct(mode)} on {chemin}: {e}")


def _creer_backup_fichier(chemin_cible):
    """Copie best-effort du fichier existant vers `<chemin>.bak` avant remplacement."""
    if not os.path.isfile(chemin_cible):
        return
    try:
        if os.path.getsize(chemin_cible) <= 0:
            return
        chemin_bak = f"{chemin_cible}.bak"
        dossier = os.path.dirname(os.path.abspath(chemin_cible)) or "."
        fd, tmp_bak = tempfile.mkstemp(
            dir=dossier,
            prefix=f".{os.path.basename(chemin_cible)}.",
            suffix=".bak.tmp",
        )
        os.close(fd)
        try:
            shutil.copyfile(chemin_cible, tmp_bak)
            os.replace(tmp_bak, chemin_bak)
        except Exception:
            if os.path.exists(tmp_bak):
                try:
                    os.remove(tmp_bak)
                except OSError:
                    pass
    except OSError as e:
        logger.debug(f"Backup .bak skipped for {chemin_cible}: {e}")


def ecrire_texte_atomique(chemin_cible, contenu, garder_backup=False, permissions=None):
    """
    Écrit un fichier texte UTF-8 de manière atomique via un fichier temporaire unique
    dans le même répertoire, avec fsync, nettoyage garanti sur erreur et chmod optionnel.
    """
    chemin_abs = os.path.abspath(chemin_cible)
    dossier = os.path.dirname(chemin_abs) or "."
    os.makedirs(dossier, exist_ok=True)

    fd, chemin_tmp = tempfile.mkstemp(
        dir=dossier,
        prefix=f".{os.path.basename(chemin_abs)}.",
        suffix=".tmp",
    )
    try:
        if permissions is not None:
            restreindre_permissions_fichier(chemin_tmp, permissions)
        with os.fdopen(fd, "w", encoding="utf-8", newline="\n") as f:
            fd = -1  # propriété du descripteur transférée à l'objet fichier
            f.write(contenu)
            f.flush()
            os.fsync(f.fileno())

        if garder_backup:
            _creer_backup_fichier(chemin_abs)

        os.replace(chemin_tmp, chemin_abs)
        if permissions is not None:
            restreindre_permissions_fichier(chemin_abs, permissions)
    except Exception:
        if fd != -1:
            try:
                os.close(fd)
            except OSError:
                pass
        if os.path.exists(chemin_tmp):
            try:
                os.remove(chemin_tmp)
            except OSError:
                pass
        raise


def ecrire_json_atomique(chemin_cible, donnees, garder_backup=False, permissions=None, indent=2):
    """Sérialise et écrit un fichier JSON atomiquement (fichier temporaire unique + fsync)."""
    contenu = json.dumps(donnees, indent=indent, ensure_ascii=False) + "\n"
    ecrire_texte_atomique(
        chemin_cible,
        contenu,
        garder_backup=garder_backup,
        permissions=permissions,
    )


def lire_json_avec_secours(chemin_cible, autoriser_backup=True, type_attendu=None):
    """
    Lit un fichier JSON en toute sécurité.
    Retourne `(donnees, depuis_backup: bool)` :
    - Si ni le fichier principal ni le `.bak` n'existent -> `(None, False)`.
    - Si le fichier principal échoue mais `.bak` est valide -> `(donnees_bak, True)` + WARNING.
    - Si un fichier existe mais est illisible/invalide (et pas de `.bak` exploitable) -> lève `LectureJsonErreur`.
      Cela évite qu'un appelant n'écrase un historique/état existant par une liste ou un dict vide.
    """
    existe_principal = os.path.exists(chemin_cible)
    chemin_bak = f"{chemin_cible}.bak"
    existe_bak = autoriser_backup and os.path.exists(chemin_bak)

    if not existe_principal and not existe_bak:
        return None, False

    erreur_principale = None
    if existe_principal:
        try:
            with open(chemin_cible, "r", encoding="utf-8") as f:
                data = json.load(f)
            if type_attendu is not None and not isinstance(data, type_attendu):
                raise ValueError(
                    f"Unexpected JSON type in {chemin_cible}: {type(data).__name__} "
                    f"(expected {type_attendu.__name__})"
                )
            return data, False
        except Exception as e:
            erreur_principale = e

    if existe_bak:
        try:
            with open(chemin_bak, "r", encoding="utf-8") as f:
                data_bak = json.load(f)
            if type_attendu is not None and not isinstance(data_bak, type_attendu):
                raise ValueError(
                    f"Unexpected JSON type in {chemin_bak}: {type(data_bak).__name__}"
                )
            logger.warning(
                f"[JSON] Primary file unreadable ({chemin_cible}: {erreur_principale}); "
                f"recovered from backup {chemin_bak}."
            )
            return data_bak, True
        except Exception as e_bak:
            raise LectureJsonErreur(
                f"Failed to read {chemin_cible} ({erreur_principale}) "
                f"and backup {chemin_bak} ({e_bak})"
            ) from e_bak

    raise LectureJsonErreur(
        f"Failed to read {chemin_cible}: {erreur_principale}"
    ) from erreur_principale


# ==============================================================================
# 2. EXTRACTION LOGS & VALIDATION D'ENTRÉES (SÉCURITÉ)
# ==============================================================================

def extraire_extrait_logs(texte, max_lignes=8):
    """
    Retourne les dernières lignes non vides d'une sortie sous-processus pour les logs,
    en normalisant proprement les retours chariot `\\r` (barres de progression).
    """
    if not texte:
        return "(no output)"
    normalise = str(texte).replace("\r\n", "\n").replace("\r", "\n")
    lignes = [l.strip() for l in normalise.splitlines() if l.strip()]
    if not lignes:
        return "(no output)"
    return " | ".join(lignes[-max_lignes:])


def valider_identifiant_numerique(valeur):
    """Valide qu'un identifiant externe (StreamID, videoNo) est strictement numérique."""
    if valeur is None:
        return None
    s = str(valeur).strip()
    if RE_ID_NUMERIQUE.fullmatch(s):
        return s
    return None


def valider_video_id_youtube(valeur):
    """Valide qu'une chaîne est un ID vidéo YouTube strict de 11 caractères."""
    if valeur is None:
        return None
    s = str(valeur).strip()
    if RE_VIDEO_ID_YT.fullmatch(s):
        return s
    return None


def sanitiser_segment_chemin(valeur, defaut="inconnu", max_len=80):
    """
    Transforme une chaîne quelconque en un segment unique de nom de fichier/dossier
    sûr sur Windows et Linux (aucun séparateur, aucun `..`, aucun caractère interdit).
    """
    if valeur is None:
        return defaut
    s = str(valeur).strip()
    s = RE_SEGMENT_INVALIDE.sub("_", s)
    s = s.replace("..", "_")
    s = re.sub(r"\s+", "_", s)
    s = re.sub(r"_+", "_", s).strip(" ._")
    if not s or s in (".", ".."):
        return defaut
    return s[:max_len]


def valider_url_http(url, https_uniquement=False):
    """Vérifie qu'une URL est bien HTTP(S) avec un hôte non vide (exclut file://, etc.)."""
    if not url or not isinstance(url, str):
        return False
    try:
        parsed = urlparse(url.strip())
    except Exception:
        return False
    schemes_ok = ("https",) if https_uniquement else ("http", "https")
    return parsed.scheme.lower() in schemes_ok and bool(parsed.netloc)


SCHEMAS_PROXY_AUTORISES = ("http", "https", "socks5", "socks5h")


def valider_url_proxy(url):
    """
    Validates a proxy URL for yt-dlp (http, https, socks5, socks5h) with a non-empty hostname.
    Empty string / None is allowed and returns "".
    Rejects spaces, newlines, control characters, or leading '-' (anti-CLI argument injection).
    """
    if url is None:
        return ""
    if not isinstance(url, str):
        raise ValueError("Invalid proxy URL: expected a string.")
    if url == "":
        return ""
    if url.startswith("-"):
        raise ValueError("Invalid proxy URL: must not start with '-'.")
    if any(ch.isspace() or ord(ch) < 32 or ord(ch) == 127 for ch in url):
        raise ValueError("Invalid proxy URL: whitespace and control characters are not allowed.")
    try:
        parsed = urlparse(url)
    except Exception as exc:
        raise ValueError(f"Invalid proxy URL: {exc}") from exc
    scheme = (parsed.scheme or "").lower()
    if scheme not in SCHEMAS_PROXY_AUTORISES:
        raise ValueError(
            f"Invalid proxy URL scheme '{parsed.scheme}': allowed schemes are http, https, socks5, socks5h."
        )
    try:
        host = parsed.hostname
        port = parsed.port
    except ValueError as exc:
        raise ValueError(f"Invalid proxy URL host or port: {exc}") from exc
    if not host:
        raise ValueError("Invalid proxy URL: hostname must not be empty.")
    if port is not None and not (1 <= port <= 65535):
        raise ValueError("Invalid proxy URL: port out of range (1-65535).")
    return url


def masquer_credentials_url(url):
    """Masks any embedded credentials (user:pass@) in a URL before logging."""
    if not url:
        return ""
    s = str(url).strip()
    if not s:
        return ""
    try:
        parsed = urlparse(s)
        if not parsed.scheme or not parsed.hostname:
            return re.sub(r"://[^/\s@]+@", "://***@", s)
        host = parsed.hostname
        if ":" in host and not host.startswith("["):
            host = f"[{host}]"
        try:
            port = parsed.port
        except ValueError:
            port = None
        host_port = f"{host}:{port}" if port is not None else host
        has_creds = (
            parsed.username is not None
            or parsed.password is not None
            or "@" in parsed.netloc
        )
        netloc = f"***@{host_port}" if has_creds else host_port
        return urlunparse((
            parsed.scheme,
            netloc,
            parsed.path,
            parsed.params,
            parsed.query,
            parsed.fragment,
        ))
    except Exception:
        return re.sub(r"://[^/\s@]+@", "://***@", s)


# ==============================================================================
# 3. RÉSOLUTION STREAMERS.JSON POUR CHAPITRAGE (SOURCE UNIQUE DE VÉRITÉ)
# ==============================================================================

def _contient_hangul(texte):
    return any("\uac00" <= ch <= "\ud7a3" for ch in (texte or ""))


def charger_liste_streamers(chemin_streamers):
    """Charge la liste `streamers` depuis `streamers.json` (retourne [] en cas d'erreur)."""
    if not chemin_streamers or not os.path.isfile(chemin_streamers):
        return []
    try:
        with open(chemin_streamers, "r", encoding="utf-8") as f:
            data = json.load(f)
        if isinstance(data, dict) and isinstance(data.get("streamers"), list):
            return [s for s in data["streamers"] if isinstance(s, dict)]
    except Exception as e:
        logger.debug(f"Failed to read {chemin_streamers}: {e}")
    return []


def deviner_config_chapitres_depuis_titre(titre_video, chemin_streamers=None):
    """
    Détermine `(lang_ocr, format_chapitres)` à partir du titre (ou nom de fichier)
    en consultant en priorité `streamers.json` (`nom`, `nom_youtube`, `id_ou_url`).
    """
    titre = (titre_video or "").strip()
    titre_low = titre.lower()

    # 1. Correspondance directe dans streamers.json (par mot-clé le plus spécifique d'abord)
    candidats = []
    for s in charger_liste_streamers(chemin_streamers):
        lang = str(s.get("lang_ocr_chapitres") or "").strip()
        fmt = str(s.get("format_chapitres") or "").strip()
        if not lang:
            continue
        if not fmt:
            fmt = "ko_en" if lang == "ko" else "en"

        for champ in ("nom_youtube", "nom", "id_ou_url"):
            val = str(s.get(champ) or "").strip()
            # Ignore les longs IDs hexadécimaux CHZZK (32 chars) peu susceptibles d'être dans un titre
            if len(val) < 2 or (champ == "id_ou_url" and re.fullmatch(r"[0-9a-f]{24,}", val.lower())):
                continue
            candidats.append((len(val), val.lower(), lang, fmt))

    # Trie par longueur décroissante pour privilégier les correspondances les plus précises
    candidats.sort(key=lambda x: x[0], reverse=True)
    for _, cle_low, lang, fmt in candidats:
        if cle_low in titre_low:
            return lang, fmt

    # 2. Repli heuristique si streamers.json absent ou streamer non répertorié
    if "asking" in titre_low or "kermit" in titre_low:
        return "fr_en", "en"
    if _contient_hangul(titre) or any(k in titre_low for k in ("proud", "mn3", "heesugod", "knife", "chzzk")):
        return "ko", "ko_en"
    return "ko", "ko_en"


# ==============================================================================
# 4. TIMEZONES & TRACKER / CIRCUIT-BREAKER DE QUOTAS YOUTUBE DATA API v3
# ==============================================================================

def _nieme_dimanche_du_mois(annee, mois, n):
    """Retourne le jour du mois (1..31) du n-ième dimanche (1-indexé)."""
    premier = datetime(annee, mois, 1, tzinfo=timezone.utc)
    # weekday(): lundi=0 ... dimanche=6
    decalage = (6 - premier.weekday()) % 7
    return 1 + decalage + (n - 1) * 7


def obtenir_tz_pacifique(dt_utc=None):
    """
    Retourne la timezone `America/Los_Angeles` (heure officielle du reset quota YouTube).
    Fonctionne même sur Windows sans le paquet `tzdata`, via la règle officielle US DST
    (2e dimanche de mars 10:00 UTC -> 1er dimanche de novembre 09:00 UTC).
    """
    if ZoneInfo is not None:
        try:
            return ZoneInfo("America/Los_Angeles")
        except Exception:
            pass

    ref = dt_utc if dt_utc is not None else datetime.now(timezone.utc)
    if ref.tzinfo is None:
        ref = ref.replace(tzinfo=timezone.utc)
    else:
        ref = ref.astimezone(timezone.utc)

    annee = ref.year
    debut_pdt = datetime(annee, 3, _nieme_dimanche_du_mois(annee, 3, 2), 10, 0, tzinfo=timezone.utc)
    fin_pdt = datetime(annee, 11, _nieme_dimanche_du_mois(annee, 11, 1), 9, 0, tzinfo=timezone.utc)
    if debut_pdt <= ref < fin_pdt:
        return timezone(timedelta(hours=-7), name="PDT")
    return timezone(timedelta(hours=-8), name="PST")


def cle_jour_quota_youtube(maintenant=None):
    """Retourne la date courante 'YYYY-MM-DD' en heure du Pacifique (cycle quota YouTube)."""
    ts = time.time() if maintenant is None else float(maintenant)
    dt_utc = datetime.fromtimestamp(ts, tz=timezone.utc)
    tz_pt = obtenir_tz_pacifique(dt_utc)
    return dt_utc.astimezone(tz_pt).strftime("%Y-%m-%d")


def prochain_reset_quota_youtube_ts(maintenant=None, marge_sec=120):
    """
    Retourne le timestamp Unix du prochain minuit heure du Pacifique (+ marge_sec de sécurité).
    """
    ts = time.time() if maintenant is None else float(maintenant)
    dt_utc = datetime.fromtimestamp(ts, tz=timezone.utc)
    tz_pt = obtenir_tz_pacifique(dt_utc)
    dt_pt = dt_utc.astimezone(tz_pt)

    demain_date = (dt_pt + timedelta(days=1)).date()
    if ZoneInfo is not None and isinstance(tz_pt, ZoneInfo):
        reset_dt = datetime(
            demain_date.year, demain_date.month, demain_date.day,
            0, 0, 0, tzinfo=tz_pt
        )
    else:
        # Recalcule l'offset DST exact à la date du lendemain (important les nuits de changement d'heure)
        approx_utc = datetime(
            demain_date.year, demain_date.month, demain_date.day,
            8, 0, 0, tzinfo=timezone.utc
        )
        tz_demain = obtenir_tz_pacifique(approx_utc)
        reset_dt = datetime(
            demain_date.year, demain_date.month, demain_date.day,
            0, 0, 0, tzinfo=tz_demain
        )

    reset_ts = reset_dt.timestamp() + max(0, int(marge_sec))
    # Garde-fou si la date calculée tombait dans le passé (< 60s)
    if reset_ts <= ts + 60:
        reset_ts = ts + 3600
    return reset_ts


def detecter_type_erreur_quota_youtube(sortie_texte):
    """
    Analyse un texte d'erreur YouTube API / youtubeuploader et retourne :
    - 'quota'        : quota journalier GCP (envois ou unités, reset à 00:00 America/Los_Angeles)
    - 'upload_limit' : limite du nombre d'uploads par chaîne sur 24h glissantes
    - None           : pas une erreur de quota
    """
    if not sortie_texte:
        return None
    texte_min = str(sortie_texte).lower()
    marqueurs_upload_limit = (
        "uploadlimitexceeded",
        "exceeded the number of videos",
    )
    if any(m in texte_min for m in marqueurs_upload_limit):
        return "upload_limit"

    marqueurs_quota = (
        "quotaexceeded",
        "dailylimitexceeded",
        "exceeded your quota",
        "rate limit exceeded",
        "userratelimitexceeded",
    )
    if any(m in texte_min for m in marqueurs_quota):
        return "quota"

    return None


class YouTubeQuotaTracker:
    """
    Suivi persistant, thread-safe et partageable inter-processus (orchestrateur + retro_chapitres)
    de la consommation estimée du quota YouTube Data API v3 et de son circuit-breaker.
    """

    def __init__(self, chemin_fichier, limite_journaliere=QUOTA_YT_JOURNALIER_DEFAUT):
        self.chemin_fichier = chemin_fichier
        self.limite_journaliere = max(1000, int(limite_journaliere))
        self._lock = threading.Lock()

    def _etat_vierge(self, jour_pt):
        return {
            "jour_pt": jour_pt,
            "limite_journaliere": self.limite_journaliere,
            "unites_estimees": 0,
            "par_source": {},
            "operations": {},
            "quota_bloque_jusqua": 0.0,
            "type_blocage": "",
            "raison_blocage": "",
            "derniere_maj": datetime.now().isoformat(timespec="seconds"),
        }

    def _charger_interne(self, maintenant=None):
        ts = time.time() if maintenant is None else float(maintenant)
        jour_pt = cle_jour_quota_youtube(ts)
        try:
            data, _ = lire_json_avec_secours(
                self.chemin_fichier,
                autoriser_backup=True,
                type_attendu=dict,
            )
        except LectureJsonErreur as e:
            logger.warning(f"[YT Quota] Failed to read {self.chemin_fichier}, resetting: {e}")
            data = None

        if not isinstance(data, dict) or data.get("jour_pt") != jour_pt:
            etat = self._etat_vierge(jour_pt)
            # Préserve un blocage upload_limit (fenêtre glissante 24h) s'il est encore actif après minuit PT
            if isinstance(data, dict):
                jusqua = float(data.get("quota_bloque_jusqua") or 0.0)
                if data.get("type_blocage") == "upload_limit" and jusqua > ts:
                    etat["quota_bloque_jusqua"] = jusqua
                    etat["type_blocage"] = "upload_limit"
                    etat["raison_blocage"] = str(data.get("raison_blocage") or "")
            return etat

        data.setdefault("limite_journaliere", self.limite_journaliere)
        data.setdefault("unites_estimees", 0)
        data.setdefault("par_source", {})
        data.setdefault("operations", {})
        data.setdefault("quota_bloque_jusqua", 0.0)
        data.setdefault("type_blocage", "")
        data.setdefault("raison_blocage", "")
        # Lève automatiquement un blocage expiré
        if float(data.get("quota_bloque_jusqua") or 0.0) <= ts:
            data["quota_bloque_jusqua"] = 0.0
            data["type_blocage"] = ""
            data["raison_blocage"] = ""
        return data

    def _sauver_interne(self, etat):
        etat["derniere_maj"] = datetime.now().isoformat(timespec="seconds")
        try:
            ecrire_json_atomique(self.chemin_fichier, etat, garder_backup=True)
        except Exception as e:
            logger.warning(f"[YT Quota] Failed to save {self.chemin_fichier}: {e}")

    def enregistrer_consommation(self, source, operation, unites, quantite=1, maintenant=None):
        """Enregistre une opération YouTube Data API v3 et retourne l'état mis à jour."""
        cout = max(0, int(unites)) * max(1, int(quantite))
        with self._lock:
            etat = self._charger_interne(maintenant=maintenant)
            etat["unites_estimees"] = int(etat.get("unites_estimees", 0)) + cout
            par_src = etat.setdefault("par_source", {})
            par_src[source] = int(par_src.get(source, 0)) + cout
            ops = etat.setdefault("operations", {})
            ops[operation] = int(ops.get(operation, 0)) + max(1, int(quantite))
            self._sauver_interne(etat)
            return dict(etat)

    def enregistrer_upload_orchestrateur(self, nb_playlists=0, avec_miniature=True, maintenant=None):
        """
        Enregistre un upload complet : 1 envoi dans le compteur `videos.insert`, et les unités
        de thumbnails.set + playlistItems.insert dans le quota général.
        """
        nb_pl = max(0, int(nb_playlists))
        with self._lock:
            etat = self._charger_interne(maintenant=maintenant)
            cout_total = 0
            ops = etat.setdefault("operations", {})
            ops["videos.insert"] = int(ops.get("videos.insert", 0)) + 1

            if avec_miniature:
                cout_total += COUT_YT_THUMBNAIL
                ops["thumbnails.set"] = int(ops.get("thumbnails.set", 0)) + 1

            if nb_pl > 0:
                cout_total += COUT_YT_PLAYLIST_ADD * nb_pl
                ops["playlistItems.insert"] = int(ops.get("playlistItems.insert", 0)) + nb_pl

            etat["unites_estimees"] = int(etat.get("unites_estimees", 0)) + cout_total
            par_src = etat.setdefault("par_source", {})
            par_src["orchestrateur"] = int(par_src.get("orchestrateur", 0)) + cout_total
            self._sauver_interne(etat)
            return dict(etat)

    def signaler_quota_depasse(
        self,
        source,
        type_erreur="quota",
        raison="",
        delai_fallback_min=360,
        maintenant=None,
    ):
        """
        Active le circuit-breaker global YouTube :
        - 'quota'        : pause jusqu'au prochain minuit America/Los_Angeles (+2 min)
        - 'upload_limit' : pause pour `delai_fallback_min` minutes (fenêtre glissante 24h)
        Retourne le timestamp Unix de reprise prévue.
        """
        ts = time.time() if maintenant is None else float(maintenant)
        with self._lock:
            etat = self._charger_interne(maintenant=ts)
            if type_erreur == "upload_limit":
                jusqua = ts + max(5, int(delai_fallback_min)) * 60
            else:
                jusqua = prochain_reset_quota_youtube_ts(maintenant=ts)
                # Les compteurs ne sont pas modifiés : l'erreur de Google ne dit pas lequel des
                # deux quotas (envois ou unités) est atteint. Le blocage suffit à l'affichage.

            etat["quota_bloque_jusqua"] = max(float(etat.get("quota_bloque_jusqua") or 0.0), jusqua)
            etat["type_blocage"] = type_erreur or "quota"
            etat["raison_blocage"] = f"[{source}] {str(raison or 'quota exceeded')[:240]}"
            self._sauver_interne(etat)
            return etat["quota_bloque_jusqua"]

    def est_bloque(self, maintenant=None):
        """Retourne `(bloque: bool, jusqua_ts: float, raison: str)`."""
        ts = time.time() if maintenant is None else float(maintenant)
        with self._lock:
            etat = self._charger_interne(maintenant=ts)
            jusqua = float(etat.get("quota_bloque_jusqua") or 0.0)
            if jusqua > ts:
                return True, jusqua, str(etat.get("raison_blocage") or "")
            return False, 0.0, ""

    def lever_blocage_manuel(self, maintenant=None):
        """Permet à l'utilisateur (Web UI / CLI) de lever manuellement le circuit-breaker quota."""
        ts = time.time() if maintenant is None else float(maintenant)
        with self._lock:
            etat = self._charger_interne(maintenant=ts)
            etat["quota_bloque_jusqua"] = 0.0
            etat["type_blocage"] = ""
            etat["raison_blocage"] = ""
            self._sauver_interne(etat)
            return True

    def obtenir_resume(self, maintenant=None):
        """Retourne un résumé structuré prêt pour les logs et la future Web UI."""
        ts = time.time() if maintenant is None else float(maintenant)
        with self._lock:
            etat = self._charger_interne(maintenant=ts)
            limite = max(1, int(etat.get("limite_journaliere", self.limite_journaliere)))
            utilisees = int(etat.get("unites_estimees", 0))
            restantes = max(0, limite - utilisees)
            uploads = int((etat.get("operations") or {}).get("videos.insert", 0))
            uploads_restants = max(0, QUOTA_YT_UPLOADS_JOURNALIER - uploads)
            prochain_reset = prochain_reset_quota_youtube_ts(maintenant=ts, marge_sec=0)
            jusqua = float(etat.get("quota_bloque_jusqua") or 0.0)
            # Un envoi complet demande 1 envoi + les unités de la miniature et d'une playlist
            complets_restants = min(
                uploads_restants,
                restantes // (COUT_YT_THUMBNAIL + COUT_YT_PLAYLIST_ADD),
            )
            if jusqua > ts and etat.get("type_blocage") == "quota":
                complets_restants = 0
            return {
                "jour_pt": etat["jour_pt"],
                "unites_estimees": utilisees,
                "limite_journaliere": limite,
                "unites_restantes": restantes,
                "pourcentage": round(min(100.0, (utilisees / limite) * 100.0), 1),
                "uploads_jour": uploads,
                "limite_uploads_jour": QUOTA_YT_UPLOADS_JOURNALIER,
                "pourcentage_uploads": round(min(100.0, uploads / QUOTA_YT_UPLOADS_JOURNALIER * 100.0), 1),
                "uploads_complets_restants": complets_restants,
                "par_source": dict(etat.get("par_source", {})),
                "operations": dict(etat.get("operations", {})),
                "bloque": jusqua > ts,
                "quota_bloque_jusqua": jusqua,
                "type_blocage": etat.get("type_blocage", ""),
                "raison_blocage": etat.get("raison_blocage", ""),
                "prochain_reset_ts": prochain_reset,
                "reset_dans_sec": max(0, int(prochain_reset - ts)),
            }


# ==============================================================================
# 5. CHEMINS PORTABLES (ENV VARS), VERROU D'INSTANCE OS & GARDE-FOU DISQUE
# ==============================================================================

RE_CHEMIN_WINDOWS = re.compile(r"^[A-Za-z]:[\\/]")


def est_chemin_windows_absolu(chemin):
    """Détecte un chemin Windows absolu (ex. 'C:\\Users\\...') pour éviter de le créer littéralement sous Linux."""
    return bool(chemin and RE_CHEMIN_WINDOWS.match(str(chemin).strip()))


def resoudre_chemin_portable(valeur_config, defaut, env_var=None, nom_param=""):
    """
    Résout un chemin avec ordre de priorité :
    1. Variable d'environnement `env_var` si renseignée
    2. `valeur_config` (ignorée avec avertissement si chemin Windows détecté sous Linux/macOS)
    3. `defaut`
    """
    if env_var:
        val_env = os.environ.get(env_var, "").strip()
        if val_env:
            return os.path.expanduser(val_env)

    val_cfg = str(valeur_config or "").strip()
    if val_cfg:
        if os.name != "nt" and est_chemin_windows_absolu(val_cfg):
            logger.warning(
                f"[Config] Ignoring Windows path on Linux for '{nom_param or env_var}': "
                f"{val_cfg} -> using {defaut}"
            )
            return os.path.expanduser(defaut)
        return os.path.expanduser(val_cfg)

    return os.path.expanduser(defaut)


def resoudre_chemins_runtime(dir_script):
    """
    Résout les dossiers et fichiers standards via variables d'environnement optionnelles.
    Si aucune variable d'env n'est définie, tous les fichiers restent dans `dir_script`
    (100 % rétrocompatible Windows actuel).
    """
    def _dir(env_name, fallback):
        v = os.environ.get(env_name, "").strip()
        return os.path.expanduser(v) if v else fallback

    dir_config = _dir("ORCH_CONFIG_DIR", dir_script)
    dir_state = _dir("ORCH_STATE_DIR", dir_script)
    dir_secrets = _dir("ORCH_SECRETS_DIR", dir_script)
    dir_logs = _dir("ORCH_LOGS_DIR", os.path.join(dir_script, "logs"))

    return {
        "dir_config": dir_config,
        "dir_state": dir_state,
        "dir_secrets": dir_secrets,
        "dir_logs": dir_logs,
        "fichier_config": os.path.join(dir_config, "config.json"),
        "fichier_streamers": os.path.join(dir_config, "streamers.json"),
        "fichier_maps": os.path.join(dir_config, "ow2_maps.json"),
        "fichier_secrets": os.path.join(dir_secrets, "secrets.json"),
        "fichier_client_secrets": os.path.join(dir_secrets, "client_secrets.json"),
        "fichier_yt_uploader_token": os.path.join(dir_secrets, "request.token"),
        "fichier_yt_chapters_token": os.path.join(dir_secrets, "yt_chapters_token.json"),
        "fichier_historique": os.path.join(dir_state, "historique_vods.json"),
        "fichier_vods_ignorees": os.path.join(dir_state, "vods_ignorees.json"),
        "fichier_vod_catalog": os.path.join(dir_state, "vod_catalog.json"),
        "fichier_state": os.path.join(dir_state, "state.json"),
        "fichier_quota": os.path.join(dir_state, "quota_usage.json"),
        "fichier_pid": os.path.join(dir_state, "orchestrateur.pid"),
        "fichier_lock": os.path.join(dir_state, "orchestrateur.lock"),
        "dir_backups": os.path.join(dir_state, "backups_descriptions"),
    }


def verifier_permissions_secrets(chemins_secrets):
    """
    Sous POSIX/Linux, vérifie et resserre automatiquement les permissions des fichiers
    de secrets/tokens à 0600 (lecture/écriture propriétaire uniquement).
    """
    if os.name == "nt":
        return
    for chemin in chemins_secrets:
        if not chemin or not os.path.isfile(chemin):
            continue
        try:
            mode_actuel = os.stat(chemin).st_mode & 0o777
            if mode_actuel & 0o077:
                os.chmod(chemin, 0o600)
                logger.info(
                    f"[Security] Tightened permissions ({oct(mode_actuel)} -> 0o600) on {os.path.basename(chemin)}"
                )
        except OSError as e:
            logger.warning(f"[Security] Failed to restrict permissions on {chemin}: {e}")


def obtenir_espace_disque(chemin):
    """Retourne un dict JSON-sérialisable sur l'espace disque de la partition contenant `chemin`."""
    cible = chemin
    while cible and not os.path.exists(cible):
        parent = os.path.dirname(cible)
        if parent == cible:
            break
        cible = parent
    try:
        usage = shutil.disk_usage(cible or ".")
        total_go = usage.total / (1024 ** 3)
        utilise_go = usage.used / (1024 ** 3)
        libre_go = usage.free / (1024 ** 3)
        pct = (usage.used / usage.total * 100.0) if usage.total > 0 else 0.0
        return {
            "chemin": cible,
            "total_go": round(total_go, 1),
            "utilise_go": round(utilise_go, 1),
            "libre_go": round(libre_go, 1),
            "pct_utilise": round(pct, 1),
        }
    except OSError as e:
        logger.warning(f"[Disk] Failed to read free disk space on {chemin}: {e}")
        return {
            "chemin": chemin,
            "total_go": 0.0,
            "utilise_go": 0.0,
            "libre_go": 0.0,
            "pct_utilise": 0.0,
        }


class VerrouInstanceUnique:
    """
    Verrou d'instance unique atomique au niveau OS (zéro TOCTOU, libéré automatiquement
    par le noyau en cas de crash ou SIGKILL) :
    - POSIX / Linux : fcntl.flock(LOCK_EX | LOCK_NB)
    - Windows       : msvcrt.locking(LK_NBLCK, 1)
    Écrit également le PID dans `chemin_pid` pour compatibilité avec les scripts stop.
    """

    def __init__(self, chemin_lock, chemin_pid=None):
        self.chemin_lock = chemin_lock
        self.chemin_pid = chemin_pid
        self._fd = None
        self._acquis = False

    def acquerir(self):
        """Tente d'acquérir le verrou sans bloquer. Retourne True si acquis, False si déjà tenu."""
        if self._acquis:
            return True

        dossier = os.path.dirname(os.path.abspath(self.chemin_lock)) or "."
        os.makedirs(dossier, exist_ok=True)

        fd = os.open(self.chemin_lock, os.O_CREAT | os.O_RDWR, 0o600)
        try:
            if os.name == "nt":
                import msvcrt
                # Garantit au moins 1 octet à verrouiller à l'offset 0
                if os.fstat(fd).st_size == 0:
                    os.write(fd, b" ")
                os.lseek(fd, 0, os.SEEK_SET)
                msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
            else:
                import fcntl
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            os.close(fd)
            return False

        self._fd = fd
        self._acquis = True

        # Enregistre le PID courant dans le fichier lock (et dans orchestrateur.pid si configuré)
        try:
            pid_bytes = f"{os.getpid()}\n".encode("utf-8")
            os.lseek(self._fd, 0, os.SEEK_SET)
            os.write(self._fd, pid_bytes)
            if os.name != "nt":
                os.ftruncate(self._fd, len(pid_bytes))
            os.fsync(self._fd)
        except OSError:
            pass

        if self.chemin_pid:
            try:
                ecrire_texte_atomique(self.chemin_pid, f"{os.getpid()}\n")
            except Exception as e:
                logger.warning(f"Failed to write PID file {self.chemin_pid}: {e}")

        return True

    def liberer(self):
        """Libère proprement le verrou OS et nettoie le fichier PID si propriétaire."""
        if not self._acquis:
            return
        self._acquis = False

        if self._fd is not None:
            try:
                if os.name == "nt":
                    import msvcrt
                    os.lseek(self._fd, 0, os.SEEK_SET)
                    msvcrt.locking(self._fd, msvcrt.LK_UNLCK, 1)
                else:
                    import fcntl
                    fcntl.flock(self._fd, fcntl.LOCK_UN)
            except OSError:
                pass
            try:
                os.close(self._fd)
            except OSError:
                pass
            self._fd = None

        if self.chemin_pid and os.path.exists(self.chemin_pid):
            try:
                with open(self.chemin_pid, "r", encoding="utf-8") as f:
                    contenu = f.read().strip()
                if contenu == str(os.getpid()):
                    os.remove(self.chemin_pid)
            except OSError:
                pass


# ==============================================================================
# 8. EXTRACTION AUTOMATIQUE DE DATE VOD & HELPERS AUTH / COOKIES
# ==============================================================================

MOIS_TEXTUELS = {
    "jan": 1, "january": 1, "janvier": 1, "janv": 1,
    "feb": 2, "february": 2, "fevrier": 2, "février": 2, "fev": 2, "févr": 2,
    "mar": 3, "march": 3, "mars": 3,
    "apr": 4, "april": 4, "avril": 4, "avr": 4,
    "may": 5, "mai": 5,
    "jun": 6, "june": 6, "juin": 6,
    "jul": 7, "july": 7, "juillet": 7, "juil": 7,
    "aug": 8, "august": 8, "aout": 8, "août": 8,
    "sep": 9, "sept": 9, "september": 9, "septembre": 9,
    "oct": 10, "october": 10, "octobre": 10,
    "nov": 11, "november": 11, "novembre": 11,
    "dec": 12, "december": 12, "decembre": 12, "décembre": 12, "déc": 12,
}

RE_COOKIES_BROWSER_VALIDE = re.compile(r"^[A-Za-z0-9_.:+\-/\\]{2,80}$")


def _valider_date_ymd(annee, mois, jour):
    try:
        y, m, d = int(annee), int(mois), int(jour)
        if not (2016 <= y <= 2035):
            return None
        dt = datetime(y, m, d)
        return dt.strftime("%Y-%m-%d")
    except ValueError:
        return None


def _extraire_date_depuis_texte(texte):
    """Extrait une date ISO 'YYYY-MM-DD' depuis un titre ou un nom de fichier."""
    s = str(texte or "").strip()
    if not s:
        return None

    # 1. Format ISO ou YYYY/MM/DD ou YYYY.MM.DD ou YYYY_MM_DD
    m = re.search(r"(?<!\d)(20[123]\d)[\-/. _](\d{1,2})[\-/. _](\d{1,2})(?!\d)", s)
    if m:
        res = _valider_date_ymd(m.group(1), m.group(2), m.group(3))
        if res:
            return res

    # 2. Format compact YYYYMMDD (ex: 20250624_1930_chzzk_MN3.mp4)
    m = re.search(r"(?<!\d)(20[123]\d)(\d{2})(\d{2})(?!\d)", s)
    if m:
        res = _valider_date_ymd(m.group(1), m.group(2), m.group(3))
        if res:
            return res

    # 3. Format européen JJ MM AAAA / JJ-MM-AAAA / JJ/MM/AAAA / JJ.MM.AAAA
    # (format natif des titres YouTube de l'orchestrateur : 'MN3 VOD 21 12 2026')
    m = re.search(r"(?<!\d)(\d{1,2})[\-/. ](\d{1,2})[\-/. ](20[123]\d)(?!\d)", s)
    if m:
        res = _valider_date_ymd(m.group(3), m.group(2), m.group(1))
        if res:
            return res

    # 4. Formats textuels EN/FR : 'June 24, 2025' ou '24 juin 2025'
    m = re.search(r"\b([A-Za-zÀ-ÿ]{3,10})\.?\s+(\d{1,2})(?:st|nd|rd|th)?,?\s+(20[123]\d)\b", s)
    if m:
        mois = MOIS_TEXTUELS.get(m.group(1).lower())
        if mois:
            res = _valider_date_ymd(m.group(3), mois, m.group(2))
            if res:
                return res

    m = re.search(r"\b(\d{1,2})\s+([A-Za-zÀ-ÿ]{3,10})\.?\s+(20[123]\d)\b", s)
    if m:
        mois = MOIS_TEXTUELS.get(m.group(2).lower())
        if mois:
            res = _valider_date_ymd(m.group(3), mois, m.group(1))
            if res:
                return res

    return None


def extraire_date_vod(titre="", nom_fichier="", published_at=""):
    """
    Détermine la date ISO 'YYYY-MM-DD' d'une VOD par ordre de fiabilité :
    1. Nom du fichier local (ex: 20250620_1930_chzzk_MN3.mp4)
    2. Titre YouTube (ex: MN3 VOD 15 03 2025 — prioritaire sur publishedAt en cas de ré-upload tardif)
    3. Date de publication YouTube ISO (snippet.publishedAt)
    Retourne None si aucune date fiable n'est trouvée.
    """
    for candidat in (os.path.basename(str(nom_fichier or "")), titre):
        d = _extraire_date_depuis_texte(candidat)
        if d:
            return d

    if published_at:
        m = re.match(r"^(20[123]\d)-(\d{2})-(\d{2})", str(published_at).strip())
        if m:
            res = _valider_date_ymd(m.group(1), m.group(2), m.group(3))
            if res:
                return res

    return None


def valider_spec_cookies_browser(valeur):
    """Valide une spécification yt-dlp --cookies-from-browser (ex: 'firefox', 'firefox:default-release')."""
    s = str(valeur or "").strip()
    if not s:
        return ""
    if s.startswith("-") or ".." in s or not RE_COOKIES_BROWSER_VALIDE.fullmatch(s):
        raise ValueError(
            "Invalid browser specification for --cookies-from-browser (e.g. 'firefox', 'edge', 'chrome')."
        )
    return s


def lire_web_ui_token_depuis_secrets(chemin_secrets):
    """
    Lit optionnellement la clé `web_ui_token` depuis secrets.json sans jamais loguer sa valeur.
    - Fichier absent ou clé vide -> "" (aucun jeton configuré).
    - Fichier présent mais illisible/invalide -> lève `LectureJsonErreur` : l'appelant ne doit pas
      confondre "pas de jeton" et "jeton impossible à lire".
    """
    if not chemin_secrets or not os.path.exists(chemin_secrets):
        return ""
    try:
        # utf-8-sig : tolère le BOM ajouté par certains éditeurs Windows
        with open(chemin_secrets, "r", encoding="utf-8-sig") as f:
            data = json.load(f)
    except Exception as e:
        # Type d'erreur uniquement : jamais le contenu du fichier
        raise LectureJsonErreur(f"secrets.json unreadable ({type(e).__name__})") from None
    if not isinstance(data, dict):
        raise LectureJsonErreur("secrets.json unreadable (JSON object expected)")
    return str(data.get("web_ui_token") or "").strip()
