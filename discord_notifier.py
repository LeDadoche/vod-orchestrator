"""
Lightweight, customizable Discord Webhook notification client
(no heavy Discord library, non-blocking, anti-spam) for VOD Orchestrator.

- Webhook URLs are read only from `secrets.json` (or environment variables), never logged in plaintext:
  - `discord_webhook_url`     : default channel (shared fallback)
  - `discord_webhook_uploads` : dedicated lives & uploads channel (#uploads)
  - `discord_webhook_alertes` (or alias `discord_webhook_alerts`): dedicated alerts channel (#alerts)
- Full customization via `config.json` (`discord_username`, `discord_mention_alertes`, `discord_events`):
  per-event toggle, target channel, embed title/body templates with `{...}` variables,
  optional mention on critical alerts, and 1-click per-event preview.
"""

import os
import re
import json
import time
import logging
import threading
from datetime import datetime, timezone

import requests

logger = logging.getLogger("OrchestrateurVOD.Discord")

RE_DISCORD_WEBHOOK = re.compile(
    r"^https://(?:(?:ptb|canary)\.)?discord(?:app)?\.com/api/webhooks/\d{16,22}/[A-Za-z0-9_-]{20,}$"
)
# Any webhook path (even truncated or malformed) found in free text such as a requests/urllib3 exception
RE_WEBHOOK_DANS_TEXTE = re.compile(r"(/api/(?:v\d+/)?webhooks/)[^\s\"'<>()]+", re.IGNORECASE)
RE_VAR_TPL = re.compile(r"\{([a-zA-Z0-9_]+)\}")

COULEUR_OK = 0x2ECC71       # Green
COULEUR_INFO = 0x5B8CFF     # Blue
COULEUR_LIVE = 0x9146FF     # Purple
COULEUR_WARN = 0xF39C12     # Orange
COULEUR_ERR = 0xE74C3C      # Red
COULEUR_CYAN = 0x22D3EE     # Cyan
COULEUR_TEST = 0x9B59B6     # Magenta/purple: dedicated to test alerts
PREFIXE_TEST = "[TEST] "
PREFIXE_PYTEST = "[PYTEST] "
_ENV_TRUE_VALUES = frozenset({"1", "true", "yes", "on"})


def est_execution_pytest():
    """Returns True when running inside a pytest session."""
    return bool(os.environ.get("PYTEST_CURRENT_TEST"))


def _env_autorise_pytest_discord():
    """Strictly parses ORCH_DISCORD_ALLOW_PYTEST (1/true/yes/on -> True; other non-empty -> False; unset -> None)."""
    raw = os.environ.get("ORCH_DISCORD_ALLOW_PYTEST")
    if raw is None or not str(raw).strip():
        return None
    return str(raw).strip().lower() in _ENV_TRUE_VALUES

# Complete catalog of 15 lifecycle events (hot-editable from the Web UI)
EVENEMENTS_DISCORD_DEFAUT = {
    "live_demarre": {
        "label": "Live stream started",
        "groupe": "Lives & VODs",
        "actif": True,
        "canal": "uploads",
        "mention": False,
        "couleur": COULEUR_LIVE,
        "titre": "🔴 Live started: {streamer} ({plateforme})",
        "corps": "Recording started via **{outil}**.\n{titre_live}",
        "vars": ["streamer", "plateforme", "outil", "titre_live"],
        "exemple": {"streamer": "MN3", "plateforme": "CHZZK", "outil": "streamlink", "titre_live": "OW2 Ranked KR Top 10"},
    },
    "live_termine": {
        "label": "Live stream finished",
        "groupe": "Lives & VODs",
        "actif": True,
        "canal": "uploads",
        "mention": False,
        "couleur": COULEUR_INFO,
        "titre": "⏹️ Live finished: {streamer} ({plateforme})",
        "corps": "Captured duration: **{duree}** · Local size: **{taille}**.\nOfficial VOD check scheduled in **{attente_h}h**.",
        "vars": ["streamer", "plateforme", "duree", "taille", "attente_h"],
        "exemple": {"streamer": "MN3", "plateforme": "CHZZK", "duree": "2h15m", "taille": "8.42 GB", "attente_h": "1"},
    },
    "vod_en_queue": {
        "label": "VOD ready in upload queue",
        "groupe": "Lives & VODs",
        "actif": False,
        "canal": "uploads",
        "mention": False,
        "couleur": COULEUR_CYAN,
        "titre": "📦 VOD queued for upload: {streamer}",
        "corps": "File: `{fichier}` ({taille})\nSource: **{source}**",
        "vars": ["streamer", "plateforme", "fichier", "taille", "source"],
        "exemple": {"streamer": "Proud", "plateforme": "CHZZK", "fichier": "20261222_1800_chzzk_Proud.mp4", "taille": "6.10 GB", "source": "Official VOD"},
    },
    "ocr_termine": {
        "label": "OW2 chapter analysis completed",
        "groupe": "OCR & YouTube Upload",
        "actif": False,
        "canal": "uploads",
        "mention": False,
        "couleur": COULEUR_INFO,
        "titre": "🗺️ OCR chaptering completed: {titre}",
        "corps": "**{chapitres}** chapter(s) generated in **{duree}** (profile `{profil}`, {appels_ocr} OCR calls).",
        "vars": ["titre", "chapitres", "duree", "profil", "appels_ocr"],
        "exemple": {"titre": "MN3 - 22 12 2026 - VOD from CHZZK", "chapitres": "7", "duree": "42s", "profil": "ban_top_right", "appels_ocr": "19"},
    },
    "upload_demarre": {
        "label": "YouTube upload started",
        "groupe": "OCR & YouTube Upload",
        "actif": False,
        "canal": "uploads",
        "mention": False,
        "couleur": COULEUR_INFO,
        "titre": "⬆️ YouTube upload started: {titre}",
        "corps": "Size: **{taille}** · Visibility: **{visibilite}** · Chapters: **{chapitres}**",
        "vars": ["titre", "taille", "visibilite", "chapitres", "streamer"],
        "exemple": {"titre": "MN3 - 22 12 2026 - VOD from CHZZK", "taille": "5.94 GB", "visibilite": "public", "chapitres": "6", "streamer": "MN3"},
    },
    "upload_reussi": {
        "label": "YouTube upload succeeded",
        "groupe": "OCR & YouTube Upload",
        "actif": True,
        "canal": "uploads",
        "mention": False,
        "couleur": COULEUR_OK,
        "titre": "✅ Upload completed: {titre}",
        "corps": "Link: {url}\nSize: **{taille}** · Duration: **{duree}** · Chapters: **{chapitres}** · Visibility: **{visibilite}**",
        "vars": ["titre", "url", "video_id", "taille", "duree", "chapitres", "visibilite", "quota_pct"],
        "exemple": {
            "titre": "엠엔쓰리 (MN3) - 22 12 2026 - VOD from CHZZK",
            "url": "https://youtu.be/dQw4w9WgXcQ",
            "video_id": "dQw4w9WgXcQ",
            "taille": "5.94 GB",
            "duree": "4m06s",
            "chapitres": "6",
            "visibilite": "public",
            "quota_pct": "16.5%",
        },
    },
    "upload_echec_retry": {
        "label": "Temporary upload failure",
        "groupe": "OCR & YouTube Upload",
        "actif": False,
        "canal": "alertes",
        "mention": False,
        "couleur": COULEUR_WARN,
        "titre": "⚠️ Upload deferred ({tentative}/{max_tentatives}): {fichier}",
        "corps": "Next retry scheduled around **{prochain_essai}**.\n```{erreur}```",
        "vars": ["fichier", "tentative", "max_tentatives", "prochain_essai", "erreur"],
        "exemple": {"fichier": "20261222_1800_chzzk_MN3.mp4", "tentative": "1", "max_tentatives": "5", "prochain_essai": "17:30:00", "erreur": "Network timeout"},
    },
    "upload_echec_definitif": {
        "label": "Permanent upload failure",
        "groupe": "Critical Alerts",
        "actif": True,
        "canal": "alertes",
        "mention": True,
        "couleur": COULEUR_ERR,
        "titre": "❌ Permanent failure ({tentatives} attempts): {fichier}",
        "corps": "Kept in `failed_uploads/` for manual inspection.\n```{erreur}```",
        "vars": ["fichier", "tentatives", "erreur"],
        "exemple": {"fichier": "20261222_1800_chzzk_MN3.mp4", "tentatives": "5", "erreur": "HTTP 500 backendError"},
    },
    "quota_bloque": {
        "label": "YouTube quota limit reached",
        "groupe": "Critical Alerts",
        "actif": True,
        "canal": "alertes",
        "mention": True,
        "couleur": COULEUR_WARN,
        "titre": "⏸️ YouTube quota reached — Uploads paused",
        "corps": "Type: **{type_erreur}** (source: `{source}`).\nAutomatic resume scheduled around **{heure_reset}**.",
        "vars": ["type_erreur", "source", "heure_reset"],
        "exemple": {"type_erreur": "quotaExceeded", "source": "orchestrator", "heure_reset": "2026-12-23 09:02:00"},
    },
    "quota_repris": {
        "label": "YouTube quota block cleared",
        "groupe": "OCR & YouTube Upload",
        "actif": True,
        "canal": "uploads",
        "mention": False,
        "couleur": COULEUR_OK,
        "titre": "▶️ YouTube quota cleared — Uploads resumed",
        "corps": "YouTube quota circuit-breaker cleared. The upload queue has resumed.",
        "vars": [],
        "exemple": {},
    },
    "disque_bas": {
        "label": "Critical free disk space",
        "groupe": "Critical Alerts",
        "actif": True,
        "canal": "alertes",
        "mention": True,
        "couleur": COULEUR_ERR,
        "titre": "💾 Critical disk space ({libre_go} GB free)",
        "corps": "Operation blocked: **{contexte}**.\nFree: **{libre_go} GB** < minimum threshold **{seuil_go} GB**.",
        "vars": ["libre_go", "seuil_go", "contexte"],
        "exemple": {"libre_go": "8.4", "seuil_go": "15.0", "contexte": "catchup MN3_chzzk"},
    },
    "auth_expire": {
        "label": "OAuth token or yt-dlp cookies expired",
        "groupe": "Critical Alerts",
        "actif": True,
        "canal": "alertes",
        "mention": True,
        "couleur": COULEUR_WARN,
        "titre": "🔑 Authentication required ({contexte})",
        "corps": "Action required: renew `yt_cookies.txt` or the OAuth token.\n```{detail}```",
        "vars": ["contexte", "detail"],
        "exemple": {"contexte": "youtubeuploader", "detail": "invalid_grant: Token has been expired or revoked"},
    },
    "guetteur": {
        "label": "Twitch watcher on the router down or recovered",
        "groupe": "Critical Alerts",
        "actif": True,
        "canal": "alertes",
        "mention": False,
        "couleur": COULEUR_WARN,
        "titre": "📡 Twitch watcher: {etat}",
        "corps": "{detail}",
        "vars": ["etat", "detail"],
        "exemple": {"etat": "problem", "detail": "The router does not answer."},
    },
    "nouvelles_maps": {
        "label": "New OW2 map(s) detected by OverFast",
        "groupe": "Maintenance & System",
        "actif": True,
        "canal": "alertes",
        "mention": False,
        "couleur": COULEUR_INFO,
        "titre": "🆕 New OW2 map(s) added ({nb})",
        "corps": "OverFast added: **{maps}**.\nAdd the Korean name in the *OCR Control* tab if needed.",
        "vars": ["nb", "maps"],
        "exemple": {"nb": "1", "maps": "Wuxing University"},
    },
    "backup_cree": {
        "label": "Critical backup created",
        "groupe": "Maintenance & System",
        "actif": False,
        "canal": "uploads",
        "mention": False,
        "couleur": COULEUR_INFO,
        "titre": "🗄️ Critical backup created: {archive}",
        "corps": "Size: **{taille_ko} KB** · **{nb_fichiers}** SHA-256 verified critical file(s).",
        "vars": ["archive", "taille_ko", "nb_fichiers"],
        "exemple": {"archive": "orchestrateur_backup_20261222_043000.tar.gz", "taille_ko": "28.7", "nb_fichiers": "8"},
    },
    "demarrage_arret": {
        "label": "Orchestrator startup or shutdown",
        "groupe": "Maintenance & System",
        "actif": True,
        "canal": "alertes",
        "mention": False,
        "couleur": COULEUR_INFO,
        "titre": "🚀 VOD Orchestrator: {action}",
        "corps": "Host: **{os_info}** · Free disk: **{libre_go} GB**.",
        "vars": ["action", "os_info", "libre_go"],
        "exemple": {"action": "started", "os_info": "Windows (PID 3112)", "libre_go": "650.2"},
    },
}


def valider_url_webhook_discord(url):
    s = str(url or "").strip()
    if not s:
        return ""
    if not RE_DISCORD_WEBHOOK.fullmatch(s):
        return ""
    return s


def masquer_webhooks(texte):
    """Replaces the `<id>/<token>` part of any Discord webhook URL in a text with `***` (safe for logs and UI)."""
    return RE_WEBHOOK_DANS_TEXTE.sub(r"\1***", str(texte or ""))


def rendre_modele_texte(modele, variables):
    """Replaces known `{var}` tokens without raising KeyError/ValueError on arbitrary braces."""
    if not modele:
        return ""
    vals = {str(k): ("" if v is None else str(v)) for k, v in (variables or {}).items()}
    return RE_VAR_TPL.sub(lambda m: vals.get(m.group(1), m.group(0)), str(modele)).strip()


class DiscordNotifier:
    """Thread-safe, asynchronous, customizable, anti-spam Discord Webhook manager."""

    def __init__(self, chemin_secrets="", timeout=8):
        self.chemin_secrets = chemin_secrets
        self.timeout = int(timeout)
        self._lock = threading.Lock()
        self._dernier_envoi_cle = {}

        self.actif = True
        self.username = "VOD Orchestrator"
        self.mention_alertes = ""
        self.allow_pytest_notifications = False
        self._events_cfg = self._construire_events_defaut()

        # Backward-compatible legacy flags
        self.notif_live = True
        self.notif_upload = True
        self.notif_alertes = True
        self.notif_backup = False

    @staticmethod
    def _construire_events_defaut():
        out = {}
        for eid, d in EVENEMENTS_DISCORD_DEFAUT.items():
            out[eid] = {
                "actif": bool(d["actif"]),
                "canal": d["canal"],
                "mention": bool(d["mention"]),
                "titre": d["titre"],
                "corps": d["corps"],
            }
        return out

    def configurer_options(self, cfg):
        """Hot-reloads filters, bot display name, mentions, and templates from config.json."""
        if not isinstance(cfg, dict):
            return
        self.actif = bool(cfg.get("discord_notifications_activer", True))
        self.username = str(cfg.get("discord_username") or "VOD Orchestrator").strip()[:80] or "VOD Orchestrator"
        self.mention_alertes = str(cfg.get("discord_mention_alertes") or "").strip()[:120]
        self.allow_pytest_notifications = bool(cfg.get("discord_allow_pytest_notifications", False))

        # Backward compatibility with legacy global toggles
        self.notif_live = bool(cfg.get("discord_notif_live_demarre", True))
        self.notif_upload = bool(cfg.get("discord_notif_upload_reussi", True))
        self.notif_alertes = bool(cfg.get("discord_notif_alertes", True))
        self.notif_backup = bool(cfg.get("discord_notif_backup", False))

        base = self._construire_events_defaut()
        # Apply legacy flags when present and not overridden per event
        if "discord_notif_live_demarre" in cfg:
            base["live_demarre"]["actif"] = self.notif_live
        if "discord_notif_upload_reussi" in cfg:
            base["upload_reussi"]["actif"] = self.notif_upload
        if "discord_notif_backup" in cfg:
            base["backup_cree"]["actif"] = self.notif_backup
        if "discord_notif_alertes" in cfg and not self.notif_alertes:
            for k in ("upload_echec_definitif", "quota_bloque", "disque_bas", "auth_expire", "guetteur", "nouvelles_maps"):
                base[k]["actif"] = False

        custom = cfg.get("discord_events")
        if isinstance(custom, dict):
            for eid, ov in custom.items():
                if eid not in base or not isinstance(ov, dict):
                    continue
                if "actif" in ov:
                    base[eid]["actif"] = bool(ov["actif"])
                canal = str(ov.get("canal") or "").strip().lower()
                if canal in ("uploads", "alertes", "default"):
                    base[eid]["canal"] = canal
                if "mention" in ov:
                    base[eid]["mention"] = bool(ov["mention"])
                if isinstance(ov.get("titre"), str) and ov["titre"].strip():
                    base[eid]["titre"] = ov["titre"].strip()[:240]
                if isinstance(ov.get("corps"), str):
                    base[eid]["corps"] = ov["corps"].strip()[:1600]

        with self._lock:
            self._events_cfg = base

    def exporter_schema_evenements(self):
        """Returns the complete schema (metadata + active config) for the Web UI Discord editor."""
        with self._lock:
            cur = {k: dict(v) for k, v in self._events_cfg.items()}
        liste = []
        for eid, meta in EVENEMENTS_DISCORD_DEFAUT.items():
            ec = cur.get(eid, {})
            liste.append({
                "id": eid,
                "label": meta["label"],
                "groupe": meta["groupe"],
                "vars": list(meta["vars"]),
                "defaut_titre": meta["titre"],
                "defaut_corps": meta["corps"],
                "defaut_canal": meta["canal"],
                "defaut_actif": meta["actif"],
                "defaut_mention": meta["mention"],
                "actif": ec.get("actif", meta["actif"]),
                "canal": ec.get("canal", meta["canal"]),
                "mention": ec.get("mention", meta["mention"]),
                "titre": ec.get("titre", meta["titre"]),
                "corps": ec.get("corps", meta["corps"]),
            })
        return {
            "actif": self.actif,
            "username": self.username,
            "mention_alertes": self.mention_alertes,
            "allow_pytest_notifications": bool(self.allow_pytest_notifications),
            "evenements": liste,
        }

    def pytest_notifications_autorisees(self):
        """Returns True if Discord delivery is explicitly allowed under pytest."""
        env_override = _env_autorise_pytest_discord()
        if env_override is not None:
            return env_override
        return bool(self.allow_pytest_notifications)

    def _lire_urls_webhooks(self):
        """Dynamically reads webhook URLs from environment variables and secrets.json."""
        data = {}
        if self.chemin_secrets and os.path.isfile(self.chemin_secrets):
            try:
                # utf-8-sig: tolerates the BOM added by some Windows editors
                with open(self.chemin_secrets, "r", encoding="utf-8-sig") as f:
                    lu = json.load(f)
                if isinstance(lu, dict):
                    data = lu
            except Exception:
                pass

        defaut_raw = str(os.environ.get("ORCH_DISCORD_WEBHOOK_URL", "") or data.get("discord_webhook_url", "")).strip()
        uploads_raw = str(os.environ.get("ORCH_DISCORD_WEBHOOK_UPLOADS", "") or data.get("discord_webhook_uploads", "")).strip()
        alertes_raw = str(
            os.environ.get("ORCH_DISCORD_WEBHOOK_ALERTES", "")
            or os.environ.get("ORCH_DISCORD_WEBHOOK_ALERTS", "")
            or data.get("discord_webhook_alertes", "")
            or data.get("discord_webhook_alerts", "")
        ).strip()

        defaut = valider_url_webhook_discord(defaut_raw)
        uploads = valider_url_webhook_discord(uploads_raw) or defaut
        alertes = valider_url_webhook_discord(alertes_raw) or defaut

        url_invalide = any(
            raw and not valider_url_webhook_discord(raw)
            for raw in (defaut_raw, uploads_raw, alertes_raw)
        )
        return {
            "default": defaut,
            "uploads": uploads,
            "alertes": alertes,
            "url_invalide": url_invalide,
            "raw_invalide": next((r for r in (alertes_raw, uploads_raw, defaut_raw) if r and not valider_url_webhook_discord(r)), ""),
        }

    def statut_configuration(self):
        """Returns configuration status (booleans only — never exposes secret URLs)."""
        urls = self._lire_urls_webhooks()
        return {
            "actif": self.actif,
            "configure": bool(urls["uploads"] or urls["alertes"]),
            "canal_uploads": bool(urls["uploads"]),
            "canal_alertes": bool(urls["alertes"]),
            "username": self.username,
            "mention_alertes": self.mention_alertes,
            "allow_pytest_notifications": bool(self.allow_pytest_notifications),
        }

    def _verifier_cooldown(self, dedupe_key, cooldown_sec):
        if not dedupe_key or not cooldown_sec or cooldown_sec <= 0:
            return True
        maintenant = time.monotonic()
        with self._lock:
            dernier = self._dernier_envoi_cle.get(dedupe_key, 0.0)
            if (maintenant - dernier) < float(cooldown_sec):
                return False
            self._dernier_envoi_cle[dedupe_key] = maintenant
        return True

    def _poster_embed(
        self,
        canal,
        titre,
        description="",
        couleur=COULEUR_INFO,
        champs=None,
        url_titre=None,
        content_prefix="",
        username_override="",
        is_test: bool = False,
    ):
        en_pytest = est_execution_pytest()
        if en_pytest and not self.pytest_notifications_autorisees():
            logger.info(
                "[Discord] Notification blocked during pytest execution "
                "(enable discord_allow_pytest_notifications or ORCH_DISCORD_ALLOW_PYTEST=1 to allow with [PYTEST] prefix)."
            )
            return False, "Discord notifications are blocked during pytest execution."

        titre = str(titre)
        if is_test:
            if not titre.startswith(PREFIXE_TEST) and not titre.startswith(f"{PREFIXE_PYTEST}{PREFIXE_TEST}"):
                titre = PREFIXE_TEST + titre
            couleur = COULEUR_TEST
        if en_pytest:
            if not titre.startswith(PREFIXE_PYTEST):
                titre = PREFIXE_PYTEST + titre
        urls = self._lire_urls_webhooks()
        url_cible = urls.get(canal) or urls.get("default")
        if not url_cible:
            if urls.get("url_invalide"):
                if "/channels/" in urls.get("raw_invalide", ""):
                    return (
                        False,
                        "Channel URL detected (/channels/) instead of a Webhook URL. "
                        "In Discord: Edit Channel -> Integrations -> Webhooks -> Copy Webhook URL "
                        "(expected prefix: https://discord.com/api/webhooks/...).",
                    )
                return (
                    False,
                    "Invalid Discord webhook URL in secrets.json "
                    "(expected format: https://discord.com/api/webhooks/<id>/<token>).",
                )
            return False, "No Discord webhook configured in secrets.json."

        nom_bot = str(username_override or self.username or "VOD Orchestrator").strip()[:80] or "VOD Orchestrator"
        embed = {
            "title": str(titre)[:250],
            "color": int(couleur),
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "footer": {"text": nom_bot},
        }
        if description:
            embed["description"] = str(description)[:1800]
        if url_titre:
            embed["url"] = str(url_titre)
        if champs:
            embed["fields"] = [
                {
                    "name": str(k)[:250],
                    "value": str(v)[:1000] if str(v).strip() else "—",
                    "inline": bool(inl),
                }
                for k, v, inl in champs[:15]
            ]

        payload = {
            "username": nom_bot,
            "embeds": [embed],
        }
        if content_prefix:
            payload["content"] = str(content_prefix)[:300]

        try:
            resp = requests.post(url_cible, json=payload, timeout=self.timeout)
            if resp.status_code in (200, 204):
                return True, "OK"
            if resp.status_code == 429:
                logger.warning("[Discord] Webhook rate-limited (HTTP 429); notification skipped.")
                return False, "HTTP 429 (Discord rate limit)"
            logger.warning(f"[Discord] Webhook delivery failed (HTTP {resp.status_code}).")
            return False, f"HTTP {resp.status_code}"
        except Exception as e:
            # requests/urllib3 exceptions embed the full webhook URL (token included): never expose them as is
            detail = masquer_webhooks(e)
            logger.warning(f"[Discord] Webhook network error: {detail}")
            return False, detail

    def _emettre_evenement(
        self,
        event_id,
        variables,
        champs=None,
        url_titre=None,
        dedupe_key=None,
        cooldown_sec=0,
        synchrone=False,
        forcer=False,
        is_test=False,
    ):
        meta = EVENEMENTS_DISCORD_DEFAUT.get(event_id)
        if not meta:
            return (False, f"Unknown event: {event_id}") if synchrone else False

        with self._lock:
            ev_cfg = dict(self._events_cfg.get(event_id, {}))

        if not forcer and not (self.actif and ev_cfg.get("actif", False)):
            return (False, "Event disabled") if synchrone else False

        if est_execution_pytest() and not self.pytest_notifications_autorisees():
            logger.info(
                f"[Discord] Event '{event_id}' blocked during pytest execution "
                "(enable discord_allow_pytest_notifications or ORCH_DISCORD_ALLOW_PYTEST=1 to allow with [PYTEST] prefix)."
            )
            return (False, "Discord notifications are blocked during pytest execution.") if synchrone else False

        if not forcer and not self._verifier_cooldown(dedupe_key, cooldown_sec):
            return (False, "Anti-spam cooldown active") if synchrone else False

        canal = ev_cfg.get("canal") or meta["canal"]
        titre = rendre_modele_texte(ev_cfg.get("titre") or meta["titre"], variables)
        corps = rendre_modele_texte(ev_cfg.get("corps") if ev_cfg.get("corps") is not None else meta["corps"], variables)
        mention = self.mention_alertes if (ev_cfg.get("mention") and self.mention_alertes) else ""

        if synchrone:
            return self._poster_embed(
                canal=canal,
                titre=titre,
                description=corps,
                couleur=meta["couleur"],
                champs=champs,
                url_titre=url_titre,
                content_prefix=mention,
                is_test=is_test,
            )

        urls = self._lire_urls_webhooks()
        if not (urls.get(canal) or urls.get("default")):
            return False

        def _tache():
            self._poster_embed(
                canal=canal,
                titre=titre,
                description=corps,
                couleur=meta["couleur"],
                champs=champs,
                url_titre=url_titre,
                content_prefix=mention,
            )

        threading.Thread(target=_tache, name=f"Discord-{event_id}", daemon=True).start()
        return True

    def envoyer_test(self, canal="alertes", is_test: bool = False):
        """Synchronous generic connection test for a channel."""
        return self._poster_embed(
            canal=canal,
            titre="VOD Orchestrator connection test",
            description="Discord Webhook notifications are operational.",
            couleur=COULEUR_OK,
            champs=[
                ("Tested channel", f"#{canal}", True),
                ("Status", "Operational", True),
            ],
            is_test=is_test,
        )

    def envoyer_test_evenement(self, event_id, override=None, is_test: bool = False):
        """Immediately sends a live preview of a customized event (supports unsaved overrides)."""
        meta = EVENEMENTS_DISCORD_DEFAUT.get(event_id)
        if not meta:
            return False, f"Unknown event: {event_id}"
        variables = meta.get("exemple", {})
        url_titre = variables.get("url")
        if isinstance(override, dict) and override:
            with self._lock:
                ev_cfg = dict(self._events_cfg.get(event_id, {}))
            canal = str(override.get("canal") or ev_cfg.get("canal") or meta["canal"]).strip().lower()
            if canal not in ("uploads", "alertes", "default"):
                canal = meta["canal"]
            titre_tpl = str(override.get("titre") if override.get("titre") is not None else (ev_cfg.get("titre") or meta["titre"])).strip() or meta["titre"]
            corps_tpl = str(override.get("corps") if override.get("corps") is not None else (ev_cfg.get("corps") if ev_cfg.get("corps") is not None else meta["corps"])).strip()
            use_mention = bool(override.get("mention", ev_cfg.get("mention", False)))
            mention_txt = str(override.get("mention_alertes") if override.get("mention_alertes") is not None else self.mention_alertes).strip()
            nom_override = str(override.get("username") or "").strip()[:80]
            return self._poster_embed(
                canal=canal,
                titre=rendre_modele_texte(titre_tpl, variables),
                description=rendre_modele_texte(corps_tpl, variables),
                couleur=meta["couleur"],
                url_titre=url_titre,
                content_prefix=mention_txt if (use_mention and mention_txt) else "",
                username_override=nom_override,
                is_test=is_test,
            )
        return self._emettre_evenement(
            event_id=event_id,
            variables=variables,
            url_titre=url_titre,
            synchrone=True,
            forcer=True,
            is_test=is_test,
        )

    # --- Lifecycle event helpers (15 events) ---

    def notifier_live_demarre(self, nom, plateforme, outil, titre_live=""):
        return self._emettre_evenement(
            "live_demarre",
            {"streamer": nom, "plateforme": str(plateforme).upper(), "outil": outil, "titre_live": titre_live or ""},
            dedupe_key=f"live:{nom}:{plateforme}",
            cooldown_sec=300,
        )

    def notifier_live_termine(self, nom, plateforme, duree_sec=0, taille_mo=0.0, attente_h=1.0):
        h, rem = divmod(int(max(0, duree_sec)), 3600)
        m = rem // 60
        duree_str = f"{h}h{m:02d}m" if h > 0 else f"{m}m"
        taille_str = f"{taille_mo / 1024:.2f} GB" if taille_mo >= 1024 else f"{taille_mo:.0f} MB"
        return self._emettre_evenement(
            "live_termine",
            {
                "streamer": nom,
                "plateforme": str(plateforme).upper(),
                "duree": duree_str,
                "taille": taille_str,
                "attente_h": f"{float(attente_h):g}",
            },
        )

    def notifier_vod_en_queue(self, nom, plateforme, fichier, taille_mo=0.0, source="VOD"):
        taille_str = f"{taille_mo / 1024:.2f} GB" if taille_mo >= 1024 else f"{taille_mo:.0f} MB"
        return self._emettre_evenement(
            "vod_en_queue",
            {
                "streamer": nom,
                "plateforme": str(plateforme).upper(),
                "fichier": fichier,
                "taille": taille_str,
                "source": source,
            },
        )

    def notifier_ocr_termine(self, titre, nb_chapitres=0, duree_sec=0.0, profil="?", appels_ocr=0):
        return self._emettre_evenement(
            "ocr_termine",
            {
                "titre": titre,
                "chapitres": str(nb_chapitres),
                "duree": f"{float(duree_sec):.0f}s",
                "profil": str(profil),
                "appels_ocr": str(appels_ocr),
            },
        )

    def notifier_upload_demarre(self, titre, taille_mo=0.0, visibilite="", nb_chapitres=0, streamer=""):
        taille_str = f"{taille_mo / 1024:.2f} GB" if taille_mo >= 1024 else f"{taille_mo:.0f} MB"
        return self._emettre_evenement(
            "upload_demarre",
            {
                "titre": titre,
                "taille": taille_str,
                "visibilite": visibilite or "unlisted",
                "chapitres": str(nb_chapitres) if nb_chapitres > 0 else "None",
                "streamer": streamer,
            },
        )

    def notifier_upload_reussi(
        self,
        titre,
        video_id="",
        url_youtube="",
        taille_mo=0.0,
        duree_sec=0.0,
        nb_chapitres=0,
        visibilite="",
        quota_pct="",
    ):
        taille_str = f"{taille_mo / 1024:.2f} GB" if taille_mo >= 1024 else f"{taille_mo:.0f} MB"
        mins, secs = divmod(int(max(0, duree_sec)), 60)
        return self._emettre_evenement(
            "upload_reussi",
            {
                "titre": titre,
                "url": url_youtube or "(link unavailable)",
                "video_id": video_id or "—",
                "taille": taille_str,
                "duree": f"{mins}m{secs:02d}s",
                "chapitres": str(nb_chapitres) if nb_chapitres > 0 else "None",
                "visibilite": visibilite or "unlisted",
                "quota_pct": f"{quota_pct}%" if quota_pct != "" else "—",
            },
            url_titre=url_youtube or None,
        )

    def notifier_upload_echec_retry(self, fichier, tentative, max_tentatives, prochain_essai, erreur=""):
        return self._emettre_evenement(
            "upload_echec_retry",
            {
                "fichier": fichier,
                "tentative": str(tentative),
                "max_tentatives": str(max_tentatives),
                "prochain_essai": str(prochain_essai),
                "erreur": str(erreur)[:400],
            },
            dedupe_key=f"retry:{fichier}:{tentative}",
            cooldown_sec=300,
        )

    def notifier_echec_definitif(self, fichier, tentatives, erreur=""):
        return self._emettre_evenement(
            "upload_echec_definitif",
            {"fichier": fichier, "tentatives": str(tentatives), "erreur": str(erreur)[:400]},
            dedupe_key=f"fail_def:{fichier}",
            cooldown_sec=3600,
        )

    def notifier_quota_bloque(self, type_erreur, heure_reset, source="orchestrator"):
        return self._emettre_evenement(
            "quota_bloque",
            {"type_erreur": str(type_erreur), "source": str(source), "heure_reset": str(heure_reset)},
            dedupe_key=f"quota:{type_erreur}",
            cooldown_sec=1800,
        )

    def notifier_quota_repris(self):
        return self._emettre_evenement("quota_repris", {}, dedupe_key="quota_repris", cooldown_sec=600)

    def notifier_disque_bas(self, libre_go, seuil_go, contexte=""):
        return self._emettre_evenement(
            "disque_bas",
            {"libre_go": f"{float(libre_go):.1f}", "seuil_go": f"{float(seuil_go):.1f}", "contexte": contexte or "archiving"},
            dedupe_key=f"disk:{contexte}",
            cooldown_sec=1800,
        )

    def notifier_auth_ou_cookies_expire(self, contexte, detail=""):
        return self._emettre_evenement(
            "auth_expire",
            {"contexte": str(contexte), "detail": str(detail)[:350]},
            dedupe_key=f"auth:{contexte}",
            cooldown_sec=3600,
        )

    def notifier_guetteur(self, etat, detail):
        return self._emettre_evenement("guetteur", {"etat": str(etat), "detail": str(detail)[:350]})

    def notifier_nouvelles_maps_overfast(self, ajoutees):
        if not ajoutees:
            return False
        noms = ", ".join(m.get("en", "?") for m in ajoutees)
        return self._emettre_evenement(
            "nouvelles_maps",
            {"nb": str(len(ajoutees)), "maps": noms},
            dedupe_key=f"maps:{noms}",
            cooldown_sec=86400,
        )

    def notifier_backup_cree(self, archive, taille_ko, nb_fichiers):
        return self._emettre_evenement(
            "backup_cree",
            {"archive": str(archive), "taille_ko": str(taille_ko), "nb_fichiers": str(nb_fichiers)},
        )

    def notifier_demarrage_arret(self, action, os_info, libre_go):
        return self._emettre_evenement(
            "demarrage_arret",
            {"action": str(action), "os_info": str(os_info), "libre_go": f"{float(libre_go):.1f}"},
        )
