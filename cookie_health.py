"""Reliable health checks for the yt-dlp `yt_cookies.txt` file.

- Local analysis: key YouTube auth cookies present + nearest auth expiry (never exposes values).
- Cached real probe (`yt-dlp --simulate --skip-download --cookies <file>`, every 12h or on demand).
- Passive invalidation when yt-dlp reports `Sign in to confirm you're not a bot`.
- Anti-spam alert tiers (`soon` / `expired`), reset whenever the cookies file changes.
"""
import json
import logging
import os
import re
import shutil
import subprocess
import tempfile
import threading
import time

from vod_common import valider_url_proxy

logger = logging.getLogger("OrchestrateurVOD.Cookies")

COOKIES_AUTH_CLES = ("LOGIN_INFO", "SID", "SAPISID", "__Secure-3PSID", "__Secure-3PAPISID")
COOKIES_AUTH_REQUIS = ("SAPISID", "__Secure-3PAPISID", "LOGIN_INFO")
SONDE_AUTO = os.environ.get("ORCH_COOKIES_PROBE_AUTO", "0") == "1"  # manual-only by default (Test button)
SONDE_INTERVALLE_SEC = 12 * 3600
SONDE_URL = ":ytsubs"
JOURS_ALERTE_DEFAUT = 7
AGE_ALERTE_JOURS_DEFAUT = 25
NOM_ETAT = "yt_cookies_health.json"
MARQUEURS_INVALIDES = (
    "sign in to confirm",
    "cookies are no longer valid",
    "have likely been rotated",
    "use --cookies",
    "login details are needed",
)
_RANG = {"": 0, "ok": 0, "soon": 1, "expired": 2}
_verrou = threading.Lock()


def chemin_etat(chemin_cookies):
    return os.path.join(os.path.dirname(os.path.abspath(chemin_cookies)), NOM_ETAT)


def signature_fichier(chemin_cookies):
    """Changes whenever yt_cookies.txt is replaced or modified."""
    try:
        st = os.stat(chemin_cookies)
        return f"{st.st_mtime_ns}:{st.st_size}"
    except OSError:
        return ""


def lire_etat(chemin_cookies):
    try:
        with open(chemin_etat(chemin_cookies), "r", encoding="utf-8") as f:
            d = json.load(f)
        if isinstance(d, dict) and d.get("sig") == signature_fichier(chemin_cookies):
            return d
    except (OSError, ValueError):
        pass
    # Missing or stale (cookies file changed): fresh state, alert tiers reset.
    return {"sig": signature_fichier(chemin_cookies), "palier_alerte": "", "invalide": False,
            "invalide_raison": "", "sonde": {}}


def _ecrire_etat(chemin_cookies, etat):
    p = chemin_etat(chemin_cookies)
    tmp = p + ".tmp"
    try:
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(etat, f, ensure_ascii=False)
        os.replace(tmp, p)
    except OSError:
        pass


def analyser_cookies(chemin_cookies):
    """Parses a Netscape file: total count, auth cookies found and nearest auth expiry (epoch or None)."""
    nb = 0
    auth = set()
    expirations = []
    try:
        with open(chemin_cookies, "r", encoding="utf-8", errors="replace") as f:
            for lig in f:
                s = lig.strip()
                if s.startswith("#HttpOnly_"):
                    s = s[len("#HttpOnly_"):]
                if not s or s.startswith("#"):
                    continue
                p = s.split("\t")
                if len(p) < 7:
                    continue
                nb += 1
                nom = p[5].strip()
                dom = p[0].lower()
                if nom in COOKIES_AUTH_CLES and ("youtube.com" in dom or "google.com" in dom):
                    auth.add(nom)
                    try:
                        exp = int(float(p[4]))
                    except ValueError:
                        exp = 0
                    if exp > 0:  # 0 = session cookie, no fixed expiry
                        expirations.append(exp)
    except OSError:
        pass
    return {
        "nb_cookies": nb,
        "auth_presents": sorted(auth),
        "expiration_proche": min(expirations) if expirations else None,
    }


def marquer_invalide(chemin_cookies, raison="Sign in to confirm you're not a bot", notifier=None):
    """Passive invalidation: flags cookies as revoked immediately and alerts once per file version."""
    if not chemin_cookies or not os.path.isfile(chemin_cookies):
        return False
    with _verrou:
        etat = lire_etat(chemin_cookies)
        etat["invalide"] = True
        etat["invalide_raison"] = str(raison)[:200]
        etat["sonde"] = {"ts": time.time(), "resultat": "invalid"}
        _ecrire_etat(chemin_cookies, etat)
    if notifier is not None:
        alerter_si_necessaire(chemin_cookies, notifier)
    return True


def erreur_indique_cookies_invalides(texte):
    t = str(texte or "").lower()
    return any(m in t for m in MARQUEURS_INVALIDES)


def _nettoyer_detail(texte, max_len=160):
    """Returns a single-line sanitized snippet without leaking cookie values or proxy credentials."""
    t = str(texte or "")
    for line in t.splitlines():
        s = line.strip()
        if not s:
            continue
        s = re.sub(r"(?i)(cookie|authorization|set-cookie)\s*[:=]\s*\S+", r"\1=[REDACTED]", s)
        s = re.sub(r"(?i)((?:https?|socks5h?)://)[^/\s@]+@", r"\1***@", s)
        return s[:max_len]
    return ""


def tester_sonde(chemin_cookies, force=False, runner=None, notifier=None, intervalle=SONDE_INTERVALLE_SEC, proxy=None):
    """Real lightweight yt-dlp probe, cached for `intervalle` seconds. Returns the probe dict."""
    if not os.path.isfile(chemin_cookies):
        return {}
    with _verrou:
        etat = lire_etat(chemin_cookies)
        s = etat.get("sonde") or {}
        if not force and s and (time.time() - float(s.get("ts", 0))) < intervalle:
            return s
    detail = ""
    tmp_cookies = None
    try:
        proxy_url = ""
        if proxy:
            try:
                proxy_url = valider_url_proxy(proxy)
            except ValueError:
                # Never fall back to a direct connection. The parser message may quote credentials: drop it.
                raise ValueError("Invalid yt-dlp proxy URL: test blocked, no direct connection used") from None
        fd, tmp_cookies = tempfile.mkstemp(prefix="yt_cookies_probe_", suffix=".txt")
        os.close(fd)
        shutil.copyfile(chemin_cookies, tmp_cookies)
        cmd = ["yt-dlp", "--flat-playlist", "--playlist-end", "1",
               "--socket-timeout", "15"]
        if proxy_url:
            cmd.extend(["--proxy", proxy_url])
        cmd.extend(["--cookies", tmp_cookies, "--", SONDE_URL])
        if runner is not None:
            rc, sortie = runner(cmd)
        else:
            r = subprocess.run(cmd, capture_output=True, text=True, timeout=90,
                               encoding="utf-8", errors="replace")
            rc, sortie = r.returncode, (r.stderr or "") + (r.stdout or "")
        if erreur_indique_cookies_invalides(sortie):
            resultat = "invalid"
            detail = _nettoyer_detail(sortie)
            logger.warning("Cookie probe invalid: %s", detail or f"exit code {rc}")
        elif rc == 0:
            resultat = "ok"
        else:
            resultat = "unknown"  # network / yt-dlp problem: do not blame the cookies
            detail = _nettoyer_detail(sortie)
            logger.warning("Cookie probe inconclusive (rc=%s): %s", rc, detail or "no output")
    except Exception as exc:
        resultat = "unknown"
        detail = _nettoyer_detail(str(exc) or exc.__class__.__name__)
        logger.warning("Cookie probe failed: %s", detail)
    finally:
        if tmp_cookies:
            try:
                os.unlink(tmp_cookies)
            except OSError:
                pass
    with _verrou:
        etat = lire_etat(chemin_cookies)
        etat["sonde"] = {"ts": time.time(), "resultat": resultat, "detail": detail}
        if resultat == "invalid":
            etat["invalide"] = True
            etat["invalide_raison"] = "Server-side rejection (yt-dlp probe)"
        elif resultat == "ok":
            etat["invalide"] = False
            etat["invalide_raison"] = ""
        _ecrire_etat(chemin_cookies, etat)
        sonde = dict(etat["sonde"])
    if notifier is not None:
        alerter_si_necessaire(chemin_cookies, notifier)
    return sonde


def evaluer(chemin_cookies, jours_alerte=JOURS_ALERTE_DEFAUT, age_alerte_jours=AGE_ALERTE_JOURS_DEFAUT, maintenant=None):
    """Returns the health verdict: niveau in ok|soon|expired, plus reason and details (no secrets)."""
    now = time.time() if maintenant is None else maintenant
    ana = analyser_cookies(chemin_cookies)
    etat = lire_etat(chemin_cookies)
    try:
        age_j = round(max(0.0, (now - os.path.getmtime(chemin_cookies)) / 86400.0), 1)
    except OSError:
        age_j = None
    exp = ana["expiration_proche"]
    jours_restants = round((exp - now) / 86400.0, 1) if exp else None
    niveau, raison = "ok", "ok"
    if etat.get("invalide"):
        niveau, raison = "expired", "revoked"
    elif ana["nb_cookies"] == 0:
        niveau, raison = "expired", "empty"
    elif not ana["auth_presents"]:
        niveau, raison = "expired", "no_auth"
    elif not any(k in ana["auth_presents"] for k in COOKIES_AUTH_REQUIS):
        niveau, raison = "expired", "missing_auth"
    elif jours_restants is not None and jours_restants <= 0:
        niveau, raison = "expired", "expired"
    elif jours_restants is not None and jours_restants <= jours_alerte:
        niveau, raison = "soon", "expiry"
    elif age_j is not None and age_j >= age_alerte_jours:
        niveau, raison = "soon", "age"
    return {
        **ana,
        "niveau": niveau,
        "raison": raison,
        "age_jours": age_j,
        "jours_restants": jours_restants,
        "sonde": etat.get("sonde") or {},
    }


def alerter_si_necessaire(chemin_cookies, notifier, jours_alerte=JOURS_ALERTE_DEFAUT, age_alerte_jours=AGE_ALERTE_JOURS_DEFAUT):
    """Sends at most one Discord alert per tier (`soon`, `expired`) per cookies file version."""
    ev = evaluer(chemin_cookies, jours_alerte, age_alerte_jours)
    niveau = ev["niveau"]
    with _verrou:
        etat = lire_etat(chemin_cookies)
        if _RANG[niveau] == 0 or _RANG[niveau] <= _RANG.get(etat.get("palier_alerte", ""), 0):
            return False
        etat["palier_alerte"] = niveau
        _ecrire_etat(chemin_cookies, etat)
    if niveau == "soon":
        if ev["raison"] == "expiry":
            detail = f"yt-dlp cookies expire soon (in {max(0.0, ev['jours_restants']):.1f} days). Re-export yt_cookies.txt."
        else:
            detail = f"yt_cookies.txt is {ev['age_jours']:.0f} days old. Re-export it soon."
        ctx = "yt-dlp cookies: expiring soon"
    else:
        causes = {
            "revoked": "YouTube rejected the cookies (bot check / revoked session).",
            "expired": "Authentication cookies have expired.",
            "no_auth": "No YouTube authentication cookie found (LOGIN_INFO / SID / SAPISID / __Secure-3PSID).",
            "missing_auth": "Missing active YouTube auth cookie (SAPISID / __Secure-3PAPISID / LOGIN_INFO).",
            "empty": "No cookie found in the file.",
        }
        detail = causes.get(ev["raison"], "Cookies invalid.") + " Re-export yt_cookies.txt."
        ctx = "yt-dlp cookies: expired or revoked"
    try:
        notifier.notifier_auth_ou_cookies_expire(ctx, detail)
    except Exception:
        pass
    return True
