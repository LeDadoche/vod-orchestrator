"""
Safe update checker and installer for `yt-dlp` and `streamlink`:
1. Compares local installed versions against latest official GitHub releases.
2. Parses release notes to flag potential pipeline regressions
   (breaking changes, CLI flags, Twitch/CHZZK/YouTube, Python support).
3. One-click manual upgrade protected by 4 safeguards:
   - Refused while any live recording or download is active
   - Records exact previous version before upgrading
   - Post-install smoke test on all critical CLI flags
   - Automatic rollback to the previous version on failure
"""

import re
import sys
import time
import logging
import threading
import subprocess
from importlib import metadata as importlib_metadata

import requests

logger = logging.getLogger("OrchestrateurVOD.Updater")

OUTILS_GERES = {
    "yt-dlp": {
        "pip_name": "yt-dlp",
        "pip_spec": "yt-dlp[default]",
        "bin_name": "yt-dlp",
        "github_repo": "yt-dlp/yt-dlp",
        "flags_critiques": (
            "--force-ipv4",
            "--cookies",
            "--cookies-from-browser",
            "--live-from-start",
            "--no-live-from-start",
            "--extractor-args",
            "--print",
            "--concurrent-fragments",
            "--socket-timeout",
        ),
        "mots_cles_pipeline": (
            "youtube", "twitch", "chzzk", "cookies", "hls", "live-from-start",
            "force-ipv4", "extractor-args", "ffmpeg",
        ),
    },
    "streamlink": {
        "pip_name": "streamlink",
        "bin_name": "streamlink",
        "github_repo": "streamlink/streamlink",
        "flags_critiques": (
            "--hls-live-restart",
            "--stream-segment-threads",
            "--retry-streams",
            "--retry-max",
            "--force",
        ),
        "mots_cles_pipeline": (
            "twitch", "chzzk", "hls-live-restart", "stream-segment-threads",
            "hls", "ffmpeg", "plugin",
        ),
    },
}

MOTS_CLES_RISQUE_ELEVE = (
    "breaking",
    "removed",
    "drop support",
    "dropped support",
    "incompatible",
    "no longer supported",
    "deprecated",
    "python 3.10",
    "python 3.11",
    "python 3.12",
)

_lock_updater = threading.Lock()
_cache_check = {"ts": 0.0, "data": None}


def normaliser_tuple_version(v_str):
    """Converts '2026.03.17' or 'v8.6.3' into a comparable integer tuple."""
    s = str(v_str or "").strip().lstrip("vV")
    nums = re.findall(r"\d+", s)
    return tuple(int(n) for n in nums[:5]) if nums else (0,)


def lire_version_locale(nom_outil):
    """Reads the installed version of a tool (`--version` with `importlib.metadata` fallback)."""
    spec = OUTILS_GERES[nom_outil]
    try:
        res = subprocess.run(
            [spec["bin_name"], "--version"],
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=15,
        )
        if res.returncode == 0:
            sortie = (res.stdout or res.stderr or "").strip().splitlines()[0]
            m = re.search(r"(\d+(?:\.\d+)+)", sortie)
            if m:
                return m.group(1)
    except Exception:
        pass
    try:
        return importlib_metadata.version(spec["pip_name"])
    except Exception:
        return ""


def _nettoyer_ligne_release_note(ligne):
    """Cleans raw GitHub release-note Markdown for compact display."""
    s = str(ligne or "").strip()
    if not s or s.startswith("#"):
        return ""
    # Strip Markdown bullets, links, bold/code markers
    s = re.sub(r"^[*\-•+]\s+", "", s).strip()
    s = re.sub(r"\[([^\]]+)\]\(https?://[^)]+\)", r"\1", s)
    s = s.replace("**", "").replace("__", "").replace("`", "").strip()
    # Skip short section headers (e.g. "youtube", "Core:", "Extractors")
    if len(s) < 12 or s.endswith(":") or " " not in s:
        return ""
    return s


def analyser_notes_version(nom_outil, notes_brutes):
    """
    Scans GitHub release notes to extract:
    - `niveau_risque`: 'faible' | 'attention' | 'eleve'
    - `alertes`      : lines matching breaking changes / removals / deprecations
    - `pertinents`   : lines referencing Twitch, CHZZK, YouTube, or critical CLI flags (excluding internal tests)
    """
    spec = OUTILS_GERES[nom_outil]
    texte = str(notes_brutes or "")
    alertes = []
    pertinents = []

    for ligne in texte.splitlines():
        l_clean = _nettoyer_ligne_release_note(ligne)
        if not l_clean:
            continue
        l_low = l_clean.lower()

        # Skip internal unit test / maintenance lines
        if l_low.startswith(("tests:", "tests.", "test:", "test_", "chore:", "ci:", "docs:")):
            continue

        est_risque = any(k in l_low for k in MOTS_CLES_RISQUE_ELEVE)
        est_pertinent = any(k in l_low for k in spec["mots_cles_pipeline"]) or any(
            fl in l_low for fl in spec["flags_critiques"]
        )

        if est_risque and len(alertes) < 8:
            alertes.append(l_clean[:220])
        elif est_pertinent and len(pertinents) < 8:
            pertinents.append(l_clean[:220])

    if alertes:
        niveau = "eleve" if any(
            any(k in a.lower() for k in ("breaking", "removed", "incompatible", "dropped support"))
            for a in alertes
        ) else "attention"
    elif pertinents:
        niveau = "attention"
    else:
        niveau = "faible"

    return {
        "niveau_risque": niveau,
        "alertes": alertes,
        "pertinents": pertinents,
    }


def verifier_compatibilite_outil(nom_outil):
    """
    Post-upgrade smoke test: verifies that the binary responds to `--version` and `--help`
    and still supports all critical CLI flags.
    Returns `(ok: bool, missing_flags: list[str], detail: str)`.
    """
    spec = OUTILS_GERES[nom_outil]
    ver = lire_version_locale(nom_outil)
    if not ver:
        return False, list(spec["flags_critiques"]), f"{nom_outil} not found or --version failed"

    try:
        res = subprocess.run(
            [spec["bin_name"], "--help"],
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=20,
        )
    except Exception as e:
        return False, list(spec["flags_critiques"]), f"Failed to execute {nom_outil} --help: {e}"

    if res.returncode != 0:
        return False, list(spec["flags_critiques"]), f"{nom_outil} --help exited with code {res.returncode}"

    aide = (res.stdout or "") + "\n" + (res.stderr or "")
    manquants = [fl for fl in spec["flags_critiques"] if fl not in aide]
    if manquants:
        return False, manquants, f"Critical flags missing after update: {', '.join(manquants)}"
    return True, [], f"{nom_outil} {ver} verified ({len(spec['flags_critiques'])} critical flags OK)"


def verifier_mises_a_jour(forcer=False, timeout=10):
    """Queries GitHub Releases for yt-dlp and streamlink (5-minute cache unless forcer=True)."""
    maintenant = time.time()
    if not forcer and _cache_check["data"] is not None and (maintenant - _cache_check["ts"]) < 300.0:
        return _cache_check["data"]

    outils = {}
    for nom_outil, spec in OUTILS_GERES.items():
        ver_locale = lire_version_locale(nom_outil)
        entree = {
            "outil": nom_outil,
            "version_locale": ver_locale or "unknown",
            "version_distante": "",
            "maj_disponible": False,
            "date_release": "",
            "release_url": f"https://github.com/{spec['github_repo']}/releases",
            "notes_extrait": "",
            "analyse_risque": {"niveau_risque": "faible", "alertes": [], "pertinents": []},
            "erreur": "",
        }
        try:
            url_api = f"https://api.github.com/repos/{spec['github_repo']}/releases/latest"
            resp = requests.get(
                url_api,
                headers={"User-Agent": "OrchestrateurVOD/2.0", "Accept": "application/vnd.github+json"},
                timeout=timeout,
            )
            if resp.status_code != 200:
                entree["erreur"] = f"GitHub API HTTP {resp.status_code}"
            else:
                rel = resp.json()
                tag = str(rel.get("tag_name") or "").strip().lstrip("vV")
                body = str(rel.get("body") or "")
                entree["version_distante"] = tag
                entree["date_release"] = str(rel.get("published_at") or "")[:10]
                entree["release_url"] = str(rel.get("html_url") or entree["release_url"])
                entree["notes_extrait"] = body[:3500]
                entree["analyse_risque"] = analyser_notes_version(nom_outil, body)
                if ver_locale and tag:
                    entree["maj_disponible"] = normaliser_tuple_version(tag) > normaliser_tuple_version(ver_locale)
        except Exception as e:
            entree["erreur"] = str(e)

        outils[nom_outil] = entree

    res = {
        "verifie_a": time.strftime("%Y-%m-%d %H:%M:%S"),
        "outils": outils,
    }
    _cache_check["ts"] = maintenant
    _cache_check["data"] = res
    return res


def mettre_a_jour_outil(nom_outil, est_occupe_cb=None):
    """
    Upgrades `yt-dlp` or `streamlink` via pip, checks critical CLI flag compatibility,
    and automatically rolls back to the previous version on failure.
    """
    if nom_outil not in OUTILS_GERES:
        raise ValueError(f"Unsupported tool: '{nom_outil}'. Allowed: {', '.join(OUTILS_GERES.keys())}")

    if est_occupe_cb is not None:
        occupe, raison = est_occupe_cb()
        if occupe:
            raise RuntimeError(f"Update refused: {raison}. Retry once no live recording or download is active.")

    if not _lock_updater.acquire(blocking=False):
        raise RuntimeError("An update is already in progress.")

    try:
        spec = OUTILS_GERES[nom_outil]
        ancienne_version = lire_version_locale(nom_outil)
        logger.info(f"[Updater] Updating {nom_outil} (current version: {ancienne_version or '?'})...")

        res_pip = subprocess.run(
            [sys.executable, "-m", "pip", "install", "--upgrade", spec.get("pip_spec", spec["pip_name"])],
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=180,
        )
        if res_pip.returncode != 0:
            err_pip = (res_pip.stderr or res_pip.stdout or "")[-400:]
            raise RuntimeError(f"pip install --upgrade {nom_outil} failed: {err_pip}")

        nouvelle_version = lire_version_locale(nom_outil)
        ok_smoke, flags_manquants, detail_smoke = verifier_compatibilite_outil(nom_outil)
        if not ok_smoke:
            logger.error(f"[Updater] Smoke test FAILED after updating {nom_outil} ({nouvelle_version}): {detail_smoke}")
            rollback_ok = False
            if ancienne_version:
                logger.warning(f"[Updater] Automatic rollback to {nom_outil}=={ancienne_version}...")
                res_rb = subprocess.run(
                    [sys.executable, "-m", "pip", "install", "--force-reinstall", f"{spec.get('pip_spec', spec['pip_name'])}=={ancienne_version}"],
                    capture_output=True,
                    text=True,
                    encoding="utf-8",
                    errors="replace",
                    timeout=180,
                )
                rollback_ok = (res_rb.returncode == 0)
            _cache_check["ts"] = 0.0
            raise RuntimeError(
                f"Smoke test failed ({detail_smoke}). "
                f"{'Automatic rollback succeeded to ' + ancienne_version if rollback_ok else 'Manual rollback recommended.'}"
            )

        _cache_check["ts"] = 0.0
        logger.info(
            f"[Updater] {nom_outil} updated successfully: {ancienne_version} -> {nouvelle_version} ({detail_smoke})"
        )
        return {
            "ok": True,
            "outil": nom_outil,
            "ancienne_version": ancienne_version,
            "nouvelle_version": nouvelle_version,
            "smoke_test": detail_smoke,
            "flags_manquants": flags_manquants,
        }
    finally:
        _lock_updater.release()
