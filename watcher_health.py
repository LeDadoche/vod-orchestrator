"""
Supervision of the router-side Twitch watcher (`guetteur/`).

The watcher runs 24/7 on a router and publishes `http://<router>/guetteur/<login>.json`, used as a
regular Twitch recovery source. This module only reads from the router: it checks that the watcher
is alive and follows every configured Twitch channel. The router fetches the channel list by itself
from `/api/watcher/channels`, so the application never needs any access to the router.
"""
import logging
import re
import socket
import threading
import time
from email.utils import parsedate_to_datetime
from urllib.parse import urlparse

import requests

logger = logging.getLogger("OrchestrateurVOD.Watcher")

URL_SUFFIX = "/guetteur/{login}.json"
CHECK_INTERVAL_SEC = 300
TWITCH_SILENCE_SEC = 1200      # the watcher polls Twitch every 2 minutes
ALERT_AFTER_SEC = 1500         # the router refreshes its channel list every 10 minutes
RE_LOGIN = re.compile(r"[a-z0-9_]{1,25}")


def watcher_bases(sources):
    """Base URLs (`http://router/guetteur`) of the enabled sources served by a watcher."""
    bases = []
    for s in sources if isinstance(sources, list) else []:
        url = str(s.get("url") or "").strip() if isinstance(s, dict) else ""
        if url.endswith(URL_SUFFIX) and s.get("actif", True):
            base = url[: -len("/{login}.json")]
            if base not in bases:
                bases.append(base)
    return bases


def twitch_logins(streamers):
    logins = []
    for s in streamers or []:
        if not isinstance(s, dict) or str(s.get("plateforme", "")).lower() != "twitch":
            continue
        login = str(s.get("id_ou_url") or "").strip().lower()
        if RE_LOGIN.fullmatch(login) and login not in logins:
            logins.append(login)
    return logins


def is_watcher_address(ip, sources):
    """True when `ip` is the router hosting a configured watcher."""
    ip = str(ip or "").removeprefix("::ffff:")
    for base in watcher_bases(sources):
        try:
            if ip and ip == socket.gethostbyname(urlparse(base).hostname or ""):
                return True
        except (OSError, UnicodeError):
            continue
    return False


def check_watcher(base, logins, timeout=8):
    """Returns `{"state", "detail"}`; state: ok, unreachable, outdated, twitch_silent or missing_channels."""
    try:
        r = requests.get(f"{base}/_statut.json", timeout=timeout)
    except requests.RequestException as e:
        return {"state": "unreachable", "detail": f"The router does not answer ({type(e).__name__})."}
    if r.status_code == 404:
        return {"state": "outdated", "detail": "Watcher missing or outdated. Run guetteur/installer_guetteur.py again."}
    try:
        data = r.json()
        followed = {str(c) for c in data["chaines"]}
        last_success = float(data["dernier_succes"])
        last_list = float(data["liste_appli"])
    except (ValueError, TypeError, KeyError):
        return {"state": "unreachable", "detail": f"Unexpected answer from the router (HTTP {r.status_code})."}

    # Compare the router's timestamps with its own clock, which may differ from this computer's
    try:
        now = parsedate_to_datetime(r.headers["Date"]).timestamp()
    except (KeyError, TypeError, ValueError):
        now = time.time()

    if now - last_success > TWITCH_SILENCE_SEC:
        return {"state": "twitch_silent", "detail": "The router answers, but the watcher no longer reaches Twitch."}
    missing = [c for c in logins if c not in followed]
    if missing:
        detail = f"Channels not followed: {', '.join(missing)}."
        if now - last_list > TWITCH_SILENCE_SEC:
            detail += " The router cannot read the channel list from this application (firewall or changed address)."
        return {"state": "missing_channels", "detail": detail}
    return {"state": "ok", "detail": ""}


class WatcherMonitor:
    """Checks every watcher periodically; alerts once per lasting problem, then once on recovery."""

    def __init__(self, read_sources, read_streamers, notifier, interval_sec=CHECK_INTERVAL_SEC):
        self.read_sources = read_sources
        self.read_streamers = read_streamers
        self.notifier = notifier
        self.interval_sec = interval_sec
        self._stop_event = threading.Event()
        self._thread = None
        self._lock = threading.Lock()
        self._results = {}

    def check_now(self):
        logins = twitch_logins(self.read_streamers())
        previous = self.results()
        current = {}
        for base in watcher_bases(self.read_sources()):
            res = check_watcher(base, logins)
            old = previous.get(base, {})
            since, alerted = old.get("since"), old.get("alerted", False)
            if res["state"] == "ok":
                if alerted:
                    logger.info("[Watcher] Twitch watcher working again.")
                    self.notifier.notifier_guetteur("working again", "All Twitch channels are followed.")
                since, alerted = None, False
            else:
                since = time.monotonic() if since is None else since
                if not alerted and time.monotonic() - since >= ALERT_AFTER_SEC:
                    logger.warning(f"[Watcher] Twitch watcher problem: {res['detail']}")
                    self.notifier.notifier_guetteur("problem", res["detail"])
                    alerted = True
            current[base] = {**res, "since": since, "alerted": alerted}
        with self._lock:
            self._results = current
        return current

    def results(self):
        with self._lock:
            return dict(self._results)

    def start(self):
        if self._thread is not None and self._thread.is_alive():
            return
        self._stop_event.clear()

        def _loop():
            while True:
                try:
                    self.check_now()
                except Exception as e:
                    logger.warning(f"[Watcher] Check failed: {type(e).__name__}: {e}")
                if self._stop_event.wait(timeout=self.interval_sec):
                    return

        self._thread = threading.Thread(target=_loop, name="TwitchWatcher", daemon=True)
        self._thread.start()

    def stop(self):
        self._stop_event.set()
