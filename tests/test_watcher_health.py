"""Twitch watcher supervision: checks, alerts, and the token-free channel list restricted to the router."""
import json
import os
import sys
import time
from email.utils import formatdate

import pytest

ROOT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT_DIR not in sys.path:
    sys.path.insert(0, ROOT_DIR)

import watcher_health
from tests.test_securite_acces_webui import req
from tests.test_securite_webhooks_webui import env_isole  # noqa: F401 (fixture)

SOURCE = {"nom": "W", "url": "http://127.0.0.1/guetteur/{login}.json", "type": "auto_json", "actif": True}
BASE = "http://127.0.0.1/guetteur"


class Resp:
    def __init__(self, status=200, data=None, now=None):
        self.status_code, self._data = status, data
        self.headers = {"Date": formatdate(now or time.time(), usegmt=True)}

    def json(self):
        if self._data is None:
            raise ValueError("not JSON")
        return self._data


def status(now, success=60, app_list=60, channels=("a", "b")):
    return Resp(data={"dernier_succes": now - success, "liste_appli": now - app_list, "chaines": list(channels)}, now=now)


@pytest.mark.parametrize("resp, expected", [
    (status(5_000_000), "ok"),  # router clock far from ours
    (status(time.time(), success=3600), "twitch_silent"),
    (status(time.time(), channels=("a",)), "missing_channels"),
    (Resp(404), "outdated"),
    (Resp(200), "unreachable"),
    (Resp(data=["x"]), "unreachable"),
])
def test_states(monkeypatch, resp, expected):
    monkeypatch.setattr(watcher_health.requests, "get", lambda *a, **k: resp)
    assert watcher_health.check_watcher(BASE, ["a", "b"])["state"] == expected


def test_sources_and_logins():
    assert watcher_health.watcher_bases([SOURCE, SOURCE, {"url": "https://api.vodvod.top/channels/@{login}"}]) == [BASE]
    assert watcher_health.watcher_bases([{**SOURCE, "actif": False}]) == [] == watcher_health.watcher_bases(None)
    assert watcher_health.twitch_logins([
        {"plateforme": "twitch", "id_ou_url": "MN3_"}, {"plateforme": "chzzk", "id_ou_url": "z"},
        {"plateforme": "twitch", "id_ou_url": "$(reboot)"}, {"plateforme": "twitch", "id_ou_url": "mn3_"},
    ]) == ["mn3_"]


def test_one_alert_then_recovery(monkeypatch):
    sent, clock, answer = [], [1000.0], [watcher_health.requests.ConnectionError()]

    class Notifier:
        def notifier_guetteur(self, state, detail):
            sent.append(state)

    def get(*a, **k):
        if isinstance(answer[0], Exception):
            raise answer[0]
        return answer[0]

    monkeypatch.setattr(watcher_health.requests, "get", get)
    monkeypatch.setattr(watcher_health.time, "monotonic", lambda: clock[0])
    m = watcher_health.WatcherMonitor(lambda: [SOURCE], lambda: [{"plateforme": "twitch", "id_ou_url": "a"}], Notifier())
    for _ in range(12):
        m.check_now()
        assert bool(sent) == (clock[0] - 1000 >= watcher_health.ALERT_AFTER_SEC)
        clock[0] += 300
    assert sent == ["problem"]
    answer[0] = status(time.time())
    m.check_now(), m.check_now()
    assert sent == ["problem", "working again"] and m.results()[BASE]["state"] == "ok"


def test_channel_list_only_for_the_router(env_isole):  # noqa: F811
    srv = env_isole(secrets=json.dumps({"web_ui_token": "FAKE"}).encode())[0]
    ctx = srv.ctx
    ctx.ecrire_streamers([{"nom": "K", "plateforme": "twitch", "id_ou_url": "ow_kermit", "description_defaut": "private"}])
    for url, code in ((SOURCE["url"], 200), ("http://192.0.2.1/guetteur/{login}.json", 401)):
        with open(ctx.fichier_config, "w", encoding="utf-8") as f:
            json.dump({"twitch_recovery_sources": [{**SOURCE, "url": url}]}, f)
        st, _, body = req(srv, "GET", "/api/watcher/channels")
        assert st == code
        if code == 200:
            assert json.loads(body) == {"chaines": ["ow_kermit"]}
            assert req(srv, "GET", "/api/streamers")[0] == 401
