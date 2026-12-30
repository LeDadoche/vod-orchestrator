"""Webhooks masqués dans le journal et Web UI fermée au réseau sans jeton (valeurs factices uniquement)."""
import json
import logging
import os
import sys

import pytest
import requests

ROOT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT_DIR not in sys.path:
    sys.path.insert(0, ROOT_DIR)

import nettoyer_journal
import web_ui
from discord_notifier import DiscordNotifier, masquer_webhooks
from tests.test_lot3_webui import _http_req
from vod_common import LectureJsonErreur, lire_web_ui_token_depuis_secrets

FAUX_ID = "123456789012345678"
FAUX_JETON = "FAUX_jeton-de_test_0123456789abcdef"
FAUX_WEBHOOK = f"https://discord.com/api/webhooks/{FAUX_ID}/{FAUX_JETON}"


@pytest.fixture
def env_isole(tmp_path, monkeypatch):
    for var in ("CONFIG", "STATE", "SECRETS", "LOG", "DATA"):
        monkeypatch.setenv(f"ORCH_{var}_DIR", str(tmp_path))
    monkeypatch.delenv("ORCH_WEB_TOKEN", raising=False)
    serveurs = []

    def demarrer(host="0.0.0.0", secrets=None, **kw):
        if secrets is not None:
            (tmp_path / "secrets.json").write_bytes(secrets)
        srv = web_ui.ServeurWebUI(host=host, port=0, orchestrateur_mod=None, **kw).demarrer()
        serveurs.append(srv)
        return srv, f"http://127.0.0.1:{srv.port_reel}"

    yield demarrer
    for s in serveurs:
        s.arreter()


# --- Webhooks Discord ---

def _notifier(tmp_path, monkeypatch, encoding="utf-8"):
    for suffixe in ("URL", "UPLOADS", "ALERTES", "ALERTS"):
        monkeypatch.delenv(f"ORCH_DISCORD_WEBHOOK_{suffixe}", raising=False)
    monkeypatch.setenv("ORCH_DISCORD_ALLOW_PYTEST", "1")
    sec = tmp_path / "secrets.json"
    sec.write_text(json.dumps({"discord_webhook_url": FAUX_WEBHOOK}), encoding=encoding)
    return DiscordNotifier(str(sec), timeout=1)


def test_vraie_erreur_reseau_ne_divulgue_pas_le_webhook(tmp_path, monkeypatch, caplog):
    # Vraie exception requests/urllib3 : le proxy pointe vers un port local fermé, rien ne sort de la machine
    for var in ("HTTPS_PROXY", "https_proxy", "ALL_PROXY", "all_proxy"):
        monkeypatch.setenv(var, "http://127.0.0.1:9")
    for var in ("NO_PROXY", "no_proxy"):
        monkeypatch.delenv(var, raising=False)
    with pytest.raises(requests.RequestException) as brute:
        requests.post(FAUX_WEBHOOK, json={}, timeout=1)
    assert FAUX_JETON in str(brute.value)  # l'exception brute contient bien le secret

    dn = _notifier(tmp_path, monkeypatch)
    with caplog.at_level(logging.DEBUG, logger="OrchestrateurVOD"):
        ok, detail = dn.envoyer_test("alertes")
    assert ok is False
    assert "network error" in caplog.text and "/api/webhooks/***" in caplog.text
    for sortie in (caplog.text, detail):
        assert FAUX_JETON not in sortie and FAUX_ID not in sortie


@pytest.mark.parametrize("texte", [
    FAUX_WEBHOOK,
    f"Max retries exceeded with url: /api/webhooks/{FAUX_ID}/{FAUX_JETON} (Caused by X)",
    f"url='https://canary.discordapp.com/api/v10/webhooks/{FAUX_ID}/{FAUX_JETON}?wait=true'",
])
def test_masquer_webhooks(texte):
    masque = masquer_webhooks(texte)
    assert FAUX_JETON not in masque and FAUX_ID not in masque and "webhooks/***" in masque


def test_secrets_avec_bom_windows_acceptes(tmp_path, monkeypatch):
    dn = _notifier(tmp_path, monkeypatch, encoding="utf-8-sig")
    assert dn.statut_configuration()["configure"] is True


# --- Web UI ---

@pytest.mark.parametrize("host", ["0.0.0.0", ""])
@pytest.mark.parametrize("secrets", [None, b"{}", b'{"web_ui_token": "  "}'])
def test_sans_jeton_ecoute_locale_seulement(env_isole, caplog, host, secrets):
    srv, url = env_isole(host=host, secrets=secrets)
    assert srv.httpd.server_address[0] == "127.0.0.1"
    assert "Network access refused" in caplog.text
    assert _http_req(url, "/api/status")[0] == 200


@pytest.mark.parametrize("secrets", [b'{"web_ui_token": "FAUX_JETON_WEB",', b"[]", b"", b"\xff\xfe\x00"])
@pytest.mark.parametrize("host", ["0.0.0.0", "127.0.0.1"])
def test_secrets_illisible_verrouille_tout(env_isole, caplog, host, secrets):
    srv, url = env_isole(host=host, secrets=secrets)
    assert srv.httpd.server_address[0] == "127.0.0.1"
    assert _http_req(url, "/")[0] == 503
    assert _http_req(url, "/api/status")[0] == 503
    for methode in ("POST", "PUT", "DELETE"):
        assert _http_req(url, "/api/config", method=methode, payload={"x": 1})[0] == 503
    assert "FAUX_JETON_WEB" not in caplog.text


@pytest.mark.parametrize("bom", [b"", b"\xef\xbb\xbf"])
def test_avec_jeton_ecoute_reseau_protegee(env_isole, bom):
    srv, url = env_isole(secrets=bom + b'{"web_ui_token": "FAUX_JETON_WEB"}')
    assert srv.httpd.server_address[0] == "0.0.0.0"
    assert _http_req(url, "/api/status")[0] == 401
    assert _http_req(url, "/api/status", headers={"X-Auth-Token": "FAUX_JETON_WEB"})[0] == 200


def test_variable_environnement_prime_sur_secrets_illisible(env_isole, monkeypatch):
    monkeypatch.setenv("ORCH_WEB_TOKEN", "FAUX_JETON_ENV")
    srv, url = env_isole(secrets=b"{casse")
    assert srv.httpd.server_address[0] == "0.0.0.0"
    assert _http_req(url, "/api/status")[0] == 401
    assert _http_req(url, "/api/status", headers={"X-Auth-Token": "FAUX_JETON_ENV"})[0] == 200


def test_lecture_jeton_distingue_absent_et_illisible(tmp_path):
    p = tmp_path / "secrets.json"
    assert lire_web_ui_token_depuis_secrets(str(p)) == ""
    p.write_text("{casse", encoding="utf-8")
    with pytest.raises(LectureJsonErreur):
        lire_web_ui_token_depuis_secrets(str(p))


@pytest.mark.parametrize("host,attendu", [
    ("127.0.0.1", True), ("localhost", True), ("::1", True), ("127.0.0.2", True),
    ("", False), ("0.0.0.0", False), ("::", False), ("192.168.1.10", False), ("mon-pc", False),
])
def test_est_hote_loopback(host, attendu):
    assert web_ui.est_hote_loopback(host) is attendu


# --- Nettoyage de l'ancien journal ---

def test_nettoyer_journal(tmp_path, capsys):
    ligne = f"2026-12-23 [WARNING] url: /api/webhooks/{FAUX_ID}/{FAUX_JETON} (Caused by é)\r\n".encode()
    autre = "ligne normale é\r\n".encode()
    for nom in ("orchestrateur.log", "orchestrateur.log.1"):
        (tmp_path / nom).write_bytes(autre + ligne + autre)
    assert nettoyer_journal.main([str(tmp_path)]) == 0
    attendu = autre + "2026-12-23 [WARNING] url: /api/webhooks/*** (Caused by é)\r\n".encode() + autre
    for nom in ("orchestrateur.log", "orchestrateur.log.1"):
        assert (tmp_path / nom).read_bytes() == attendu
    assert nettoyer_journal.main([str(tmp_path)]) == 0
    sortie = capsys.readouterr().out
    assert "1 URL" in sortie and "0 URL" in sortie and FAUX_JETON not in sortie
    assert sorted(f.name for f in tmp_path.iterdir()) == ["orchestrateur.log", "orchestrateur.log.1"]
