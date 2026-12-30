"""Accès à la Web UI : autres sites, essais de jeton, corps non lus, secrets jamais exportés (valeurs factices)."""
import http.client
import json
import os
import re
import sys

import pytest

ROOT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT_DIR not in sys.path:
    sys.path.insert(0, ROOT_DIR)

import web_ui
from tests.test_securite_webhooks_webui import env_isole  # noqa: F401 (fixture)

JETON = "FAUX_JETON_WEB_é"
AUTH = {"X-Auth-Token": JETON.encode("utf-8")}


@pytest.fixture
def avec_jeton(env_isole):  # noqa: F811
    return env_isole(secrets=json.dumps({"web_ui_token": JETON}).encode())[0]


@pytest.fixture
def sans_jeton(env_isole):  # noqa: F811
    return env_isole(host="127.0.0.1", secrets=b"{}")[0]


def req(srv, methode, chemin, corps=None, conn=None, **entetes):
    c = conn or http.client.HTTPConnection("127.0.0.1", srv.port_reel, timeout=10)
    h = {k.replace("_", "-"): v for k, v in entetes.items()}
    c.request(methode, chemin, body=json.dumps(corps) if isinstance(corps, (dict, list)) else corps, headers=h)
    r = c.getresponse()
    donnees = r.read()
    if conn is None:
        c.close()
    return r.status, dict(r.getheaders()), donnees


def test_en_tetes_de_securite_partout(avec_jeton):
    for chemin, entetes in (("/", AUTH), ("/api/status", {}), ("/sw.js", {}), ("/inconnu", AUTH)):
        _, h, _ = req(avec_jeton, "GET", chemin, **entetes)
        assert "frame-ancestors 'none'" in h["Content-Security-Policy"]
        assert h["X-Content-Type-Options"] == "nosniff" and h["Referrer-Policy"] == "no-referrer"
        assert "Python" not in h["Server"]


@pytest.mark.parametrize("methode", ["POST", "PUT", "DELETE"])
def test_requete_depuis_un_autre_site_refusee(avec_jeton, sans_jeton, methode):
    # Le navigateur joint les identifiants Basic tout seul : le jeton valide ne suffit pas
    for srv, auth in ((avec_jeton, AUTH), (sans_jeton, {})):
        for entetes in (
            {"Origin": "https://site-malveillant.example"},
            {"Origin": "null"},
            {"Origin": f"http://127.0.0.1:{srv.port_reel + 1}"},
            {"Sec-Fetch-Site": "cross-site"},
        ):
            assert req(srv, methode, "/api/streamers/x", {}, **auth, **entetes)[0] == 403
        meme_site = {"Origin": f"http://127.0.0.1:{srv.port_reel}", "Sec-Fetch-Site": "same-origin"}
        assert req(srv, methode, "/api/streamers/x", {}, **auth, **meme_site)[0] in (400, 404)


def test_dns_rebinding_refuse_sans_jeton(sans_jeton, avec_jeton):
    port = sans_jeton.port_reel
    assert req(sans_jeton, "GET", "/api/status", Host=f"site-malveillant.example:{port}")[0] == 403
    for hote in (f"localhost:{port}", f"[::1]:{port}", "127.0.0.1"):
        assert req(sans_jeton, "GET", "/api/status", Host=hote)[0] == 200
    # Avec un jeton, l'accès par le nom ou l'IP du réseau reste possible
    assert req(avec_jeton, "GET", "/api/status", Host="mon-pc:8080", **AUTH)[0] == 200


def test_jetons_errones_bloques_puis_retablis(avec_jeton, monkeypatch, caplog):
    _, h, _ = req(avec_jeton, "GET", "/", **AUTH)
    cookie = h["Set-Cookie"].split(";")[0]
    assert "HttpOnly" in h["Set-Cookie"]
    for _ in range(20):  # sans jeton du tout : jamais compté comme un essai
        assert req(avec_jeton, "GET", "/")[0] == 401
    for _ in range(web_ui.AUTH_ECHECS_MAX):
        assert req(avec_jeton, "GET", "/", X_Auth_Token="faux_essai")[0] == 401
    st, h, _ = req(avec_jeton, "GET", "/", **AUTH)
    assert st == 429 and h["Retry-After"]
    assert req(avec_jeton, "GET", "/api/status", Cookie=cookie)[0] == 200  # session ouverte conservée
    assert "wrong access tokens" in caplog.text and "faux_essai" not in caplog.text
    monkeypatch.setattr(web_ui, "AUTH_ECHECS_FENETRE_SEC", 0)
    assert req(avec_jeton, "GET", "/", **AUTH)[0] == 200


@pytest.mark.parametrize("entetes", [
    {"Authorization": b"Basic \xff\xfe"}, {"Authorization": "Basic %%%"}, {"X-Auth-Token": b"\xe9"},
])
def test_identifiants_mal_formes(avec_jeton, entetes):
    assert req(avec_jeton, "GET", "/api/status", **entetes)[0] == 401


def test_jeton_retire_de_l_adresse(env_isole):  # noqa: F811
    srv = env_isole(secrets=b'{"web_ui_token": "FAUX_JETON_WEB"}')[0]
    st, h, _ = req(srv, "GET", "/?token=FAUX_JETON_WEB")
    assert st == 303 and h["Location"] == "/"
    assert req(srv, "GET", "/", Cookie=h["Set-Cookie"].split(";")[0])[0] == 200


def test_corps_refuse_jamais_lu_comme_requete(avec_jeton):
    cachee = b"GET /api/status HTTP/1.1\r\nHost: x\r\n\r\n"
    for entetes in ({}, {"Origin": "https://site-malveillant.example"}):
        c = http.client.HTTPConnection("127.0.0.1", avec_jeton.port_reel, timeout=10)
        c.connect()
        lignes = "".join(f"{k}: {v}\r\n" for k, v in entetes.items())
        c.sock.sendall(
            f"POST /api/config HTTP/1.1\r\nHost: x\r\n{lignes}Content-Length: {len(cachee)}\r\n\r\n".encode() + cachee
        )
        recu = b""
        while morceau := c.sock.recv(65536):
            recu += morceau
        assert recu.count(b"HTTP/1.1 ") == 1
        c.close()


def test_corps_json_non_objet(avec_jeton):
    assert req(avec_jeton, "POST", "/api/actions/backup", [1], **AUTH)[0] == 400
    assert req(avec_jeton, "PUT", "/api/config", [1], **AUTH)[0] == 400


def test_secrets_jamais_exportes_ni_restaures(avec_jeton):
    for route in ("backup", "backup/import", "backup/import-local"):
        st, _, corps = req(avec_jeton, "POST", f"/api/actions/{route}", {"include_secrets": True}, **AUTH)
        assert st == 400 and b"sauvegarde_secrets.py" in corps


def test_chemins_ecrits_ou_lus_limites(avec_jeton, tmp_path):
    hors_base = tmp_path.parent / f"{tmp_path.name}_dehors.mp4"
    hors_base.write_bytes(b"x")
    for chemin in (str(hors_base), r"\\serveur\partage\x.mp4"):
        st, _, corps = req(avec_jeton, "POST", "/api/ocr/preview-local", {"chemin_video": chemin}, **AUTH)
        assert st == 400 and b"outside" in corps
    for valeurs in ({"yt_dlp_cookies_file": "demarrage.bat"}, {"web_ui_port": 0}, {"web_ui_port": 70000}):
        assert req(avec_jeton, "PUT", "/api/config", valeurs, **AUTH)[0] == 400
    # Réglage déjà présent dans config.json, sans passer par l'interface
    (tmp_path / "config.json").write_text('{"yt_dlp_cookies_file": "demarrage.bat"}', encoding="utf-8")
    cookie = "\t".join([".youtube.com", "TRUE", "/", "TRUE", "0", "a", "b"])
    assert req(avec_jeton, "POST", "/api/actions/cookies/import", {"content_text": cookie}, **AUTH)[0] == 400
    assert not (tmp_path / "demarrage.bat").exists()


def test_page_sans_valeur_brute_dans_les_scripts():
    with open(os.path.join(ROOT_DIR, "web_assets", "index.html"), encoding="utf-8") as f:
        page = f.read()
    assert not re.findall(r"on(?:click|keydown|change)=\"[^\"]*'\$\{esc\(", page)
    assert not re.findall(r'href="\$\{esc\(', page)
    assert "bkp-include-secrets" not in page
