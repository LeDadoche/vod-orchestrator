"""Tests Lot 6 : SSE mobile via cookie de session, Discord 15 événements personnalisables, filtrage release notes, UX HTML."""

import base64
import http.client
import json
import os
import urllib.error
import urllib.request

import pytest

import discord_notifier
import tool_updater
import web_ui


def _creer_serveur_test(tmp_path, auth_token=""):
    cfg_dir = tmp_path / "cfg"
    cfg_dir.mkdir(parents=True, exist_ok=True)
    data_dir = tmp_path / "data"
    data_dir.mkdir(parents=True, exist_ok=True)

    with open(cfg_dir / "config.json", "w", encoding="utf-8") as f:
        json.dump({"base_dir": str(data_dir), "discord_notifications_activer": True}, f)
    with open(cfg_dir / "streamers.json", "w", encoding="utf-8") as f:
        json.dump({"streamers": []}, f)
    with open(cfg_dir / "secrets.json", "w", encoding="utf-8") as f:
        json.dump(
            {
                "discord_webhook_uploads": "https://discord.com/api/webhooks/111111111111111111/aaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                "discord_webhook_alertes": "https://discord.com/api/webhooks/222222222222222222/bbbbbbbbbbbbbbbbbbbbbbbbbbbb",
            },
            f,
        )

    old_env = {k: os.environ.get(k) for k in ("ORCH_CONFIG_DIR", "ORCH_STATE_DIR", "ORCH_SECRETS_DIR", "ORCH_LOG_DIR", "ORCH_DATA_DIR", "ORCH_WEB_TOKEN")}
    os.environ["ORCH_CONFIG_DIR"] = str(cfg_dir)
    os.environ["ORCH_STATE_DIR"] = str(cfg_dir)
    os.environ["ORCH_SECRETS_DIR"] = str(cfg_dir)
    os.environ["ORCH_LOG_DIR"] = str(tmp_path / "logs")
    os.environ["ORCH_DATA_DIR"] = str(data_dir)
    os.environ.pop("ORCH_WEB_TOKEN", None)

    srv = web_ui.ServeurWebUI(host="127.0.0.1", port=0, orchestrateur_mod=None, auth_token=auth_token)
    srv.demarrer()
    port = srv.httpd.server_address[1]
    return srv, port, cfg_dir, old_env


def _arreter_serveur_test(srv, old_env):
    srv.arreter()
    for k, v in old_env.items():
        if v is None:
            os.environ.pop(k, None)
        else:
            os.environ[k] = v


def test_sse_cookie_session_mobile_auth(tmp_path):
    """Vérifie que l'auth pose un cookie HttpOnly orch_session accepté ensuite par /api/logs/stream sans header Authorization."""
    token = "MonTokenMobile!42"
    srv, port, _cfg_dir, old_env = _creer_serveur_test(tmp_path, auth_token=token)
    try:
        # 1. Sans auth -> 401
        conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
        conn.request("GET", "/api/logs/stream")
        resp = conn.getresponse()
        resp.read()
        assert resp.status == 401
        conn.close()

        # 2. Auth Basic sur /api/logs -> 200 + Set-Cookie: orch_session=...
        b64 = base64.b64encode(f"admin:{token}".encode("utf-8")).decode("ascii")
        conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
        conn.request("GET", "/api/logs?limit=5", headers={"Authorization": f"Basic {b64}"})
        resp = conn.getresponse()
        resp.read()
        assert resp.status == 200
        set_cookie = resp.getheader("Set-Cookie") or ""
        assert "orch_session=" in set_cookie
        assert "HttpOnly" in set_cookie
        assert "SameSite=Lax" in set_cookie
        cookie_val = set_cookie.split(";", 1)[0].strip()
        conn.close()

        # 3. Requête SSE avec UNIQUEMENT Cookie (comme Safari/Chrome mobile) -> 200 + : connected
        conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
        conn.request("GET", "/api/logs/stream?since_id=0", headers={"Cookie": cookie_val})
        resp = conn.getresponse()
        assert resp.status == 200
        assert "text/event-stream" in (resp.getheader("Content-Type") or "")
        assert resp.getheader("X-Accel-Buffering") == "no"
        premiere_ligne = resp.fp.readline().decode("utf-8", errors="replace")
        assert premiere_ligne.startswith(": connected")
        conn.close()
    finally:
        _arreter_serveur_test(srv, old_env)


def test_discord_custom_config_and_15_events_api(tmp_path, monkeypatch):
    """Teste GET/PUT /api/discord/config et POST /api/discord/test-event (sauvegardé + aperçu live override)."""
    appels = []

    class _FakeResp:
        status_code = 204

    def _fake_post(url, json=None, timeout=8):
        appels.append({"url": url, "payload": json})
        return _FakeResp()

    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    monkeypatch.setattr(discord_notifier.requests, "post", _fake_post)

    srv, port, cfg_dir, old_env = _creer_serveur_test(tmp_path, auth_token="")
    try:
        base = f"http://127.0.0.1:{port}"

        # 1. Schéma complet des 15 événements
        with urllib.request.urlopen(f"{base}/api/discord/config", timeout=5) as r:
            schema = json.loads(r.read().decode("utf-8"))
        ids = {e["id"] for e in schema["evenements"]}
        assert len(ids) == 16
        for attendu in (
            "live_demarre",
            "live_termine",
            "vod_en_queue",
            "ocr_termine",
            "upload_demarre",
            "upload_reussi",
            "upload_echec_retry",
            "upload_echec_definitif",
            "quota_bloque",
            "quota_repris",
            "disque_bas",
            "auth_expire",
            "nouvelles_maps",
            "guetteur",
            "backup_cree",
            "demarrage_arret",
        ):
            assert attendu in ids

        # 2. Personnalisation via PUT /api/discord/config
        maj_payload = {
            "actif": True,
            "username": "MonBotVOD",
            "mention_alertes": "<@123456789>",
            "evenements": {
                "live_termine": {
                    "actif": True,
                    "canal": "alertes",
                    "mention": True,
                    "titre": "FIN LIVE {streamer} ({duree})",
                    "corps": "Archive locale : {taille} · attente {attente_h}h",
                }
            },
        }
        req = urllib.request.Request(
            f"{base}/api/discord/config",
            data=json.dumps(maj_payload).encode("utf-8"),
            headers={"Content-Type": "application/json"},
            method="PUT",
        )
        with urllib.request.urlopen(req, timeout=5) as r:
            res_put = json.loads(r.read().decode("utf-8"))
        assert res_put["ok"] is True
        assert res_put["username"] == "MonBotVOD"

        # Persistance vérifiée dans config.json
        with open(cfg_dir / "config.json", "r", encoding="utf-8") as f:
            cfg_sauvee = json.load(f)
        assert cfg_sauvee["discord_username"] == "MonBotVOD"
        assert cfg_sauvee["discord_mention_alertes"] == "<@123456789>"
        assert cfg_sauvee["discord_events"]["live_termine"]["canal"] == "alertes"

        # 3. Test de l'événement sauvegardé
        req_test = urllib.request.Request(
            f"{base}/api/discord/test-event",
            data=json.dumps({"event_id": "live_termine"}).encode("utf-8"),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with urllib.request.urlopen(req_test, timeout=5) as r:
            res_test = json.loads(r.read().decode("utf-8"))
        assert res_test["ok"] is True
        assert len(appels) == 1
        assert "222222222222222222" in appels[0]["url"]  # canal alertes
        assert appels[0]["payload"]["username"] == "MonBotVOD"
        assert appels[0]["payload"]["content"] == "<@123456789>"
        emb = appels[0]["payload"]["embeds"][0]
        assert emb["title"] == "[TEST] FIN LIVE MN3 (2h15m)"
        assert emb["color"] == discord_notifier.COULEUR_TEST == 0x9B59B6
        assert "8.42 GB" in emb["description"]

        # 4. Aperçu live override sans toucher la config sauvegardée
        req_ov = urllib.request.Request(
            f"{base}/api/discord/test-event",
            data=json.dumps(
                {
                    "event_id": "live_demarre",
                    "override": {
                        "canal": "uploads",
                        "mention": False,
                        "titre": "LIVE PERSO {streamer}",
                        "corps": "Outil {outil}",
                        "username": "ApercuLive",
                    },
                }
            ).encode("utf-8"),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with urllib.request.urlopen(req_ov, timeout=5) as r:
            res_ov = json.loads(r.read().decode("utf-8"))
        assert res_ov["ok"] is True
        assert len(appels) == 2
        assert "111111111111111111" in appels[1]["url"]  # canal uploads
        assert appels[1]["payload"]["username"] == "ApercuLive"
        assert "content" not in appels[1]["payload"]
        assert appels[1]["payload"]["embeds"][0]["title"] == "[TEST] LIVE PERSO MN3"
        assert appels[1]["payload"]["embeds"][0]["color"] == 0x9B59B6
    finally:
        _arreter_serveur_test(srv, old_env)


def test_poster_embed_is_test_prefixe_sans_doublon_et_couleur(monkeypatch, tmp_path):
    appels = []

    class _R:
        status_code = 204

    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    monkeypatch.setattr(discord_notifier.requests, "post", lambda url, json=None, timeout=8: appels.append(json) or _R())
    monkeypatch.setenv("ORCH_DISCORD_WEBHOOK_URL", "https://discord.com/api/webhooks/111111111111111111/" + "a" * 40)
    n = discord_notifier.DiscordNotifier(str(tmp_path / "none.json"))
    n._poster_embed("alertes", "Hello", couleur=discord_notifier.COULEUR_OK, is_test=True)
    n._poster_embed("alertes", "[TEST] Hello", couleur=discord_notifier.COULEUR_OK, is_test=True)
    n._poster_embed("alertes", "Hello", couleur=discord_notifier.COULEUR_OK)
    assert appels[0]["embeds"][0]["title"] == "[TEST] Hello"
    assert appels[1]["embeds"][0]["title"] == "[TEST] Hello"
    assert appels[0]["embeds"][0]["color"] == appels[1]["embeds"][0]["color"] == 0x9B59B6
    assert appels[2]["embeds"][0]["title"] == "Hello"
    assert appels[2]["embeds"][0]["color"] == discord_notifier.COULEUR_OK


def test_tool_updater_filtre_bruit_markdown_et_tests():
    """Vérifie que les en-têtes Markdown ('youtube**') et commits de tests internes ne déclenchent plus de faux positifs."""
    notes_yt = "## **youtube**\n* **youtube**\n- [vimeo] Fix minor extractor issue"
    ar_yt = tool_updater.analyser_notes_version("yt-dlp", notes_yt)
    assert ar_yt["pertinents"] == []
    assert ar_yt["alertes"] == []
    assert ar_yt["niveau_risque"] == "faible"

    notes_sl = (
        "- tests.stream.hls: fix race in queue deadline tests\n"
        "- tests.stream.hls: rewrite reload time tests\n"
        "- Tests: fixed race-conditions in HLS tests ([#7174](https://github.com/streamlink/streamlink/pull/7174))\n"
        "- Fixed: `--retry-streams` and `--retry-max` in continuous HTTP output mode ([#7165](https://github.com/streamlink/streamlink/pull/7165))\n"
    )
    ar_sl = tool_updater.analyser_notes_version("streamlink", notes_sl)
    assert len(ar_sl["pertinents"]) == 1
    assert "--retry-streams" in ar_sl["pertinents"][0]
    assert "https://github.com" not in ar_sl["pertinents"][0]
    assert ar_sl["niveau_risque"] == "attention"

    notes_brk = "- BREAKING: Removed `--live-from-start` CLI option for YouTube"
    ar_brk = tool_updater.analyser_notes_version("yt-dlp", notes_brk)
    assert ar_brk["niveau_risque"] == "eleve"
    assert len(ar_brk["alertes"]) == 1


def test_webui_html_lot6_ux_tooltips_charts_mobile_discord(tmp_path):
    """Vérifie la présence des composants UX Lot 6 dans le HTML servi par la Web UI."""
    srv, port, _cfg_dir, old_env = _creer_serveur_test(tmp_path, auth_token="")
    try:
        with urllib.request.urlopen(f"http://127.0.0.1:{port}/", timeout=5) as r:
            html = r.read().decode("utf-8")
        for marqueur in (
            'id="floating-tip"',
            'id="chart-tooltip"',
            'class="tip"',
            "CFG_TIPS",
            "gf-crosshair",
            "majCurseurGraph",
            "table-wrap",
            "@media (max-width: 768px)",
            "withCredentials: true",
            "demarrerPollingLogs",
            "chargerLogsInitiaux",
            "chargerDiscordConfig",
            "testerEvenementDiscord",
            "insererVarDiscord",
            "const badgeRisque = tool.maj_disponible",
            "VOD Manager",
            'rel="manifest"',
            'href="/icon.svg"',
            "activerOnglet",
            "orch_active_tab",
            "serviceWorker.register('/sw.js')",
        ):
            assert marqueur in html, f"Marqueur Lot 6 absent du HTML : {marqueur}"
    finally:
        _arreter_serveur_test(srv, old_env)


def test_pwa_manifest_sw_et_icones_accessibles_malgre_auth(tmp_path):
    """Vérifie que manifest, SW et icônes SVG/PNG sont servis proprement (même avec auth_token actif) sans exposer /api/*."""
    srv, port, _cfg_dir, old_env = _creer_serveur_test(tmp_path, auth_token="SecretPWA!99")
    try:
        base = f"http://127.0.0.1:{port}"

        # Les routes privées restent strictement protégées (401)
        with pytest.raises(urllib.error.HTTPError) as exc:
            urllib.request.urlopen(f"{base}/api/status", timeout=5)
        assert exc.value.code == 401

        # Manifest PWA valide
        with urllib.request.urlopen(f"{base}/manifest.webmanifest", timeout=5) as r:
            assert "manifest+json" in (r.headers.get("Content-Type") or "")
            mf = json.loads(r.read().decode("utf-8"))
        assert mf["display"] == "standalone"
        assert any(ic["sizes"] == "192x192" for ic in mf["icons"])
        assert any(ic["sizes"] == "512x512" for ic in mf["icons"])

        # Service worker valide
        with urllib.request.urlopen(f"{base}/sw.js", timeout=5) as r:
            assert "javascript" in (r.headers.get("Content-Type") or "")
            sw = r.read().decode("utf-8")
        assert "addEventListener('fetch'" in sw

        # Icône SVG + icônes PNG générées en mémoire (signature PNG \x89PNG)
        with urllib.request.urlopen(f"{base}/icon.svg", timeout=5) as r:
            assert "image/svg+xml" in (r.headers.get("Content-Type") or "")
            assert "<svg" in r.read().decode("utf-8")

        for route in ("/favicon.ico", "/icon-192.png", "/icon-512.png", "/apple-touch-icon.png"):
            with urllib.request.urlopen(f"{base}{route}", timeout=5) as r:
                assert r.headers.get("Content-Type") == "image/png"
                data = r.read()
                assert data.startswith(b"\x89PNG\r\n\x1a\n")
                assert len(data) > 200
    finally:
        _arreter_serveur_test(srv, old_env)
