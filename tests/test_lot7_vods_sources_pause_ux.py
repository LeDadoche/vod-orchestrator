"""Tests Lot 7 : pause upload immédiate + persistance, catalogue centralisé VODs, multi-sources Twitch, Dashboard/OCR UX."""

import json
import os
import time
import threading
import urllib.request
from datetime import datetime, timezone, timedelta

import pytest

import backup_critique
import orchestrateur
import twitch_recovery
import web_ui
from process_runner import ResultatCommande


def _creer_serveur_test(tmp_path):
    cfg_dir = tmp_path / "cfg"
    cfg_dir.mkdir(parents=True, exist_ok=True)
    data_dir = tmp_path / "data"
    data_dir.mkdir(parents=True, exist_ok=True)

    with open(cfg_dir / "config.json", "w", encoding="utf-8") as f:
        json.dump({"base_dir": str(data_dir)}, f)
    with open(cfg_dir / "streamers.json", "w", encoding="utf-8") as f:
        json.dump({"streamers": [{"nom": "MN3", "plateforme": "twitch", "id_ou_url": "mn3"}]}, f)
    with open(cfg_dir / "secrets.json", "w", encoding="utf-8") as f:
        json.dump({}, f)

    old_env = {k: os.environ.get(k) for k in ("ORCH_CONFIG_DIR", "ORCH_STATE_DIR", "ORCH_SECRETS_DIR", "ORCH_LOGS_DIR", "ORCH_DATA_DIR", "ORCH_WEB_TOKEN")}
    os.environ["ORCH_CONFIG_DIR"] = str(cfg_dir)
    os.environ["ORCH_STATE_DIR"] = str(cfg_dir)
    os.environ["ORCH_SECRETS_DIR"] = str(cfg_dir)
    os.environ["ORCH_LOGS_DIR"] = str(tmp_path / "logs")
    os.environ["ORCH_DATA_DIR"] = str(data_dir)
    os.environ.pop("ORCH_WEB_TOKEN", None)

    srv = web_ui.ServeurWebUI(host="127.0.0.1", port=0, orchestrateur_mod=None, auth_token="")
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


def test_pause_uploads_interrompt_upload_actif_et_persiste_etat(tmp_path, monkeypatch):
    """Mettre en pause les uploads interrompt immédiatement un youtubeuploader actif et persiste uploads_en_pause dans state.json."""
    state_file = tmp_path / "state.json"
    video_file = tmp_path / "20261222_1800_twitch_MN3.mp4"
    video_file.write_bytes(b"0" * 4096)

    monkeypatch.setattr(orchestrateur, "FICHIER_STATE", str(state_file))
    monkeypatch.setattr(orchestrateur, "FICHIER_VOD_CATALOG", str(tmp_path / "vod_catalog.json"))
    monkeypatch.setattr(orchestrateur, "uploads_en_pause", False)
    orchestrateur.pause_uploads_event.clear()
    orchestrateur.stop_event.clear()

    # Simule youtubeuploader bloquant jusqu'à ce que stop_event (= arret_upload_event) passe à True
    demarre = threading.Event()

    def _fake_stream(cmd, **kwargs):
        ev = kwargs.get("stop_event")
        demarre.set()
        for _ in range(50):
            if ev is not None and ev.is_set():
                return ResultatCommande(returncode=1, lignes=[], duree_sec=0.1, raison_arret="stop_event")
            time.sleep(0.02)
        return ResultatCommande(returncode=0, lignes=["Video ID: ABC12345678"], duree_sec=1.0, raison_arret=None)

    monkeypatch.setattr(orchestrateur, "executer_commande_streamee", _fake_stream)
    monkeypatch.setattr(orchestrateur, "generer_chapitres_pour_upload", lambda *a, **k: "")
    monkeypatch.setattr(orchestrateur.subprocess, "run", lambda *a, **k: None)

    res_holder = {}
    streamer_cfg = {"nom": "MN3", "plateforme": "twitch", "visibilite_youtube": "unlisted", "playlist_ids": []}

    def _run():
        res_holder["res"] = orchestrateur.lancer_upload_go(streamer_cfg, str(video_file), video_file.name)

    t = threading.Thread(target=_run)
    t.start()
    assert demarre.wait(timeout=3.0)

    # Active la pause pendant l'upload -> doit interrompre immédiatement avec raison "paused"
    assert orchestrateur.definir_pause_uploads(True) is True
    t.join(timeout=3.0)
    assert not t.is_alive()
    assert res_holder["res"] == (False, None, "paused")

    # Vérifie la persistance dans state.json
    with open(state_file, "r", encoding="utf-8") as f:
        st = json.load(f)
    assert st["uploads_en_pause"] is True

    # Nettoyage : relève la pause
    assert orchestrateur.definir_pause_uploads(False) is False
    assert not orchestrateur.pause_uploads_event.is_set()


def test_vod_catalog_provenance_upload_et_backup(tmp_path, monkeypatch):
    """Vérifie le cycle complet vod_catalog.json : entrée en file, marquage uploadé YouTube, enrichissement scan et backup critique."""
    cat_file = tmp_path / "vod_catalog.json"
    hist_file = tmp_path / "historique_vods.json"
    ign_file = tmp_path / "vods_ignorees.json"
    st_file = tmp_path / "streamers.json"

    with open(hist_file, "w", encoding="utf-8") as f:
        json.dump(["twitch_stream_555000111"], f)
    with open(ign_file, "w", encoding="utf-8") as f:
        json.dump({}, f)
    with open(st_file, "w", encoding="utf-8") as f:
        json.dump({"streamers": [{"nom": "MN3", "plateforme": "twitch", "id_ou_url": "mn3"}]}, f)

    monkeypatch.setattr(orchestrateur, "FICHIER_VOD_CATALOG", str(cat_file))
    monkeypatch.setattr(orchestrateur, "FICHIER_HISTORIQUE", str(hist_file))
    monkeypatch.setattr(orchestrateur, "FICHIER_VODS_IGNOREES", str(ign_file))
    monkeypatch.setattr(orchestrateur, "FICHIER_STREAMERS", str(st_file))
    monkeypatch.setattr(orchestrateur, "_cache_vod_catalog", {})
    monkeypatch.setattr(orchestrateur, "_cache_historique", [])
    monkeypatch.setattr(orchestrateur, "_cache_vods_ignorees", {})

    fn = "20261222_1400_twitch_MN3.mp4"
    orchestrateur.enregistrer_entree_vod_catalog(
        fn,
        cle_unique="MN3_twitch",
        streamer_nom="MN3",
        plateforme="twitch",
        vod_ids=["twitch_stream_555000111"],
        broadcast_id="555000111",
        titre_original="OW2 Ranked KR",
        url_originale="https://twitchtracker.com/mn3/streams/555000111",
        prefixe_date="20261222_1400",
        type_capture="vod_recuperee",
        source_dl="vodvod.top",
        statut_upload="en_file",
        taille_mo=4200.0,
    )
    orchestrateur.marquer_upload_vod_catalog(
        fn,
        cle_unique="MN3_twitch",
        streamer_nom="MN3",
        plateforme="twitch",
        video_id="dQw4w9WgXcQ",
        url_youtube="https://youtu.be/dQw4w9WgXcQ",
        titre_youtube="MN3 - 22 12 2026 - VOD from Twitch",
        chapitres_nb=7,
        visibilite="public",
        taille_mo=4200.0,
        statut_upload="uploade",
    )

    # Simule un scan VODs qui retrouve cette VOD archivée
    monkeypatch.setattr(
        orchestrateur,
        "lister_vods_rattrapage_twitch",
        lambda streamer, hist_set, limite=15, inclure_toutes=True: [
            {
                "id": "twitch_stream_555000111",
                "alt_ids": [],
                "broadcast_id": "555000111",
                "source": "twitch_hidden",
                "source_detail": "vodvod.top",
                "title": "OW2 Ranked KR",
                "url": "https://twitchtracker.com/mn3/streams/555000111",
                "duration": 7200.0,
                "timestamp": 1797948000.0,
                "prefixe_date": "20261222_1400",
            }
        ],
    )
    scan = orchestrateur.scanner_vods_streamers(cles_streamers=["MN3_twitch"], limite=10)
    assert len(scan["vods"]) == 1
    v = scan["vods"][0]
    assert v["statut"] == "archivee"
    assert v["statut_upload"] == "uploade"
    assert v["type_capture"] == "vod_recuperee"
    assert v["source_dl"] == "vodvod.top"
    assert v["video_id"] == "dQw4w9WgXcQ"
    assert v["url_youtube"] == "https://youtu.be/dQw4w9WgXcQ"
    assert v["chapitres_nb"] == 7

    # Vérifie que vod_catalog.json est bien inclus dans backup_critique
    ch = {
        "dir_config": str(tmp_path),
        "dir_state": str(tmp_path),
        "dir_secrets": str(tmp_path),
        "dir_backups": str(tmp_path / "backups_descriptions"),
        "fichier_config": str(tmp_path / "config.json"),
        "fichier_streamers": str(st_file),
        "fichier_maps": str(tmp_path / "ow2_maps.json"),
        "fichier_historique": str(hist_file),
        "fichier_vods_ignorees": str(ign_file),
        "fichier_vod_catalog": str(cat_file),
        "fichier_state": str(tmp_path / "state.json"),
        "fichier_quota": str(tmp_path / "quota_usage.json"),
        "fichier_secrets": str(tmp_path / "secrets.json"),
        "fichier_client_secrets": str(tmp_path / "client_secrets.json"),
        "fichier_yt_uploader_token": str(tmp_path / "request.token"),
        "fichier_yt_chapters_token": str(tmp_path / "yt_chapters_token.json"),
    }
    entrees_bkp = backup_critique.collecter_fichiers_critiques(chemins=ch, inclure_secrets=False)
    arcnames = [a for _, a in entrees_bkp]
    assert "state/vod_catalog.json" in arcnames


def test_twitch_sources_multiples_normalisation_parsing_et_api(tmp_path, monkeypatch):
    """Teste multi-sources Twitch (vodvod + HTML + JSON perso + rejet URLs non HTTP + dédup + API REST)."""
    # 1. Normalisation sécurisée (garde vodvod_top, retire les anciennes sources bloquées en 403, rejette file://)
    norm = twitch_recovery.normaliser_sources_twitch([
        {"id": "vodvod_top", "actif": True},
        {"id": "twitchtracker", "actif": False, "builtin": True},
        {"id": "streamscharts", "actif": False, "builtin": True},
        {"nom": "Mon API Perso", "url": "https://mon-api.exemple.com/streams/{login}", "type": "auto_json", "actif": True},
        {"nom": "Dangereux", "url": "file:///etc/passwd", "type": "auto_json", "actif": True},
    ])
    ids = [s["id"] for s in norm]
    assert "vodvod_top" in ids
    assert "twitchtracker" not in ids
    assert "streamscharts" not in ids
    assert any(s["nom"] == "Mon API Perso" and not s["builtin"] for s in norm)
    assert not any(s["nom"] == "Dangereux" for s in norm)

    # 2. Multi-sources avec déduplication + tolérance HTTP 403 Cloudflare
    t1 = (datetime.now(timezone.utc) - timedelta(hours=5)).strftime("%Y-%m-%dT%H:%M:%SZ")
    t2 = (datetime.now(timezone.utc) - timedelta(hours=12)).strftime("%Y-%m-%dT%H:%M:%SZ")
    t3 = (datetime.now(timezone.utc) - timedelta(hours=24)).strftime("%Y-%m-%dT%H:%M:%SZ")

    class _FakeResp:
        def __init__(self, status_code, body, ct="application/json"):
            self.status_code = status_code
            self._body = body
            self.headers = {"Content-Type": ct}
            self.text = body if isinstance(body, str) else json.dumps(body)

        def json(self):
            if isinstance(self._body, str):
                return json.loads(self._body)
            return self._body

    def _fake_get(url, headers=None, timeout=10):
        if "vodvod.top" in url:
            return _FakeResp(200, [
                {"Metadata": {"StreamID": "400000001", "StartTime": t1, "HlsDurationSeconds": {"Valid": True, "Float64": 3600}, "TitleAtStart": "Stream 1"}}
            ])
        if "site403.exemple.com" in url:
            return _FakeResp(403, "Forbidden Cloudflare", ct="text/html")
        if "mon-api.exemple.com" in url:
            return _FakeResp(200, {
                "streams": [
                    {"stream_id": "400000001", "started_at": t1, "duration": 3600, "title": "Doublon"},
                    {"stream_id": "400000002", "started_at": t2, "duration": 5400, "title": "Stream 2 Perso"},
                ]
            })
        if "html-tracker.exemple.com" in url:
            html = f'<a href="/mn3/streams/400000003">Stream</a><span>{t3}</span>'
            return _FakeResp(200, html, ct="text/html")
        return _FakeResp(404, "Not Found", ct="text/plain")

    monkeypatch.setattr(twitch_recovery.requests, "get", _fake_get)

    mgr = twitch_recovery.TwitchRecoveryManager(
        "",
        None,
        sources=[
            {"id": "vodvod_top", "actif": True},
            {"nom": "Site 403", "url": "https://site403.exemple.com/{login}/streams", "type": "html_streams", "actif": True},
            {"nom": "Mon API Perso", "url": "https://mon-api.exemple.com/streams/{login}", "type": "auto_json", "actif": True},
            {"nom": "HTML Perso", "url": "https://html-tracker.exemple.com/{login}/streams", "type": "html_streams", "actif": True},
        ],
    )
    streams = mgr.lister_streams_caches_multi_sources("mn3", max_age_jours=14, tz_loc=timezone.utc)
    par_bid = {s["broadcast_id"]: s for s in streams}
    assert set(par_bid.keys()) == {"400000001", "400000002", "400000003"}
    assert par_bid["400000001"]["source_detail"] == "vodvod.top"
    assert par_bid["400000002"]["source_detail"] == "Mon API Perso"
    assert par_bid["400000003"]["source_detail"] == "HTML Perso"

    # 3. API Web UI : GET/PUT /api/twitch/sources, POST /api/twitch/sources/test, GET /api/vods/catalog
    srv, port, cfg_dir, old_env = _creer_serveur_test(tmp_path)
    try:
        base = f"http://127.0.0.1:{port}"
        with urllib.request.urlopen(f"{base}/api/twitch/sources", timeout=5) as r:
            d_src = json.loads(r.read().decode("utf-8"))
        assert len(d_src["sources"]) == 1
        assert d_src["sources"][0]["id"] == "vodvod_top"

        nouv = list(d_src["sources"])
        nouv.append({"nom": "Mon API Perso", "url": "https://mon-api.exemple.com/streams/{login}", "type": "auto_json", "actif": True})
        req_put = urllib.request.Request(
            f"{base}/api/twitch/sources",
            data=json.dumps({"sources": nouv}).encode("utf-8"),
            headers={"Content-Type": "application/json"},
            method="PUT",
        )
        with urllib.request.urlopen(req_put, timeout=5) as r:
            res_put = json.loads(r.read().decode("utf-8"))
        assert res_put["ok"] is True
        assert any(s["nom"] == "Mon API Perso" for s in res_put["sources"])

        # Test en 1 clic sur une source
        req_t = urllib.request.Request(
            f"{base}/api/twitch/sources/test",
            data=json.dumps({"source": {"nom": "Mon API Perso", "url": "https://mon-api.exemple.com/streams/{login}", "type": "auto_json"}}).encode("utf-8"),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with urllib.request.urlopen(req_t, timeout=5) as r:
            res_t = json.loads(r.read().decode("utf-8"))
        assert res_t["ok"] is True
        assert res_t["nb_streams"] == 2

        # GET /api/vods/catalog
        with urllib.request.urlopen(f"{base}/api/vods/catalog", timeout=5) as r:
            res_cat = json.loads(r.read().decode("utf-8"))
        assert "entries" in res_cat
    finally:
        _arreter_serveur_test(srv, old_env)


def test_webui_html_lot7_dashboard_ocr_vods_sources(tmp_path):
    """Vérifie la présence des éléments UX Lot 7 dans le HTML servi."""
    srv, port, _cfg_dir, old_env = _creer_serveur_test(tmp_path)
    try:
        with urllib.request.urlopen(f"http://127.0.0.1:{port}/", timeout=5) as r:
            html = r.read().decode("utf-8")
        for marqueur in (
            'id="ocr-pipeline-card"',
            "rendrePipelineOcr",
            'id="cat-table-box"',
            "chargerCatalogVods",
            "rendreCelluleUploade",
            "rendreTypeEtSource",
            "vods.col_uploaded",
            'id="cfg-sec-twitch-sources"',
            'id="cfg-subtabs"',
            'id="cfg-pane-app"',
            'id="cfg-pane-integrations"',
            'id="cfg-pane-backup"',
            'id="tw-test-login"',
            "activerSousOngletConfig",
            "chargerSourcesTwitch",
            "ajouterSourceTwitchPerso",
            "testerSourceTwitch",
        ):
            assert marqueur in html, f"Marqueur Lot 7 absent du HTML : {marqueur}"
    finally:
        _arreter_serveur_test(srv, old_env)


def test_html_parser_data_order_et_test_anciens_streams(monkeypatch):
    """Vérifie le parsing HTML data-order/DD Mon YYYY et l'affichage récents vs total lors du test de source."""
    old_ts = int((datetime.now(timezone.utc) - timedelta(days=90)).timestamp())
    html_tt = f'<tr><td data-order="{old_ts}">15 Sep 2026 18:30</td><td><a href="/mn3/streams/411122233">Stream</a></td></tr>'

    class _Resp:
        status_code = 200
        headers = {"Content-Type": "text/html"}
        text = html_tt

    monkeypatch.setattr(twitch_recovery.requests, "get", lambda *a, **k: _Resp())
    mgr = twitch_recovery.TwitchRecoveryManager("", None)
    st = mgr.tester_source_twitch(
        {"nom": "TwitchTracker", "url": "https://twitchtracker.com/{login}/streams", "type": "html_streams"},
        login="mn3",
    )
    assert st["ok"] is True
    assert st["nb_streams"] == 0
    assert st["nb_total"] == 1
    assert "@mn3" in st["message"]
    assert "1 older" in st["message"]
