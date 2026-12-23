import base64
import json
import logging
import os
import sys
import threading
import time
import urllib.error
import urllib.request
from unittest.mock import MagicMock, patch

import pytest

ROOT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT_DIR not in sys.path:
    sys.path.insert(0, ROOT_DIR)

import web_ui

# PNG 1x1 minimal valide pour tester les crops et le test d'image
PNG_1X1 = base64.b64decode(
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+aN9cAAAAASUVORK5CYII="
)


def _http_req(base_url, path, method="GET", payload=None, headers=None, timeout=5.0):
    url = f"{base_url}{path}"
    data = None
    hdrs = dict(headers or {})
    if payload is not None:
        data = json.dumps(payload).encode("utf-8")
        hdrs.setdefault("Content-Type", "application/json")
    req = urllib.request.Request(url, data=data, headers=hdrs, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read()
            ctype = resp.headers.get("Content-Type", "")
            return resp.status, ctype, raw
    except urllib.error.HTTPError as e:
        return e.code, e.headers.get("Content-Type", ""), e.read()


@pytest.fixture
def env_webui(tmp_path):
    """
    Démarre un ServeurWebUI connecté à un module `orchestrateur` 100 % isolé dans `tmp_path`
    (aucune écriture dans les fichiers de prod, logs ou secrets).
    """
    base_dir = tmp_path / "recordings"
    dir_logs = tmp_path / "logs"
    dir_rec_logs = dir_logs / "enregistrements"
    dir_rec_logs.mkdir(parents=True, exist_ok=True)

    cfg_path = tmp_path / "config.json"
    streamers_path = tmp_path / "streamers.json"
    fake_cfg = {
        "base_dir": str(base_dir),
        "cvdv2_dir": str(tmp_path / "cvdv2"),
        "vodrecovery_dir": str(tmp_path / "vodrec"),
        "youtubeuploader_bin": str(tmp_path / "youtubeuploader"),
        "nb_lives_a_conserver": 2,
        "auto_chapters_activer": True,
        "auto_chapters_uniquement_public": True,
        "auto_chapters_min_lignes": 2,
        "web_ui_activer": False,
    }
    cfg_path.write_text(json.dumps(fake_cfg, indent=2), encoding="utf-8")
    streamers_path.write_text(
        json.dumps(
            {
                "streamers": [
                    {
                        "nom": "MN3",
                        "nom_youtube": "MN3",
                        "plateforme": "chzzk",
                        "id_ou_url": "abcdef0123456789abcdef0123456789",
                        "description_defaut": "VOD",
                        "visibilite_youtube": "public",
                        "auto_upload": True,
                        "playlist_ids": [],
                        "auto_chapters": True,
                        "lang_ocr_chapitres": "ko",
                        "format_chapitres": "ko_en",
                    }
                ]
            },
            indent=2,
        ),
        encoding="utf-8",
    )

    sys.modules.pop("orchestrateur", None)
    orig_exists = os.path.exists
    real_open = open

    def fake_exists(p):
        if os.path.basename(str(p)) == "secrets.json":
            return False
        return orig_exists(p)

    def fake_open(file, *args, **kwargs):
        if os.path.basename(str(file)) == "config.json" and (not args or "r" in str(args[0])):
            return real_open(cfg_path, *args, **kwargs)
        return real_open(file, *args, **kwargs)

    with (
        patch("os.path.exists", side_effect=fake_exists),
        patch("builtins.open", side_effect=fake_open),
        patch("logging.handlers.RotatingFileHandler", return_value=logging.NullHandler()),
    ):
        import orchestrateur as orch

    orch.FICHIER_CONFIG = str(cfg_path)
    orch.FICHIER_SECRETS = str(tmp_path / "secrets.json")
    orch.FICHIER_STREAMERS = str(streamers_path)
    orch.FICHIER_HISTORIQUE = str(tmp_path / "historique_vods.json")
    orch.FICHIER_VODS_IGNOREES = str(tmp_path / "vods_ignorees.json")
    orch.FICHIER_STATE = str(tmp_path / "state.json")
    orch.FICHIER_QUOTA = str(tmp_path / "quota_usage.json")
    orch.FICHIER_PID = str(tmp_path / "orchestrateur.pid")
    orch.DIR_LOGS = str(dir_logs)
    orch.DIR_REC_LOGS = str(dir_rec_logs)
    orch.BASE_DIR = str(base_dir)
    orch.DIR_QUEUE = str(base_dir / "upload_queue")
    orch.DIR_FAILED = str(base_dir / "failed_uploads")
    orch.DIR_FINAL = str(base_dir / "final_vods")
    orch.DIR_TEMP_DOWNLOADS = str(base_dir / "temp_downloads")
    orch.DIR_TEMP_RECORDS = str(base_dir / "temp_records")
    for d in (orch.DIR_QUEUE, orch.DIR_FAILED, orch.DIR_FINAL, orch.DIR_TEMP_DOWNLOADS, orch.DIR_TEMP_RECORDS):
        os.makedirs(d, exist_ok=True)

    orch.quota_tracker = orch.YouTubeQuotaTracker(orch.FICHIER_QUOTA, limite_journaliere=10000)
    orch.discord_notifier.chemin_secrets = orch.FICHIER_SECRETS
    orch.healthcheck_pinger.chemin_secrets = orch.FICHIER_SECRETS
    orch.system_health.base_dir = orch.BASE_DIR
    orch.stop_event.clear()
    orch.rattrapage_wake_event.clear()
    orch.uploads_en_pause = False
    orch._cache_historique.clear()
    orch._cache_vods_ignorees.clear()
    orch._file_rattrapage_cible.clear()
    orch._rattrapage_cible_actif = None
    orch.failed_retries.clear()
    orch.en_attente_vod.clear()
    orch.enregistrements_en_cours.clear()

    srv = web_ui.ServeurWebUI(host="127.0.0.1", port=0, orchestrateur_mod=orch)
    srv.demarrer()
    base_url = f"http://127.0.0.1:{srv.port_reel}"

    yield {"srv": srv, "url": base_url, "orch": orch, "tmp_path": tmp_path}

    srv.arreter()
    orch.logger.handlers.clear()
    sys.modules.pop("orchestrateur", None)


def test_index_html_et_status_initial(env_webui):
    url = env_webui["url"]
    orch = env_webui["orch"]

    # Ajoute une vidéo en queue + son cache chapitres
    vid = os.path.join(orch.DIR_QUEUE, "20261222_1400_chzzk_MN3.mp4")
    with open(vid, "wb") as f:
        f.write(b"0" * 4096)
    with open(vid.rsplit(".", 1)[0] + ".chapters.txt", "w", encoding="utf-8") as f:
        f.write("0:00 Queue\n5:00 네팔 (Nepal)\n")

    code, ctype, raw = _http_req(url, "/")
    assert code == 200
    assert "text/html" in ctype
    html = raw.decode("utf-8")
    assert "OCR Control" in html
    assert "Streamers" in html
    assert "YouTube quota" in html

    code, _, raw = _http_req(url, "/api/status")
    assert code == 200
    data = json.loads(raw.decode("utf-8"))
    assert data["mode_daemon"] is True
    assert data["uploads_en_pause"] is False
    assert "quota_youtube" in data
    assert "espace_disque" in data
    assert len(data["upload_queue"]) == 1
    assert data["upload_queue"][0]["a_cache_chapitres"] is True


def test_logs_rest_et_sse_temps_reel(env_webui):
    url = env_webui["url"]
    orch = env_webui["orch"]

    orch.logger.info("Log initial Lot3")
    code, _, raw = _http_req(url, "/api/logs?limit=50")
    assert code == 200
    logs = json.loads(raw.decode("utf-8"))["logs"]
    assert any("Log initial Lot3" in e["message"] for e in logs)
    last_id = logs[-1]["id"]

    # Paramètre invalide -> 400 propre
    code_bad, _, _ = _http_req(url, "/api/logs?since_id=pas_un_int")
    assert code_bad == 400

    # Test SSE temps réel : on ouvre le flux puis on émet un nouveau log depuis un thread
    def _emettre_apres():
        time.sleep(0.15)
        orch.logger.warning("Evenement SSE temps reel!")

    t = threading.Thread(target=_emettre_apres, daemon=True)
    t.start()

    recu = None
    with urllib.request.urlopen(f"{url}/api/logs/stream?since_id={last_id}", timeout=5.0) as resp:
        assert resp.status == 200
        assert "text/event-stream" in resp.headers.get("Content-Type", "")
        for _ in range(20):
            ligne = resp.readline().decode("utf-8", errors="replace").strip()
            if ligne.startswith("data: "):
                recu = json.loads(ligne[6:])
                break
    t.join(timeout=2.0)

    assert recu is not None
    assert recu["level"] == "WARNING"
    assert "Evenement SSE temps reel!" in recu["message"]


def test_actions_controle_et_log_enregistrement(env_webui):
    url = env_webui["url"]
    orch = env_webui["orch"]

    # Pause / reprise uploads
    code, _, raw = _http_req(url, "/api/actions/pause-uploads", method="POST", payload={"paused": True})
    assert code == 200
    assert json.loads(raw)["uploads_en_pause"] is True
    assert orch.uploads_en_pause is True

    code, _, raw = _http_req(url, "/api/actions/pause-uploads", method="POST", payload={"paused": False})
    assert code == 200
    assert orch.uploads_en_pause is False

    # Rattrapage immédiat
    assert not orch.rattrapage_wake_event.is_set()
    code, _, _ = _http_req(url, "/api/actions/trigger-catchup", method="POST", payload={})
    assert code == 200
    assert orch.rattrapage_wake_event.is_set()

    # Relance d'un failed_retries : fichier inexistant -> 400
    code_miss, _, _ = _http_req(url, "/api/actions/retry-failed", method="POST", payload={"fichier": "inexistant.mp4"})
    assert code_miss == 400

    # Relance d'un fichier réellement présent dans failed_uploads -> déplacé vers upload_queue + compteur reset
    failed_file = os.path.join(orch.DIR_FAILED, "test_vid.mp4")
    with open(failed_file, "wb") as f:
        f.write(b"fake_mp4")
    orch.failed_retries["test_vid.mp4"] = {
        "tentatives": 4,
        "prochain_essai": time.time() + 9999,
        "quota": True,
        "derniere_erreur": "quotaExceeded",
    }
    code, _, raw = _http_req(url, "/api/actions/retry-failed", method="POST", payload={"fichier": "test_vid.mp4"})
    assert code == 200
    assert not os.path.exists(failed_file)
    assert os.path.isfile(os.path.join(orch.DIR_QUEUE, "test_vid.mp4"))
    assert orch.failed_retries["test_vid.mp4"]["tentatives"] == 0
    assert orch.failed_retries["test_vid.mp4"]["prochain_essai"] == 0.0

    # Levée circuit-breaker quota
    orch.quota_tracker.signaler_quota_depasse("orchestrateur", type_erreur="quota", raison="quotaExceeded")
    assert orch.quota_tracker.est_bloque()[0] is True
    code, _, _ = _http_req(url, "/api/actions/reset-quota-block", method="POST", payload={})
    assert code == 200
    assert orch.quota_tracker.est_bloque()[0] is False

    # Lecture log enregistrement dédié
    rec_log = os.path.join(orch.DIR_REC_LOGS, "20261222_1400_MN3_chzzk.log")
    with open(rec_log, "w", encoding="utf-8") as f:
        f.write("ligne 1\nligne 2 streamlink ok\n")
    code, _, raw = _http_req(url, "/api/recordings/MN3_chzzk/log")
    assert code == 200
    body = json.loads(raw.decode("utf-8"))
    assert body["fichier"] == "20261222_1400_MN3_chzzk.log"
    assert "ligne 2 streamlink ok" in body["lignes"]


def test_streamers_crud_et_extraction_url(env_webui):
    url = env_webui["url"]
    orch = env_webui["orch"]

    # Ajout via URL complète Twitch + URL playlist YouTube
    payload = {
        "nom": "TestPro",
        "nom_youtube": "TestPro OW",
        "plateforme": "chzzk",  # volontairement faux : doit être écrasé par l'URL Twitch !
        "id_ou_url": "https://www.twitch.tv/TestPro_OW/",
        "visibilite_youtube": "public",
        "auto_upload": True,
        "auto_chapters": True,
        "lang_ocr_chapitres": "fr_en",
        "format_chapitres": "en",
        "playlist_ids": "https://www.youtube.com/playlist?list=PL1234567890abcdef\nPL_AUTRE_LISTE",
        "description_defaut": "Archive pro",
    }
    code, _, raw = _http_req(url, "/api/streamers", method="POST", payload=payload)
    assert code == 201
    st = json.loads(raw.decode("utf-8"))["streamer"]
    assert st["plateforme"] == "twitch"
    assert st["id_ou_url"] == "testpro_ow"
    assert st["playlist_ids"] == ["PL1234567890abcdef", "PL_AUTRE_LISTE"]
    assert os.path.isfile(orch.FICHIER_STREAMERS + ".bak")

    # Ajout via URL complète CHZZK
    code, _, raw = _http_req(
        url,
        "/api/streamers",
        method="POST",
        payload={
            "nom": "LipKR",
            "id_ou_url": "https://chzzk.naver.com/live/11223344556677889900aabbccddeeff",
            "visibilite_youtube": "unlisted",
        },
    )
    assert code == 201
    st_kr = json.loads(raw.decode("utf-8"))["streamer"]
    assert st_kr["plateforme"] == "chzzk"
    assert st_kr["id_ou_url"] == "11223344556677889900aabbccddeeff"

    # Doublon -> 409
    code_dup, _, _ = _http_req(url, "/api/streamers", method="POST", payload=payload)
    assert code_dup == 409

    # Nom invalide -> 400
    code_bad, _, _ = _http_req(
        url,
        "/api/streamers",
        method="POST",
        payload={"nom": "bad name!", "plateforme": "twitch", "id_ou_url": "abc"},
    )
    assert code_bad == 400

    # Modification PUT
    payload["visibilite_youtube"] = "unlisted"
    payload["auto_chapters"] = False
    code_put, _, raw_put = _http_req(url, "/api/streamers/TestPro_twitch", method="PUT", payload=payload)
    assert code_put == 200
    assert json.loads(raw_put)["streamer"]["visibilite_youtube"] == "unlisted"

    # Suppression DELETE
    code_del, _, raw_del = _http_req(url, "/api/streamers/TestPro_twitch", method="DELETE")
    assert code_del == 200
    noms = [s["nom"] for s in json.loads(raw_del)["streamers"]]
    assert "TestPro" not in noms
    assert "MN3" in noms


def test_config_defaults_et_hot_reload(env_webui):
    url = env_webui["url"]
    orch = env_webui["orch"]

    code, _, raw = _http_req(url, "/api/config")
    assert code == 200
    cfg = json.loads(raw.decode("utf-8"))["config"]
    # Les valeurs par défaut des clés récentes sont bien renseignées
    assert cfg["auto_chapters_profil_live"] == "auto_live"
    assert cfg["youtube_quota_journalier"] == 10000

    # Mise à jour + hot reload dans orchestrateur
    code, _, raw = _http_req(
        url,
        "/api/config",
        method="PUT",
        payload={
            "nb_lives_a_conserver": 4,
            "auto_chapters_profil_live": "auto",
            "final_vods_max_go": 120.5,
        },
    )
    assert code == 200
    assert orch.NB_LIVES_A_CONSERVER == 4
    assert orch.AUTO_CHAPTERS_PROFIL_LIVE == "auto"
    assert orch.FINAL_VODS_MAX_GO == 120.5
    assert os.path.isfile(orch.FICHIER_CONFIG + ".bak")


def test_ocr_preview_local_crops_cache_et_anti_traversal(env_webui):
    url = env_webui["url"]
    orch = env_webui["orch"]
    tmp_path = env_webui["tmp_path"]

    # Fichier vidéo local factice dans upload_queue
    vid = os.path.join(orch.DIR_QUEUE, "20261222_1500_chzzk_MN3.mp4")
    with open(vid, "wb") as f:
        f.write(b"fake_mp4_content")

    # Liste des vidéos locales
    code, _, raw = _http_req(url, "/api/ocr/local-videos")
    assert code == 200
    vids = json.loads(raw.decode("utf-8"))["videos"]
    assert any(v["nom"] == "20261222_1500_chzzk_MN3.mp4" for v in vids)

    # Rejet d'un fichier non vidéo
    txt_file = tmp_path / "notes.txt"
    txt_file.write_text("secret", encoding="utf-8")
    code_bad, _, _ = _http_req(url, "/api/ocr/preview-local", method="POST", payload={"chemin_video": str(txt_file)})
    assert code_bad == 400

    # Mock de l'analyse OCR : écrit une imagette PNG dans dossier_debug + émet on_progress
    def fake_detect(chemin_video, dossier_debug=None, on_progress=None, **_kwargs):
        if on_progress:
            on_progress({"pct": 50.0, "profil": "ban_top_right", "maps": 1, "appels_ocr": 3})
        if dossier_debug:
            os.makedirs(dossier_debug, exist_ok=True)
            with open(os.path.join(dossier_debug, "01_05m12s_ban_top_right_nepal.png"), "wb") as f:
                f.write(PNG_1X1)
        return {
            "lignes": ["0:00 Queue", "5:12 네팔 (Nepal)"],
            "bloc_texte": "0:00 Queue\n5:12 네팔 (Nepal)",
            "stats": {"profil_utilise": "ban_top_right", "appels_ocr_total": 4, "temps_total_sec": 0.2},
        }

    with (
        patch("ow2_chapters.detecter_chapitres_video", side_effect=fake_detect),
        patch.object(env_webui["srv"].ctx.ocr_jobs, "_obtenir_moteur_ocr", return_value=MagicMock()),
    ):
        code, _, raw = _http_req(
            url,
            "/api/ocr/preview-local",
            method="POST",
            payload={"chemin_video": vid, "profil": "auto", "lang": "ko", "format": "ko_en", "capture_crops": True},
        )
        assert code == 202
        job_id = json.loads(raw.decode("utf-8"))["job_id"]

        # Poll jusqu'à fin du job
        job = None
        for _ in range(50):
            _, _, rj = _http_req(url, f"/api/ocr/jobs/{job_id}")
            job = json.loads(rj.decode("utf-8"))["job"]
            if job["status"] in ("done", "error"):
                break
            time.sleep(0.05)

    assert job is not None
    assert job["status"] == "done", f"Job OCR en échec : {job.get('error')}"
    crops = job["result"]["crops"]
    assert len(crops) == 1
    assert crops[0]["filename"] == "01_05m12s_ban_top_right_nepal.png"

    # Récupération HTTP de l'imagette PNG
    code_img, ctype_img, raw_img = _http_req(url, crops[0]["url"])
    assert code_img == 200
    assert ctype_img == "image/png"
    assert raw_img.startswith(b"\x89PNG")

    # Anti-traversal sur /api/ocr/crops/
    code_tr1, _, _ = _http_req(url, f"/api/ocr/crops/{job_id}/..%2F..%2Fconfig.json")
    assert code_tr1 in (400, 404)
    code_tr2, _, _ = _http_req(url, "/api/ocr/crops/..%2Fetc/passwd.png")
    assert code_tr2 in (400, 404)

    # Sauvegarde dans le cache .chapters.txt
    code_sv, _, raw_sv = _http_req(
        url,
        "/api/ocr/save-cache",
        method="POST",
        payload={"chemin_video": vid, "bloc_chapitres": "0:00 Queue\n5:12 네팔 (Nepal)\n18:30 일리오스 (Ilios)"},
    )
    assert code_sv == 200
    cache_file = vid.rsplit(".", 1)[0] + ".chapters.txt"
    assert os.path.isfile(cache_file)
    assert "일리오스 (Ilios)" in open(cache_file, encoding="utf-8").read()

    # Rejet sauvegarde hors BASE_DIR
    hors_base = tmp_path / "externe.mp4"
    hors_base.write_bytes(b"mp4")
    code_out, _, _ = _http_req(
        url,
        "/api/ocr/save-cache",
        method="POST",
        payload={"chemin_video": str(hors_base), "bloc_chapitres": "0:00 Queue\n5:00 Nepal"},
    )
    assert code_out == 400


def test_ocr_test_image_et_apply_youtube(env_webui):
    url = env_webui["url"]

    def fake_analyse(chemin_img, dossier_debug=None, **_kwargs):
        if dossier_debug:
            with open(os.path.join(dossier_debug, "input_crop.png"), "wb") as f:
                f.write(PNG_1X1)
        return {
            "profil": "ban_top_right",
            "resolution": "1920x1080",
            "prefiltre_ok": True,
            "dark_ratio": 0.42,
            "white_ratio": 0.11,
            "ocr_brut": [("네팔", 0.98)],
            "match": {"cle": "nepal", "score": 100.0},
            "nom_formate": "네팔 (Nepal)",
        }

    data_url = "data:image/png;base64," + base64.b64encode(PNG_1X1).decode("ascii")
    with patch("ow2_chapters.analyser_image_unique", side_effect=fake_analyse):
        code, _, raw = _http_req(
            url,
            "/api/ocr/test-image",
            method="POST",
            payload={"image_b64": data_url, "filename": "screen.png", "profil": "ban_top_right", "lang": "ko", "format": "ko_en"},
        )
    assert code == 200
    res = json.loads(raw.decode("utf-8"))["result"]
    assert res["prefiltre_ok"] is True
    assert res["nom_formate"] == "네팔 (Nepal)"
    assert res["crop_data_url"].startswith("data:image/png;base64,")

    # Apply YouTube (avec backup auto mocké)
    fake_item = {"snippet": {"title": "MN3 OW2", "description": "VOD du jour", "categoryId": "20"}}
    with (
        patch("retro_chapitres.creer_client_youtube", return_value=MagicMock()),
        patch("retro_chapitres.recuperer_infos_video_yt", return_value=fake_item),
        patch("retro_chapitres.sauvegarder_backup_description", return_value="/tmp/dQw4w9WgXcQ_20261222.json") as m_bkp,
        patch("retro_chapitres.appliquer_description_youtube") as m_apply,
    ):
        code_ap, _, raw_ap = _http_req(
            url,
            "/api/ocr/apply-youtube",
            method="POST",
            payload={
                "video_id": "https://youtu.be/dQw4w9WgXcQ",
                "bloc_chapitres": "0:00 Queue\n5:12 네팔 (Nepal)\n19:00 부산 (Busan)",
            },
        )
    assert code_ap == 200
    body_ap = json.loads(raw_ap.decode("utf-8"))
    assert body_ap["ok"] is True
    assert body_ap["backup"] == "dQw4w9WgXcQ_20261222.json"
    m_bkp.assert_called_once()
    m_apply.assert_called_once()


def test_authentification_token_optionnelle(env_webui):
    orch = env_webui["orch"]
    srv_auth = web_ui.ServeurWebUI(host="127.0.0.1", port=0, orchestrateur_mod=orch, auth_token="secret_token_99")
    srv_auth.demarrer()
    auth_url = f"http://127.0.0.1:{srv_auth.port_reel}"
    try:
        # Sans token -> 401
        code0, _, _ = _http_req(auth_url, "/api/status")
        assert code0 == 401

        # Mauvais token -> 401
        code1, _, _ = _http_req(auth_url, "/api/status", headers={"X-Auth-Token": "faux"})
        assert code1 == 401

        # Bon X-Auth-Token -> 200
        code2, _, _ = _http_req(auth_url, "/api/status", headers={"X-Auth-Token": "secret_token_99"})
        assert code2 == 200

        # Bon Bearer -> 200
        code3, _, _ = _http_req(auth_url, "/api/status", headers={"Authorization": "Bearer secret_token_99"})
        assert code3 == 200

        # Bon ?token= (pour EventSource SSE) -> 200
        code4, _, _ = _http_req(auth_url, "/api/status?token=secret_token_99")
        assert code4 == 200
    finally:
        srv_auth.arreter()


def test_token_lu_automatiquement_depuis_secrets_json(env_webui):
    orch = env_webui["orch"]
    tmp_path = env_webui["tmp_path"]
    sec_path = tmp_path / "secrets.json"
    sec_path.write_text(json.dumps({"web_ui_token": "tok_secrets_777"}), encoding="utf-8")
    orch.FICHIER_SECRETS = str(sec_path)

    srv_sec = web_ui.ServeurWebUI(host="127.0.0.1", port=0, orchestrateur_mod=orch)
    srv_sec.demarrer()
    sec_url = f"http://127.0.0.1:{srv_sec.port_reel}"
    try:
        assert _http_req(sec_url, "/api/status")[0] == 401
        assert _http_req(sec_url, "/api/status", headers={"X-Auth-Token": "tok_secrets_777"})[0] == 200
    finally:
        srv_sec.arreter()


def test_extraction_date_vod_et_selection_auto_profil_ocr():
    from vod_common import extraire_date_vod
    import ow2_chapters

    # 1. Extraction multi-formats et priorité nom de fichier / titre sur publishedAt
    assert extraire_date_vod(nom_fichier="20250620_1930_chzzk_MN3.mp4") == "2025-06-20"
    assert extraire_date_vod(titre="MN3 VOD 15 03 2025", published_at="2026-01-10T12:00:00Z") == "2025-03-15"
    assert extraire_date_vod(titre="Proud OW2 - June 24, 2025") == "2025-06-24"
    assert extraire_date_vod(titre="VOD sans date", published_at="2024-11-05T18:00:00Z") == "2024-11-05"
    assert extraire_date_vod(titre="VOD 99 99 2025 sans rien") is None

    # 2. Sélection automatique de la cascade selon date_min dans ow2_maps.json
    dico = ow2_chapters.charger_dictionnaire_maps(ow2_chapters.FICHIER_MAPS_DEFAUT)

    # Avant le 24 juin 2025 (map bans inexistants) -> saute ban_top_right
    p_avant = [p["nom"] for p in ow2_chapters.obtenir_profils_roi(dico, profil_roi="auto", date_vod="2025-06-23")]
    assert p_avant == ["vs_bottom_right", "tab_top_left"]

    # Dès le 24 juin 2025 -> commence par ban_top_right
    p_jour = [p["nom"] for p in ow2_chapters.obtenir_profils_roi(dico, profil_roi="auto", date_vod="2025-06-24")]
    assert p_jour == ["ban_top_right", "vs_bottom_right", "tab_top_left"]

    # Mode auto_live avant 2025-06-24 -> directement vs_bottom_right
    p_live_avant = [p["nom"] for p in ow2_chapters.obtenir_profils_roi(dico, profil_roi="auto_live", date_vod="2025-03-01")]
    assert p_live_avant == ["vs_bottom_right"]

    # Forçage manuel d'un profil -> toujours respecté même si date antérieure
    p_force = [p["nom"] for p in ow2_chapters.obtenir_profils_roi(dico, profil_roi="ban_top_right", date_vod="2024-01-01")]
    assert p_force == ["ban_top_right"]

    # Date inconnue -> cascade complète par sécurité
    p_inconnu = [p["nom"] for p in ow2_chapters.obtenir_profils_roi(dico, profil_roi="auto", date_vod=None)]
    assert p_inconnu == ["ban_top_right", "vs_bottom_right", "tab_top_left"]


def test_ytdlp_cookies_config_et_fail_fast_auth(tmp_path):
    import retro_chapitres
    from process_runner import ResultatCommande

    # 1. Résolution depuis config.json (fichier relatif -> résolu à côté de config.json)
    cfg = tmp_path / "config.json"
    ck = tmp_path / "yt_cookies.txt"
    ck.write_text("# Netscape HTTP Cookie File\n", encoding="utf-8")
    cfg.write_text(json.dumps({"yt_dlp_cookies_file": "yt_cookies.txt"}), encoding="utf-8")

    args, label = retro_chapitres.resoudre_options_cookies_ytdlp(chemin_config=str(cfg))
    assert args == ["--cookies", str(ck)]
    assert "yt_cookies.txt" in label

    # 2. Navigateur configuré + validation anti-injection
    cfg2 = tmp_path / "config2.json"
    cfg2.write_text(json.dumps({"yt_dlp_cookies_browser": "firefox"}), encoding="utf-8")
    args2, label2 = retro_chapitres.resoudre_options_cookies_ytdlp(chemin_config=str(cfg2))
    assert args2 == ["--cookies-from-browser", "firefox"]
    assert "firefox" in label2

    with pytest.raises(ValueError):
        retro_chapitres.resoudre_options_cookies_ytdlp(cookies_browser="--exec=calc", chemin_config=str(cfg2))

    # 3. Fail-fast immédiat (1 seul essai au lieu de 3) si YouTube demande une authentification
    err_txt = "ERROR: [youtube] za3d_9McwVY: Sign in to confirm you're not a bot. Use --cookies-from-browser or --cookies"
    faux_res = ResultatCommande(
        returncode=1,
        lignes=[err_txt],
        sortie_extrait=err_txt,
        duree_sec=0.5,
    )
    with patch("retro_chapitres.executer_commande_streamee", return_value=faux_res) as m_exec:
        with pytest.raises(RuntimeError) as exc:
            retro_chapitres.telecharger_video_legere_yt(
                "za3d_9McwVY",
                str(tmp_path),
                chemin_config=str(tmp_path / "inexistant.json"),
            )
    assert m_exec.call_count == 1
    assert "yt_cookies.txt" in str(exc.value)


def test_config_web_ui_host_et_cookies_via_api(env_webui):
    url = env_webui["url"]

    # Rejet d'un navigateur invalide
    code_bad, _, _ = _http_req(
        url,
        "/api/config",
        method="PUT",
        payload={"yt_dlp_cookies_browser": "--bad-flag"},
    )
    assert code_bad == 400

    # Sauvegarde valide de web_ui_host + yt_dlp_cookies_file
    code_ok, _, raw = _http_req(
        url,
        "/api/config",
        method="PUT",
        payload={"web_ui_host": "0.0.0.0", "yt_dlp_cookies_file": "yt_cookies.txt", "yt_dlp_cookies_browser": "firefox"},
    )
    assert code_ok == 200
    cfg = json.loads(raw.decode("utf-8"))["config"]
    assert cfg["web_ui_host"] == "0.0.0.0"
    assert cfg["yt_dlp_cookies_file"] == "yt_cookies.txt"
    assert cfg["yt_dlp_cookies_browser"] == "firefox"


def test_analyser_image_unique_mode_auto_selectionne_profil_gagnant(tmp_path):
    import numpy as np
    import ow2_chapters

    # Crée une image noire 1280x720 factice
    img_path = tmp_path / "screen_test.png"
    img_path.write_bytes(PNG_1X1)
    fake_img = np.zeros((720, 1280, 3), dtype=np.uint8)
    debug_dir = tmp_path / "debug"

    # Le 1er profil (ban_top_right) ne renvoie rien, le 2e (vs_bottom_right) renvoie "네팔"
    reponses_ocr = iter([
        [],
        [("네팔", 0.99), ("경쟁전", 0.99)],
    ])
    fake_moteur = MagicMock()
    fake_moteur.lire_image.side_effect = lambda _crop: next(reponses_ocr, [])

    with (
        patch("ow2_chapters._lire_image_unicode", return_value=fake_img),
        patch("ow2_chapters.MoteurOCR", return_value=fake_moteur),
        patch("ow2_chapters.calculer_prefiltre_ow_logo_vs", return_value=(True, fake_img[:50, :50], {"logo_orange": 0.05, "txt_white": 0.1})),
    ):
        res = ow2_chapters.analyser_image_unique(
            str(img_path),
            lang="ko",
            format_affichage="ko_en",
            dossier_debug=str(debug_dir),
            profil_roi="auto",
        )

    assert res["profil"] == "vs_bottom_right"
    assert res["nom_formate"] == "네팔 (Nepal)"
    assert [p["profil"] for p in res["profils_testes"]] == ["ban_top_right", "vs_bottom_right"]
    # Seul le crop du profil gagnant a été sauvegardé
    crops = os.listdir(debug_dir)
    assert crops == ["screen_test_vs_bottom_right_crop.png"]


