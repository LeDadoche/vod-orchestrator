import json
import os
import sys
import time
from unittest.mock import MagicMock, patch

ROOT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT_DIR not in sys.path:
    sys.path.insert(0, ROOT_DIR)

import backup_critique
from discord_notifier import DiscordNotifier, valider_url_webhook_discord
from tests.test_lot3_webui import _http_req, env_webui  # noqa: F401

WEBHOOK_ALERTES = "https://discord.com/api/webhooks/123456789012345678/abcdefghijklmnopqrstuvwxyz123456"
WEBHOOK_UPLOADS = "https://discord.com/api/webhooks/987654321098765432/ZYXWVUTSRQPONMLKJIHGFEDCBA654321"


def test_discord_notifier_validation_canaux_et_antispam(tmp_path):
    # Validation stricte anti-SSRF
    assert valider_url_webhook_discord("http://discord.com/api/webhooks/123/abc") == ""
    assert valider_url_webhook_discord("https://evil.example/api/webhooks/123456789012345678/abcdef1234567890123456") == ""
    assert valider_url_webhook_discord(WEBHOOK_ALERTES) == WEBHOOK_ALERTES

    sec = tmp_path / "secrets.json"
    sec.write_text(
        json.dumps({
            "discord_webhook_alertes": WEBHOOK_ALERTES,
            "discord_webhook_uploads": WEBHOOK_UPLOADS,
        }),
        encoding="utf-8",
    )
    dn = DiscordNotifier(str(sec))
    dn.configurer_options({"discord_allow_pytest_notifications": True})
    st = dn.statut_configuration()
    assert st["configure"] is True
    assert st["canal_alertes"] is True
    assert st["canal_uploads"] is True

    fake_resp = MagicMock(status_code=204)
    with patch("discord_notifier.requests.post", return_value=fake_resp) as m_post:
        ok, _ = dn.envoyer_test("alertes")
        assert ok is True
        assert m_post.call_args[0][0] == WEBHOOK_ALERTES

        ok2, _ = dn.envoyer_test("uploads")
        assert ok2 is True
        assert m_post.call_args[0][0] == WEBHOOK_UPLOADS

        # Cooldown anti-spam : 1er envoi accepté, 2e immédiat bloqué
        assert dn._verifier_cooldown("disk:test", 60) is True
        assert dn._verifier_cooldown("disk:test", 60) is False

        # Filtre granulaire : si notif_live=False -> rien envoyé
        dn.configurer_options({"discord_notifications_activer": True, "discord_notif_live_demarre": False})
        assert dn.notifier_live_demarre("MN3", "chzzk", "streamlink") is False


def test_webui_discord_test_endpoint(env_webui, monkeypatch):
    url = env_webui["url"]
    orch = env_webui["orch"]
    tmp_path = env_webui["tmp_path"]
    monkeypatch.setenv("ORCH_DISCORD_ALLOW_PYTEST", "1")

    # Non configuré -> 400
    code0, _, _ = _http_req(url, "/api/actions/discord-test", method="POST", payload={"canal": "alertes"})
    assert code0 == 400

    # Configuré dans secrets.json -> 200
    (tmp_path / "secrets.json").write_text(json.dumps({"discord_webhook_url": WEBHOOK_ALERTES}), encoding="utf-8")
    fake_resp = MagicMock(status_code=204)
    with patch("discord_notifier.requests.post", return_value=fake_resp) as m_post:
        code1, _, raw1 = _http_req(url, "/api/actions/discord-test", method="POST", payload={"canal": "uploads"})
    assert code1 == 200
    assert json.loads(raw1)["ok"] is True
    assert m_post.call_args[0][0] == WEBHOOK_ALERTES


def test_rattrapage_scan_skip_persistant_et_execution_selective(env_webui):
    url = env_webui["url"]
    orch = env_webui["orch"]
    tmp_path = env_webui["tmp_path"]

    # Prépare une VOD déjà archivée dans historique_vods.json
    orch.ajouter_historique("1001")

    fake_vods = [
        {
            "id": "1003",
            "alt_ids": [],
            "broadcast_id": "",
            "url": "https://chzzk.naver.com/video/1003",
            "duration": 7200.0,
            "timestamp": 1766400000.0,
            "ts_type": "publish",
            "prefixe_date": "20261222_1000",
            "source": "chzzk",
            "title": "OW2 Ranked Top 10",
            "category": "Overwatch 2",
        },
        {
            "id": "1002",
            "alt_ids": [],
            "broadcast_id": "",
            "url": "https://chzzk.naver.com/video/1002",
            "duration": 600.0,
            "timestamp": 1766390000.0,
            "ts_type": "publish",
            "prefixe_date": "20261221_2200",
            "source": "chzzk",
            "title": "Test micro 10 min",
            "category": "Just Chatting",
        },
        {
            "id": "1001",
            "alt_ids": [],
            "broadcast_id": "",
            "url": "https://chzzk.naver.com/video/1001",
            "duration": 9000.0,
            "timestamp": 1766300000.0,
            "ts_type": "publish",
            "prefixe_date": "20261220_1900",
            "source": "chzzk",
            "title": "Ancienne VOD archivée",
            "category": "Overwatch 2",
        },
    ]

    # 1. Scan initial : 1003 & 1002 disponibles, 1001 archivée
    with patch.object(orch, "lister_vods_en_ligne", return_value=fake_vods):
        code, _, raw = _http_req(url, "/api/catchup/scan", method="POST", payload={"streamers": ["MN3_chzzk"], "limite": 10})
    assert code == 200
    vods = json.loads(raw.decode("utf-8"))["vods"]
    statuts = {v["id"]: v["statut"] for v in vods}
    assert statuts == {"1003": "disponible", "1002": "disponible", "1001": "archivee"}

    # 2. Marque 1002 comme Skip persistant
    code_sk, _, raw_sk = _http_req(
        url,
        "/api/catchup/skip",
        method="POST",
        payload={"vod_id": "1002", "skip": True, "cle_unique": "MN3_chzzk", "titre": "Test micro 10 min"},
    )
    assert code_sk == 200
    assert json.loads(raw_sk)["skipped"] is True
    assert os.path.isfile(orch.FICHIER_VODS_IGNOREES)

    # Vérifie GET /api/catchup/skipped
    code_ls, _, raw_ls = _http_req(url, "/api/catchup/skipped")
    assert code_ls == 200
    assert "1002" in json.loads(raw_ls.decode("utf-8"))["skipped"]

    # Vérifie que le re-scan retourne bien 1002 comme "ignoree"
    with patch.object(orch, "lister_vods_en_ligne", return_value=fake_vods):
        _, _, raw2 = _http_req(url, "/api/catchup/scan", method="POST", payload={"streamers": ["MN3_chzzk"]})
    statuts2 = {v["id"]: v["statut"] for v in json.loads(raw2.decode("utf-8"))["vods"]}
    assert statuts2["1002"] == "ignoree"
    assert statuts2["1003"] == "disponible"

    # 3. Rattrapage ciblé avec [1002 (skippée), 1003 (disponible)] -> seule 1003 est téléchargée !
    appels_dl = []

    def fake_dl(cle_unique, streamer, vod, hist_set=None):
        appels_dl.append((cle_unique, vod["id"]))
        return True

    with patch.object(orch, "_telecharger_et_enfiler_vod_rattrapage", side_effect=fake_dl):
        code_run, _, raw_run = _http_req(
            url,
            "/api/catchup/run",
            method="POST",
            payload={
                "vods": [
                    {"cle_unique": "MN3_chzzk", "id": "1002", "url": "https://chzzk.naver.com/video/1002"},
                    {"cle_unique": "MN3_chzzk", "id": "1003", "url": "https://chzzk.naver.com/video/1003"},
                ]
            },
        )
        assert code_run == 202
        body_run = json.loads(raw_run.decode("utf-8"))
        assert body_run["ajoutees"] == 1
        assert body_run["ignorees"] == 1

        # Attend la fin du worker ciblé
        for _ in range(40):
            if appels_dl:
                break
            time.sleep(0.05)

    assert appels_dl == [("MN3_chzzk", "1003")]

    # 4. Vérifie que vods_ignorees.json est bien inclus dans backup_critique
    bkp_res = backup_critique.creer_backup_critique(
        str(tmp_path / "bkp"),
        chemins=env_webui["srv"].ctx.construire_chemins_backup(),
        dry_run=True,
    )
    assert "state/vods_ignorees.json" in bkp_res["fichiers"]

    # 5. Annuler Skip sur 1002 -> disparaît de vods_ignorees.json
    code_un, _, _ = _http_req(url, "/api/catchup/skip", method="POST", payload={"vod_id": "1002", "skip": False})
    assert code_un == 200
    assert "1002" not in orch.lire_vods_ignorees()
