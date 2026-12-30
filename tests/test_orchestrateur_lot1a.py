import importlib
import json
import logging
import os
import sys
from unittest.mock import MagicMock, patch

import pytest

ROOT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT_DIR not in sys.path:
    sys.path.insert(0, ROOT_DIR)


@pytest.fixture
def orch_isole(tmp_path):
    """
    Importe orchestrateur.py dans un bac à sable 100 % isolé (tmp_path),
    sans jamais toucher aux dossiers de prod, logs, state.json, historique_vods.json ni secrets.json.
    """
    base_dir = tmp_path / "recordings"
    fake_cfg = {
        "base_dir": str(base_dir),
        "cvdv2_dir": str(tmp_path / "cvdv2"),
        "vodrecovery_dir": str(tmp_path / "vodrec"),
        "youtubeuploader_bin": str(tmp_path / "youtubeuploader"),
        "auto_chapters_activer": True,
        "auto_chapters_uniquement_public": True,
        "auto_chapters_min_lignes": 2,
    }
    fake_log = tmp_path / "orchestrateur.log"

    # Supprime une éventuelle instance précédente du module pour recharger proprement
    sys.modules.pop("orchestrateur", None)

    orig_exists = os.path.exists

    def fake_exists(p):
        if os.path.basename(str(p)) == "secrets.json":
            return False
        return orig_exists(p)

    real_open = open

    def fake_open(file, *args, **kwargs):
        if os.path.basename(str(file)) == "config.json" and (not args or "r" in str(args[0])):
            fake_cfg_path = tmp_path / "config.json"
            if not fake_cfg_path.exists():
                fake_cfg_path.write_text(json.dumps(fake_cfg), encoding="utf-8")
            return real_open(fake_cfg_path, *args, **kwargs)
        return real_open(file, *args, **kwargs)

    with (
        patch("os.path.exists", side_effect=fake_exists),
        patch("builtins.open", side_effect=fake_open),
        patch("logging.handlers.RotatingFileHandler", return_value=logging.NullHandler()),
    ):
        import orchestrateur as orch

    # Redirige tous les chemins runtime vers tmp_path
    orch.FICHIER_SECRETS = str(tmp_path / "secrets.json")
    orch.discord_notifier.chemin_secrets = orch.FICHIER_SECRETS
    orch.healthcheck_pinger.chemin_secrets = orch.FICHIER_SECRETS
    orch.FICHIER_HISTORIQUE = str(tmp_path / "historique_vods.json")
    orch.FICHIER_VOD_CATALOG = str(tmp_path / "vod_catalog.json")
    orch.FICHIER_STATE = str(tmp_path / "state.json")
    orch.FICHIER_QUOTA = str(tmp_path / "quota_usage.json")
    orch.FICHIER_PID = str(tmp_path / "orchestrateur.pid")
    orch.DIR_QUEUE = str(base_dir / "upload_queue")
    orch.DIR_FAILED = str(base_dir / "failed_uploads")
    orch.DIR_FINAL = str(base_dir / "final_vods")
    orch.DIR_TEMP_DOWNLOADS = str(base_dir / "temp_downloads")
    orch.DIR_TEMP_RECORDS = str(base_dir / "temp_records")
    for d in (orch.DIR_QUEUE, orch.DIR_FAILED, orch.DIR_FINAL, orch.DIR_TEMP_DOWNLOADS, orch.DIR_TEMP_RECORDS):
        os.makedirs(d, exist_ok=True)

    orch.quota_tracker = orch.YouTubeQuotaTracker(orch.FICHIER_QUOTA, limite_journaliere=10000)
    orch._cache_historique.clear()
    orch._cache_vod_catalog.clear()
    orch.failed_retries.clear()
    orch.en_attente_vod.clear()
    orch.enregistrements_en_cours.clear()

    yield orch

    # Nettoyage des handlers pour éviter toute fuite entre tests
    orch.logger.handlers.clear()
    sys.modules.pop("orchestrateur", None)


def test_historique_jamais_ecrase_si_corrompu(orch_isole):
    orch = orch_isole
    with open(orch.FICHIER_HISTORIQUE, "w", encoding="utf-8") as f:
        f.write("{json_corrompu")

    ok = orch.ajouter_historique("nouvel_id_999")
    assert ok is False
    # Le fichier corrompu est laissé intact (pas écrasé par ["nouvel_id_999"])
    with open(orch.FICHIER_HISTORIQUE, "r", encoding="utf-8") as f:
        assert f.read() == "{json_corrompu"


def test_anti_collision_preserve_parsing_queue(orch_isole):
    orch = orch_isole
    f1 = os.path.join(orch.DIR_QUEUE, "20261221_2021_twitch_Asking_ow.mp4")
    with open(f1, "wb") as f:
        f.write(b"video1")

    f2 = orch.resoudre_destination_sans_collision(f1)
    nom2 = os.path.basename(f2)
    assert nom2 == "20261221_2021-2_twitch_Asking_ow.mp4"

    # Le parsing utilisé par thread_gestion_queue et formater_date_affichage reste 100 % valide
    parties = nom2.rsplit(".", 1)[0].split("_", 3)
    assert parties[2] == "twitch"
    assert parties[3] == "Asking_ow"
    assert orch.formater_date_affichage(nom2) == "21 12 2026"


def test_failed_retries_non_efface_quand_deja_reinjecte_en_queue(orch_isole):
    orch = orch_isole
    nom = "20261221_2021_chzzk_Proud.mp4"
    chemin_queue = os.path.join(orch.DIR_QUEUE, nom)
    with open(chemin_queue, "wb") as f:
        f.write(b"data")

    orch.failed_retries[nom] = {
        "tentatives": 3,
        "prochain_essai": 0.0,
        "quota": False,
        "derniere_erreur": "timeout",
    }

    orch.reinjecter_echecs_prets()
    # Le compteur ne doit PAS avoir été purgé tant que le fichier est dans upload_queue
    assert nom in orch.failed_retries
    assert orch.failed_retries[nom]["tentatives"] == 3


def test_planifier_retry_quota_ne_consomme_pas_tentatives(orch_isole):
    orch = orch_isole
    nom = "20261221_2021_chzzk_MN3.mp4"

    orch.planifier_retry_echec(nom, "quota", "Error 403: quotaExceeded")
    assert orch.failed_retries[nom]["tentatives"] == 0
    assert orch.failed_retries[nom]["tentatives_quota"] == 1
    assert orch.failed_retries[nom]["quota"] is True

    bloque, jusqua, _ = orch.quota_tracker.est_bloque()
    assert bloque is True
    assert jusqua > 0


def test_cache_sidecar_chapitres_evite_recalcul_ocr(orch_isole):
    orch = orch_isole
    vid = os.path.join(orch.DIR_QUEUE, "20261221_2021_chzzk_MN3.mp4")
    with open(vid, "wb") as f:
        f.write(b"mp4")
    sidecar = orch.chemin_cache_chapitres(vid)
    contenu_chap = "0:00 Queue\n5:12 네팔 (Nepal)\n18:40 일리오스 (Ilios)"
    with open(sidecar, "w", encoding="utf-8") as f:
        f.write(contenu_chap)

    streamer_cfg = {"nom": "MN3", "plateforme": "chzzk", "visibilite_youtube": "public", "auto_chapters": True}
    with patch.object(orch, "detecter_chapitres_video", side_effect=AssertionError("OCR ne doit pas être relancé")):
        bloc = orch.generer_chapitres_pour_upload(streamer_cfg, vid, "MN3 VOD")

    assert bloc == contenu_chap


def test_chapitres_avant_envoi_pour_non_repertoriees_selon_reglage(orch_isole):
    orch = orch_isole
    active = {"visibilite_youtube": "unlisted", "auto_chapters": True}
    coupee = {"visibilite_youtube": "unlisted", "auto_chapters": False}
    assert orch.doit_generer_chapitres(active) is False
    with patch.object(orch, "AUTO_CHAPTERS_UNIQUEMENT_PUBLIC", False):
        assert orch.doit_generer_chapitres(active) is True
        assert orch.doit_generer_chapitres(coupee) is False


def test_verifier_live_chzzk_content_null_ne_crashe_pas(orch_isole):
    orch = orch_isole
    fake_resp = MagicMock()
    fake_resp.status_code = 200
    fake_resp.json.return_value = {"code": 200, "content": None}

    with patch("orchestrateur.requests.get", return_value=fake_resp):
        assert orch.verifier_live_chzzk({"nom": "MN3", "id_ou_url": "abc123"}) is False
