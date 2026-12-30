import io
import json
import os
import sys
import tarfile
import time
from unittest.mock import patch

import pytest

ROOT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT_DIR not in sys.path:
    sys.path.insert(0, ROOT_DIR)

import backup_critique
import ow2_chapters
from tests.test_lot3_webui import _http_req, env_webui  # noqa: F401


def _creer_arbo_runtime_fictive(tmp_path):
    d_cfg = tmp_path / "config"
    d_state = tmp_path / "state"
    d_sec = tmp_path / "secrets"
    d_bkp_desc = d_state / "backups_descriptions"
    for d in (d_cfg, d_state, d_sec, d_bkp_desc):
        d.mkdir(parents=True, exist_ok=True)

    (d_cfg / "config.json").write_text(json.dumps({"nb_lives_a_conserver": 2}), encoding="utf-8")
    (d_cfg / "streamers.json").write_text(json.dumps({"streamers": []}), encoding="utf-8")
    (d_cfg / "ow2_maps.json").write_text(json.dumps({"maps": []}), encoding="utf-8")
    (d_state / "historique_vods.json").write_text(json.dumps(["vod1", "vod2"]), encoding="utf-8")
    (d_state / "state.json").write_text(json.dumps({"en_attente_vod": []}), encoding="utf-8")
    (d_state / "quota_usage.json").write_text(json.dumps({"unites_estimees": 1650}), encoding="utf-8")
    (d_bkp_desc / "abc12345678.json").write_text(json.dumps({"video_id": "abc12345678"}), encoding="utf-8")

    # Secrets factices
    (d_sec / "secrets.json").write_text(json.dumps({"web_ui_token": "faux"}), encoding="utf-8")
    (d_sec / "client_secrets.json").write_text("{}", encoding="utf-8")
    (d_sec / "request.token").write_text("tok1", encoding="utf-8")
    (d_sec / "yt_chapters_token.json").write_text("{}", encoding="utf-8")
    (d_sec / "yt_cookies.txt").write_text("# Netscape\n", encoding="utf-8")

    # Fichier média jetable dans state (ne doit JAMAIS être inclus)
    (d_state / "grosse_video.mp4").write_bytes(b"0" * 2048)

    return {
        "dir_config": str(d_cfg),
        "dir_state": str(d_state),
        "dir_secrets": str(d_sec),
        "dir_backups": str(d_bkp_desc),
        "fichier_config": str(d_cfg / "config.json"),
        "fichier_streamers": str(d_cfg / "streamers.json"),
        "fichier_maps": str(d_cfg / "ow2_maps.json"),
        "fichier_historique": str(d_state / "historique_vods.json"),
        "fichier_state": str(d_state / "state.json"),
        "fichier_quota": str(d_state / "quota_usage.json"),
        "fichier_secrets": str(d_sec / "secrets.json"),
        "fichier_client_secrets": str(d_sec / "client_secrets.json"),
        "fichier_yt_uploader_token": str(d_sec / "request.token"),
        "fichier_yt_chapters_token": str(d_sec / "yt_chapters_token.json"),
    }


def test_backup_critique_sans_secrets_et_verification_sha256(tmp_path):
    chemins = _creer_arbo_runtime_fictive(tmp_path)
    out_dir = tmp_path / "out_backups"

    # 1. Dry-run sans secrets : exclut secrets et .mp4
    dry = backup_critique.creer_backup_critique(str(out_dir), chemins=chemins, inclure_secrets=False, dry_run=True)
    assert dry["dry_run"] is True
    assert "config/config.json" in dry["fichiers"]
    assert "state/historique_vods.json" in dry["fichiers"]
    assert "state/backups_descriptions/abc12345678.json" in dry["fichiers"]
    assert not any(f.startswith("secrets/") for f in dry["fichiers"])
    assert not any(f.endswith(".mp4") for f in dry["fichiers"])

    # 2. Secrets refusés (archive non chiffrée), puis backup réel + vérification SHA-256
    with pytest.raises(ValueError, match="sauvegarde_secrets"):
        backup_critique.creer_backup_critique(str(out_dir), chemins=chemins, inclure_secrets=True)
    assert not out_dir.exists()
    res = backup_critique.creer_backup_critique(str(out_dir), chemins=chemins, keep=5)
    assert os.path.isfile(res["chemin"])
    assert res["inclut_secrets"] is False
    nb = len(backup_critique.collecter_fichiers_critiques(chemins=chemins))
    assert res["nb_fichiers"] == nb > 0
    with tarfile.open(res["chemin"], "r:gz") as tar:
        assert not any(n.startswith("secrets/") for n in tar.getnames())

    ok, rapport = backup_critique.verifier_archive_backup(res["chemin"])
    assert ok is True
    assert rapport["fichiers_verifies"] == nb
    assert rapport["erreurs"] == []

    # last_backup.json bien créé dans dir_state
    assert os.path.isfile(os.path.join(chemins["dir_state"], "last_backup.json"))

    # 3. Corruption détectée par verifier_archive_backup
    corrompue = tmp_path / "corrupt.tar.gz"
    with tarfile.open(res["chemin"], "r:gz") as src, tarfile.open(corrompue, "w:gz") as dst:
        for m in src.getmembers():
            data = src.extractfile(m).read()
            if m.name == "state/historique_vods.json":
                data = b'["ALT"]'
            info = tarfile.TarInfo(name=m.name)
            info.size = len(data)
            dst.addfile(info, io.BytesIO(data))

    ok_bad, rapport_bad = backup_critique.verifier_archive_backup(str(corrompue))
    assert ok_bad is False
    assert any("historique_vods.json" in e for e in rapport_bad["erreurs"])


def test_backup_critique_rotation_keep(tmp_path):
    chemins = _creer_arbo_runtime_fictive(tmp_path)
    out_dir = tmp_path / "rot_backups"

    for i in range(4):
        res = backup_critique.creer_backup_critique(str(out_dir), chemins=chemins, inclure_secrets=False, keep=2)
        # Décale le mtime pour un ordre déterministe
        os.utime(res["chemin"], (1700000000 + i * 10, 1700000000 + i * 10))

    restantes = [f for f in os.listdir(out_dir) if f.endswith(".tar.gz")]
    assert len(restantes) == 2


def test_maps_sans_ko_et_mise_a_jour_atomique(tmp_path):
    maps_path = tmp_path / "ow2_maps.json"
    maps_path.write_text(
        json.dumps(
            {
                "version": "2026-01-01",
                "maps": [
                    {"id": "nepal", "mode": "control", "en": "Nepal", "ko": "네팔"},
                    {"id": "wuxing_university", "mode": "control", "en": "Wuxing University", "ko": ""},
                ],
            },
            ensure_ascii=False,
        ),
        encoding="utf-8",
    )

    manquantes = ow2_chapters.lister_maps_sans_traduction_ko(str(maps_path))
    assert len(manquantes) == 1
    assert manquantes[0]["id"] == "wuxing_university"

    maj = ow2_chapters.mettre_a_jour_traduction_map_ko("wuxing_university", "우싱 대학교", str(maps_path))
    assert maj["ko"] == "우싱 대학교"
    assert os.path.isfile(str(maps_path) + ".bak")
    assert ow2_chapters.lister_maps_sans_traduction_ko(str(maps_path)) == []

    with pytest.raises(ValueError):
        ow2_chapters.mettre_a_jour_traduction_map_ko("map_inconnue", "테스트", str(maps_path))


def test_orchestrateur_auto_sync_maps_non_bloquant_et_routes_webui_lot4(env_webui):
    orch = env_webui["orch"]
    url = env_webui["url"]
    tmp_path = env_webui["tmp_path"]

    # Prépare un ow2_maps.json isolé dans tmp_path
    maps_tmp = tmp_path / "ow2_maps.json"
    maps_tmp.write_text(
        json.dumps(
            {
                "version": "2026-01-01",
                "maps": [
                    {"id": "wuxing_university", "mode": "control", "en": "Wuxing University", "ko": ""},
                ],
            },
            ensure_ascii=False,
        ),
        encoding="utf-8",
    )
    orch.FICHIER_MAPS_OW2 = str(maps_tmp)
    env_webui["srv"].ctx.fichier_maps = str(maps_tmp)

    # 1. executer_sync_maps_overfast résilient en cas d'erreur réseau
    with patch.object(orch, "synchroniser_maps_overfast", side_effect=RuntimeError("OverFast down")):
        res_err = orch.executer_sync_maps_overfast(timeout=2)
    assert res_err == []
    assert orch._etat_sync_maps["statut"] == "error"

    # 2. Succès via POST /api/ocr/sync-maps
    with patch.object(orch, "synchroniser_maps_overfast", return_value=[{"en": "New Map"}]):
        code_s, _, raw_s = _http_req(url, "/api/ocr/sync-maps", method="POST", payload={})
    assert code_s == 200
    assert orch._etat_sync_maps["statut"] == "ok"
    assert orch._etat_sync_maps["ajoutees"] == ["New Map"]

    # 3. /api/status expose maps_sans_ko -> mise à jour via POST /api/ocr/update-map-ko
    code_st, _, raw_st = _http_req(url, "/api/status")
    assert code_st == 200
    st = json.loads(raw_st.decode("utf-8"))
    assert len(st["maps_sans_ko"]) == 1
    assert st["maps_sans_ko"][0]["id"] == "wuxing_university"

    code_ko, _, raw_ko = _http_req(
        url,
        "/api/ocr/update-map-ko",
        method="POST",
        payload={"map_id": "wuxing_university", "nom_ko": "우싱 대학교"},
    )
    assert code_ko == 200
    assert json.loads(raw_ko.decode("utf-8"))["map"]["ko"] == "우싱 대학교"

    # 4. Déclenchement backup critique via Web UI -> archive créée dans tmp_path + visible dans /api/status
    code_b, _, raw_b = _http_req(url, "/api/actions/backup", method="POST", payload={"include_secrets": False})
    assert code_b == 200
    bkp = json.loads(raw_b.decode("utf-8"))["backup"]
    assert os.path.isfile(bkp["chemin"])
    assert bkp["inclut_secrets"] is False
    ok_v, _ = backup_critique.verifier_archive_backup(bkp["chemin"])
    assert ok_v is True

    code_st2, _, raw_st2 = _http_req(url, "/api/status")
    st2 = json.loads(raw_st2.decode("utf-8"))
    assert st2["dernier_backup"]["archive"] == bkp["archive"]
    assert st2["maps_sans_ko"] == []
